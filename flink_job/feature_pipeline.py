import os
from pyflink.table import EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import col, lit

def create_pipeline():
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    # Use blink planner config
    t_env.get_config().get_configuration().set_string("pipeline.name", "Real-Time Feature Engineering")

    # Connectors needed for Kafka and JSON formats
    kafka_jar = "file:///opt/flink/job/flink-sql-connector-kafka-3.0.1-1.18.jar"
    t_env.get_config().get_configuration().set_string("pipeline.jars", kafka_jar)

    KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka:9092")
    CONTENT_TOPIC = os.environ.get("CONTENT_TOPIC", "content-metadata")
    USER_EVENTS_TOPIC = os.environ.get("USER_EVENTS_TOPIC", "user-events")
    FEATURE_STORE_TOPIC = os.environ.get("FEATURE_STORE_TOPIC", "feature-store")

    # 1. Define content-metadata source table (upsert kafka to act as changelog)
    t_env.execute_sql(f"""
        CREATE TABLE content_metadata (
            content_id STRING,
            category STRING,
            author STRING,
            `timestamp` BIGINT,
            PRIMARY KEY (content_id) NOT ENFORCED
        ) WITH (
            'connector' = 'upsert-kafka',
            'topic' = '{CONTENT_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'key.format' = 'raw',
            'value.format' = 'json'
        )
    """)

    # 2. Define user-events source table with Watermark (tolerate 30s out of orderness)
    t_env.execute_sql(f"""
        CREATE TABLE user_events (
            user_id STRING,
            content_id STRING,
            event_type STRING,
            dwell_time INT,
            `timestamp` BIGINT,
            event_time AS TO_TIMESTAMP_LTZ(`timestamp`, 3),
            WATERMARK FOR event_time AS event_time - INTERVAL '30' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{USER_EVENTS_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'properties.group.id' = 'flink-feature-group',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'json'
        )
    """)

    # 3. Define feature-store sink table (upsert kafka)
    t_env.execute_sql(f"""
        CREATE TABLE feature_store (
            feature_key STRING,
            entity_id STRING,
            feature_name STRING,
            feature_value DOUBLE,
            computed_at STRING,
            PRIMARY KEY (feature_key) NOT ENFORCED
        ) WITH (
            'connector' = 'upsert-kafka',
            'topic' = '{FEATURE_STORE_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'key.format' = 'raw',
            'value.format' = 'json'
        )
    """)

    # We do a cascading stream of computations

    # Compute User Features (1-hour tumbling window)
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW user_features AS
        SELECT
            user_id,
            TUMBLE_END(event_time, INTERVAL '1' HOUR) as w_end,
            CAST(SUM(CASE WHEN event_type = 'click' THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(*) as click_rate,
            AVG(CAST(dwell_time AS DOUBLE)) as avg_dwell_time
        FROM user_events
        GROUP BY
            TUMBLE(event_time, INTERVAL '1' HOUR),
            user_id
    """)

    # Compute Content Features (15-min sliding window, 5-min slide)
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW content_features AS
        SELECT
            content_id,
            HOP_END(event_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE) as w_end,
            CAST(SUM(CASE WHEN event_type IN ('click', 'like', 'share') THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(*) as engagement_rate
        FROM user_events
        GROUP BY
            HOP(event_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE),
            content_id
    """)

    # Stream-Table Join: Enrich user_events with content_metadata
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW enriched_events AS
        SELECT
            e.user_id,
            e.content_id,
            e.event_time,
            c.category
        FROM user_events AS e
        LEFT JOIN content_metadata FOR SYSTEM_TIME AS OF e.event_time AS c
        ON e.content_id = c.content_id
    """)

    # Compute Category Affinity
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW category_affinity AS
        SELECT
            user_id,
            category,
            TUMBLE_END(event_time, INTERVAL '1' HOUR) as w_end,
            CAST(COUNT(*) AS DOUBLE) as category_affinity_score
        FROM enriched_events
        WHERE category IS NOT NULL
        GROUP BY
            TUMBLE(event_time, INTERVAL '1' HOUR),
            user_id,
            category
    """)

    # Combine all and sink to feature_store using UNION ALL
    t_env.execute_sql("""
        INSERT INTO feature_store
        SELECT 
            CONCAT(user_id, ':click_rate') AS feature_key,
            user_id AS entity_id,
            'click_rate' AS feature_name,
            click_rate AS feature_value,
            DATE_FORMAT(w_end, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_features
        UNION ALL
        SELECT 
            CONCAT(user_id, ':avg_dwell_time') AS feature_key,
            user_id AS entity_id,
            'avg_dwell_time' AS feature_name,
            avg_dwell_time AS feature_value,
            DATE_FORMAT(w_end, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_features
        UNION ALL
        SELECT 
            CONCAT(content_id, ':engagement_rate') AS feature_key,
            content_id AS entity_id,
            'engagement_rate' AS feature_name,
            engagement_rate AS feature_value,
            DATE_FORMAT(w_end, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM content_features
        UNION ALL
        SELECT 
            CONCAT(user_id, ':category_affinity_score_', category) AS feature_key,
            user_id AS entity_id,
            CONCAT('category_affinity_score_', category) AS feature_name,
            category_affinity_score AS feature_value,
            DATE_FORMAT(w_end, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM category_affinity
    """)

if __name__ == '__main__':
    create_pipeline()
