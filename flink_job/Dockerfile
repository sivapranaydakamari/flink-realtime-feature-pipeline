FROM flink:1.18.1-scala_2.12

# Install Python, dependencies, and netcat for health checks
RUN apt-get update -y && \
    apt-get install -y python3 python3-pip netcat-openbsd wget && \
    ln -s /usr/bin/python3 /usr/bin/python

# Install PyFlink
COPY requirements.txt /opt/flink/requirements.txt
RUN pip3 install --no-cache-dir -r /opt/flink/requirements.txt

# Create job directory
WORKDIR /opt/flink/job

# Download Flink Kafka connector during build to avoid permission issues at runtime
RUN wget https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.1-1.18/flink-sql-connector-kafka-3.0.1-1.18.jar

COPY feature_pipeline.py /opt/flink/job/
COPY submit_job.sh /opt/flink/job/

RUN chmod +x submit_job.sh
CMD ["./submit_job.sh"]
