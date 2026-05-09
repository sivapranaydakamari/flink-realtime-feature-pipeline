import streamlit as st
import json
import os
import threading
import requests
from datetime import datetime, timezone
from confluent_kafka import Consumer

st.set_page_config(page_title="Feature Pipeline Dashboard", layout="wide")

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:29092")
FEATURE_STORE_TOPIC = os.environ.get("FEATURE_STORE_TOPIC", "feature-store")
FLINK_JM_URL = os.environ.get("FLINK_JM_URL", "http://jobmanager:8081")

if 'features' not in st.session_state:
    st.session_state.features = {}

def consume_features():
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'dashboard-group',
        'auto.offset.reset': 'latest'
    })
    consumer.subscribe([FEATURE_STORE_TOPIC])
    
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            continue
        try:
            val = json.loads(msg.value().decode('utf-8'))
            entity_id = val.get("entity_id")
            if entity_id:
                if entity_id not in st.session_state.features:
                    st.session_state.features[entity_id] = {}
                st.session_state.features[entity_id][val["feature_name"]] = val
        except Exception:
            pass

if 'consumer_thread' not in st.session_state:
    t = threading.Thread(target=consume_features, daemon=True)
    t.start()
    st.session_state.consumer_thread = t

st.title("Real-Time Feature Engineering Dashboard")

st.header("Entity Feature Viewer")
entity_id = st.text_input("Enter User ID or Content ID (e.g. user_123, content_456):", "")

if entity_id and entity_id in st.session_state.features:
    entity_features = st.session_state.features[entity_id]
    st.subheader(f"Latest Features for {entity_id}")
    
    for fname, fval in entity_features.items():
        st.write(f"**{fname}**: {fval['feature_value']}")
        try:
            computed_time = datetime.strptime(fval['computed_at'], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            freshness = (datetime.now(timezone.utc) - computed_time).total_seconds()
            st.caption(f"Feature Freshness: {freshness:.2f} seconds ago")
        except Exception:
            st.caption("Feature Freshness: N/A")
elif entity_id:
    st.warning("No features found yet for this entity.")

st.markdown("---")
st.header("Pipeline Health Metrics")

def get_flink_metrics():
    late_dropped = 0
    watermark = 0
    try:
        jobs_resp = requests.get(f"{FLINK_JM_URL}/jobs", timeout=2).json()
        running_job = next((j["id"] for j in jobs_resp.get("jobs", []) if j["status"] == "RUNNING"), None)
        if running_job:
            job_details = requests.get(f"{FLINK_JM_URL}/jobs/{running_job}", timeout=2).json()
            vertices = [v["id"] for v in job_details.get("vertices", [])]
            # Simple heuristic: fetch accumulated metrics if possible, or just default
            # Actually, getting numLateRecordsDropped from all vertices:
            for vid in vertices:
                try:
                    m_resp = requests.get(f"{FLINK_JM_URL}/jobs/{running_job}/vertices/{vid}/metrics?get=numLateRecordsDropped", timeout=1).json()
                    if m_resp and len(m_resp) > 0 and 'value' in m_resp[0]:
                        late_dropped += int(m_resp[0]['value'])
                except:
                    pass
            return str(late_dropped), "See Flink UI for Watermark Lag"
    except Exception as e:
        return f"Error connecting to Flink JobManager", "N/A"
    return "N/A", "N/A"

late, lag = get_flink_metrics()
st.metric("Late Events Dropped", late)
st.metric("Current Watermark Lag", lag)

import time
time.sleep(1)
st.experimental_rerun()
