# 🚀 Real-Time Feature Engineering Pipeline

Welcome to the **Real-Time Feature Engineering Pipeline** project! This repository contains a production-grade infrastructure designed to compute machine learning features from streaming data in real-time using **Apache Kafka** and **Apache Flink**.

In modern ML systems (like recommendation engines or fraud detection), data freshness is everything. This project demonstrates how to move away from stale batch processing to a high-performance streaming architecture.

---

## 🏗️ System Architecture

Our pipeline is built on three main pillars:

1.  **Data Ingestion (Kafka)**: Acts as the central nervous system. It handles raw user events, content metadata, and serves as our "Feature Store" using compacted topics.
2.  **Stream Processing (Flink)**: The brain of the operation. It performs stateful computations, windowed aggregations, and stream-table joins with event-time correctness.
3.  **Observability (Streamlit Dashboard)**: A live window into the pipeline, allowing you to monitor feature updates, freshness, and system health in real-time.

---

## ✨ Key Features

-   **Event-Time Processing**: Uses watermarking to handle late-arriving or out-of-order data gracefully.
-   **Stateful Computations**:
    -   **User Features**: 1-hour tumbling windows for click rates and dwell time.
    -   **Content Features**: 15-minute sliding windows (updated every 5 mins) for engagement metrics.
    -   **Enriched Features**: Real-time stream-table joins to compute category affinity scores.
-   **Kafka-Native Feature Store**: Uses Kafka's log compaction to store and serve the latest feature values efficiently.
-   **Fully Containerized**: One-command setup using Docker Compose.

---

## 🛠️ Quick Start

### Prerequisites
-   [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running.
-   At least 4GB of RAM allocated to Docker.

### Launching the Pipeline
Clone the repository and run:

```bash
docker-compose up --build -d
```

### Accessing the System
-   **Observability Dashboard**: [http://localhost:8501](http://localhost:8501)
-   **Flink Web UI**: [http://localhost:8081](http://localhost:8081)
-   **Kafka Broker**: `localhost:29092`

---

## 📂 Project Structure

-   `producer/`: Python script simulating user behaviors and behavioral archetypes.
-   `flink_job/`: The PyFlink application performing the feature engineering.
-   `dashboard/`: Streamlit app for real-time visualization.
-   `ANALYSIS.md`: Detailed technical breakdown of batch vs. streaming trade-offs.

---

## 📊 Monitoring
To see the pipeline in action, open the Dashboard and enter one of the test IDs defined in `submission.json` (e.g., `user_123`). You will see features like `click_rate` and `engagement_rate` update live as the simulation progresses!
