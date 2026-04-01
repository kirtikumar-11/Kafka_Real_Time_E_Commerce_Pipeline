# Kafka Real-Time E-Commerce Pipeline

A complete real-time data streaming pipeline for an e-commerce platform. This project ingests mock e-commerce events (product views, cart additions, purchases), processes them in real-time using Apache Spark Structured Streaming, and visualizes the aggregated metrics using an interactive dashboard in Apache Superset.

## 🌟 Features

- **Event Generation**: Simulates realistic e-commerce user activity.
- **Data Ingestion**: High-throughput message queuing with Apache Kafka.
- **Real-Time Processing**: Stateful aggregations (tumbling windows) using Apache Spark Streaming.
- **Data Storage**: PostgreSQL database for efficient analytical querying.
- **Visualization**: Interactive business intelligence dashboard using Apache Superset.
- **Containerized Environment**: 100% Docker-based deployment for seamless reproducible setups.

## 🏗️ Architecture

```mermaid
graph LR
    A["Event Generator<br/>(Python/Faker)"] -->|JSON Events| B("Apache Kafka")
    B -->|Subscribe| C["Apache Spark<br/>Streaming"]
    C -->|Window Aggregations| D[("PostgreSQL")]
    D -->|Query Data| E["Apache Superset<br/>Dashboard"]
```

1. **Producer**: A Python script generates mock e-commerce events and sends them to a Kafka topic.
2. **Kafka Cluster**: A 3-broker Apache Kafka cluster receives and buffers the streaming events.
3. **Consumer (Spark)**: A Spark Streaming application reads from the Kafka topic, parses the JSON events, and groups the data into 5-minute tumbling windows to calculate real-time metrics (e.g., total views, carts, and purchases per product).
4. **Database**: Processed metrics are written continuously to a PostgreSQL database.
5. **Dashboard**: Apache Superset reads the aggregated metrics to populate business intelligence dashboards.

## 🗂️ Project Structure

```text
kafka-realtime-ecommerce-pipeline/
├── src/
│   ├── producer/               # Event generation scripts
│   │   └── event_producer.py
│   └── consumer/               # Spark streaming processing scripts
│       └── spark_consumer.py
├── scripts/                    # Database and pipeline initialization scripts
│   └── init.sql
├── docker-compose.yml          # Infrastructure configuration
├── .env.example                # Configuration parameters template
└── requirements.txt            # Python dependencies
```

## 🚀 Getting Started

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) & Docker Compose
- [Python 3.9+](https://www.python.org/downloads/)

### 1. Start the Infrastructure

First, create your `.env` file based on the template:
```bash
cp .env.example .env
```

Start the Docker services (Kafka Cluster, PostgreSQL, Spark, and Superset):
```bash
docker-compose up -d
```

Verify that all containers are running:
```bash
docker ps
```
*Note: Superset may take a minute or two to initialize its internal database and create the admin user on the first run.*

### 2. Set Up the Python Environment

Create a virtual environment and install the required packages:

```bash
python -m venv venv
# On Windows:
venv\Scripts\activate
# On Linux/macOS:
source venv/bin/activate

pip install -r requirements.txt
```

### 3. Run the Streaming Pipeline

Open two separate terminal windows.

**Terminal 1:** Start the event generator (Producer)
```bash
python src/producer/event_producer.py
```

**Terminal 2:** Start the data processing application (Consumer)
```bash
# This submits the consumer script to the local Spark cluster
python src/consumer/spark_consumer.py
```

### 4. Configure the Dashboard (Apache Superset)

Once the pipeline is running and data is flowing into PostgreSQL, you can access Superset to visualize the results:

1. Open your browser and go to: `http://localhost:8088`
2. Log in with the default credentials (`admin` / `admin`).
3. Go to **Settings -> Database Connections**.
4. Important: PostgreSQL is connected via Docker Network. Add a new `PostgreSQL` connection using the following SQLAlchemy URI:
   ```text
   postgresql://kafka_user:kafka_pass@postgres:5432/ecommerce
   ```
5. Click **Connect**.
6. Navigate to **SQL Lab -> SQL Editor** to query the `window_metrics` table or build interactive charts and dashboards from the datasets.

You can also monitor the Kafka clusters through the Kafka-UI, available at: `http://localhost:8080`.

## 🛠️ Technologies Used

- **Apache Kafka** & **Zookeeper**: Distributed event streaming platform.
- **Apache Spark**: Unified engine for large-scale data processing.
- **PostgreSQL**: Open source relational database.
- **Apache Superset**: Modern data exploration platform.
- **Python**: Core scripting language used for Spark (PySpark) and event generation (faker, kafka-python).
- **Docker**: Containerization and deployment.
