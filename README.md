# Real-Time Stock Market Data Pipeline with Kafka & MongoDB

A robust, real-time data streaming pipeline that simulates Indian equity market ticks, streams them through Apache Kafka, and persists the data into MongoDB for downstream analysis.

## 🚀 Overview

This project demonstrates a classic event-driven architecture:
1.  **Producer**: A Python script simulating real-time price movements for major Indian stocks (RELIANCE, TCS, HDFCBANK, etc.).
2.  **Message Broker**: Apache Kafka handles the high-throughput stream of market data.
3.  **Consumer**: A Python script that subscribes to Kafka topics, enriches the data with metadata, and stores it in MongoDB.
4.  **Infrastructure**: Fully containerized environment using Docker Compose.

## 🛠️ Tech Stack

- **Language**: Python 3.9+
- **Stream Processing**: Apache Kafka (Confluent Platform)
- **Database**: MongoDB
- **Containerization**: Docker & Docker Compose
- **Libraries**: `confluent-kafka`, `pymongo`

## 📋 Prerequisites

Before you begin, ensure you have the following installed:
- [Docker](https://docs.docker.com/get-docker/)
- [Docker Compose](https://docs.docker.com/compose/install/)
- [Python 3.9+](https://www.python.org/downloads/)
- [uv](https://github.com/astral-sh/uv) (recommended for dependency management)

## ⚙️ Setup & Installation

### 1. Start Infrastructure
Launch Kafka, Zookeeper, and MongoDB using Docker Compose:

```bash
docker-compose up -d
```

This will start:
- **Kafka**: `localhost:9092`
- **MongoDB**: `localhost:27017` (Admin: `admin`/`password`)
- **Mongo Express**: `localhost:8081` (Web UI for MongoDB)

### 2. Install Python Dependencies
Using `uv` (fastest):
```bash
uv sync
```
Or using `pip`:
```bash
pip install confluent-kafka pymongo
```

## 🏃 Running the Pipeline

### 1. Start the Consumer
Open a terminal and start the consumer to begin listening for market ticks:
```bash
python consumer.py
```

### 2. Start the Producer
In a separate terminal, start the producer to begin generating and streaming data:
```bash
python producer.py
```

## 📊 Monitoring Data

- **Console Output**: Both scripts provide real-time logging of message delivery and database insertion.
- **MongoDB Web UI**: Visit [http://localhost:8081](http://localhost:8081) to browse the `indian_market_db` and the `realtime_ticks` collection.
- **Kafka Logs**: Use `docker logs -f kafka` to monitor broker activity.

## 🏗️ Project Structure

```text
.
├── consumer.py         # Kafka consumer & MongoDB sink
├── producer.py         # Synthetic market data generator
├── docker-compose.yml  # Infrastructure configuration
├── pyproject.toml      # Python dependencies
├── main.py             # Entry point (placeholder)
└── README.md           # Documentation
```

## 🛡️ License
This project is open-source and available under the MIT License.
