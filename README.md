# Campus Data Intelligence
### Real-Time Server Monitoring and Data Engineering Pipeline

## Overview

**Campus Data Intelligence** is a real-time server monitoring and data processing project designed to collect, stream, process, store, and visualize infrastructure data from remote servers.

The project uses Python to collect system-level performance metrics from AWS EC2 instances. These metrics are continuously transmitted to Apache Kafka, which acts as the real-time messaging platform. Apache NiFi manages the data ingestion and transfer process, while PostgreSQL stores structured server metrics for further analysis.

The project also integrates Elasticsearch and Kibana for log storage and analysis, along with Grafana for monitoring and visualizing server performance.

The infrastructure services are deployed and managed using Docker Compose, making it easier to run and maintain the different components of the pipeline.

The main focus of this project is to understand how real-time infrastructure data can be collected from remote Linux servers and processed through a distributed data pipeline.

---

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | Collecting server metrics |
| AWS EC2 | Hosting remote Linux servers |
| Linux | Server environment and system monitoring |
| Apache Kafka | Real-time data streaming |
| Apache NiFi | Data ingestion and pipeline management |
| PostgreSQL | Storing structured server metrics |
| Elasticsearch | Storing and indexing log data |
| Kibana | Log exploration and visualization |
| Grafana | Server performance monitoring and dashboards |
| Docker | Running services in containers |
| Docker Compose | Managing multiple containers |

---

## System Architecture

The project follows a pipeline-based architecture in which data moves through different components.

### Metrics Processing Pipeline

```text
       AWS EC2 Instance
              |
              v
      Python Metrics Producer
              |
              v
         Apache Kafka
        (server-metrics)
              |
              v
          Apache NiFi
              |
              v
          PostgreSQL
              |
              v
           Grafana
      (Metrics Visualization)
```

### Log Processing Pipeline

```text
       Linux Server Logs
              |
              v
        Elasticsearch
              |
              v
            Kibana
       (Log Analysis)
```

Each component performs a specific role in the overall data pipeline.

---

## Project Components

### 1. Server Metrics Collection – Python

Python is used to collect system performance information from remote Linux servers.

The metrics producer periodically gathers information such as:

- CPU utilization
- Memory utilization
- Disk utilization
- Network data sent
- Network data received
- Number of running processes
- Server identification
- Timestamp of metric collection

The collected information is converted into JSON format and published to an Apache Kafka topic.

Example metric record:

```json
{
  "server_id": "ip-172-29-11-130.ec2.internal",
  "timestamp": "2026-11-25T05:19:18.076319+00:00",
  "cpu_percent": 0.0,
  "memory_percent": 39.3,
  "disk_percent": 22.4,
  "network_sent_mb": 1.93,
  "network_received_mb": 3.77,
  "process_count": 112
}
```

### 2. Real-Time Data Streaming – Apache Kafka

Apache Kafka is used as the messaging and streaming layer of the project.

The Python producer sends collected server metrics to Kafka, where they are published to a topic named:

`server-metrics`

Kafka allows the producer and downstream data processing components to communicate without requiring them to operate at exactly the same speed.

It also provides a reliable mechanism for handling continuous streams of monitoring data.

### 3. Data Ingestion – Apache NiFi

Apache NiFi manages the movement of data from Kafka to the database.

The intended metrics ingestion flow is:

```text
ConsumeKafka
     |
     v
UpdateRecord (if required)
     |
     v
PutDatabaseRecord
     |
     v
PostgreSQL
```

NiFi provides a visual interface for creating, configuring, and monitoring data flows.

It helps manage data ingestion and integration between different systems.

### 4. Database Storage – PostgreSQL

PostgreSQL is used to store structured server monitoring information.

The metrics received through the pipeline are stored in a database named:

`campus_intelligence`

The main metrics table is:

`server_metrics`

The table stores information such as:

- Server ID
- CPU percentage
- Memory percentage
- Disk percentage
- Network sent data
- Network received data
- Process count
- Event timestamp

Example SQL query:

```sql
SELECT *
FROM server_metrics
ORDER BY event_time DESC
LIMIT 10;
```

This query retrieves the latest ten server monitoring records.

### 5. Log Management – Elasticsearch

Elasticsearch is included for storing and indexing server log information.

It provides a searchable structure for handling large volumes of log data.

This component can be used to explore server events and investigate operational issues.

### 6. Log Visualization – Kibana

Kibana provides an interface for exploring and visualizing data stored in Elasticsearch.

It can be used to:

- Search server logs.
- Filter log records.
- Explore events based on timestamps.
- Create visualizations.
- Investigate server activity.

### 7. Monitoring and Visualization – Grafana

Grafana is integrated to visualize server performance metrics.

It can connect to PostgreSQL and use the stored monitoring data to create dashboards.

Possible dashboard visualizations include:

- CPU utilization over time.
- Memory usage trends.
- Disk utilization.
- Network traffic.
- Server-wise performance comparisons.

### 8. Containerization – Docker

Docker is used to run the infrastructure services independently in containers.

The project uses Docker Compose to manage the following services:

- Apache Kafka
- PostgreSQL
- Apache NiFi
- Elasticsearch
- Kibana
- Grafana

This makes it easier to start, stop, and manage the project infrastructure.

---

## Project Directory Structure

The following is a suggested repository structure. Adjust the folders and filenames to match the actual files in your project.

```text
campus-data-intelligence/
│
├── docker-compose.yml
│
├── producer/
│   └── producer.py
│
├── database/
│   └── schema.sql
│
├── nifi/
│   └── flow.json
│
├── grafana/
│   └── dashboards/
│
├── elasticsearch/
│
├── screenshots/
│
├── requirements.txt
│
├── .env.example
│
├── .gitignore
│
└── README.md
```

---

## Installation and Setup

### Prerequisites

Before running the project, make sure the following tools are available:

- Windows, Linux, or macOS.
- Docker Desktop or Docker Engine.
- Docker Compose.
- Python 3.x.
- An AWS EC2 instance running Linux.
- Git.

### Step 1: Clone the Repository

```bash
git clone <repository-url>
```

Move into the project directory:

```bash
cd campus-data-intelligence
```

### Step 2: Configure Environment Variables

Create a `.env` file using the provided example:

```bash
cp .env.example .env
```

Update the environment variables according to your configuration.

Do not upload actual passwords, secret keys, or private credentials to GitHub.

### Step 3: Start Docker Services

Run the following command:

```bash
docker compose up -d
```

This starts the infrastructure services in the background.

To verify that the containers are running:

```bash
docker ps
```

To check service logs:

```bash
docker compose logs
```

### Step 4: Run the Python Metrics Producer

Connect to your AWS EC2 Linux instance and configure the Python producer with the appropriate Kafka broker address.

Install the required Python dependencies:

```bash
pip install -r requirements.txt
```

Run the producer:

```bash
python3 producer.py
```

The producer collects system metrics and publishes them to the Kafka topic.

### Step 5: Verify Kafka Messages

To check whether Kafka is receiving metrics, execute:

```bash
docker exec -it campus-kafka \
kafka-console-consumer.sh \
--bootstrap-server localhost:9092 \
--topic server-metrics
```

You should see JSON records arriving from the metrics producer.

### Step 6: Verify PostgreSQL Records

Connect to PostgreSQL:

```bash
docker exec -it campus-postgres \
psql -U campus_user -d campus_intelligence
```

List the available tables:

```sql
\dt
```

Retrieve the latest records:

```sql
SELECT *
FROM server_metrics
ORDER BY event_time DESC
LIMIT 10;
```

---

## Accessing the Services

Once the Docker containers are running, the services can be accessed through the following endpoints, provided the corresponding ports are exposed and the services have completed startup.

| Service | Address |
|---|---|
| Apache NiFi | https://localhost:8443/nifi |
| Elasticsearch | http://localhost:9200 |
| Kibana | http://localhost:5601 |
| Grafana | http://localhost:3000 |
| PostgreSQL | localhost:5432 |
| Apache Kafka | localhost:9092 |

Some services may require login credentials configured in the environment.

---

## Key Features

- Real-time collection of Linux server performance metrics.
- Remote server monitoring using AWS EC2.
- Continuous metric streaming through Apache Kafka.
- Visual data flow management using Apache NiFi.
- Structured monitoring data storage in PostgreSQL.
- Server log indexing and management using Elasticsearch.
- Log exploration and visualization using Kibana.
- Infrastructure monitoring dashboards using Grafana.
- Containerized infrastructure using Docker Compose.
- Integration of multiple tools into a single data engineering pipeline.

---

## Future Enhancements

The project can be extended with additional capabilities, including:

- Monitoring multiple remote Linux servers.
- Developing more detailed Grafana dashboards.
- Improving server log collection and analysis.
- Implementing automated alerts for critical server conditions.
- Measuring end-to-end data pipeline latency.
- Improving data validation and error handling.
- Adding additional infrastructure monitoring metrics.

---

## Learning Outcomes

Through this project, the following concepts and technologies are explored:

- Linux server administration and monitoring.
- Cloud infrastructure using AWS EC2.
- Python-based system metric collection.
- Real-time data streaming with Apache Kafka.
- Data ingestion and integration using Apache NiFi.
- Relational database management with PostgreSQL.
- Log management using Elasticsearch and Kibana.
- Data visualization using Grafana.
- Containerization and service orchestration using Docker Compose.

---

## Author

**Project:** Campus Data Intelligence

**Domain:** Data Engineering | Cloud Computing | Linux Server Monitoring

**Technologies:** Python, AWS, Kafka, NiFi, PostgreSQL, Elasticsearch, Kibana, Grafana and Docker.
