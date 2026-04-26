# 🚀 Real-Time Data Pipeline Stack

<p align="center">
  <img src="https://readme-typing-svg.demolab.com/?lines=Real-Time+Data+Engineering+Project;Airflow+%7C+Kafka+%7C+Spark;Dockerized+Streaming+Pipeline;Modern+Big+Data+Architecture&center=true&width=750&height=45">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Airflow-Orchestration-red?style=for-the-badge&logo=apacheairflow">
  <img src="https://img.shields.io/badge/Kafka-Streaming-black?style=for-the-badge&logo=apachekafka">
  <img src="https://img.shields.io/badge/Spark-Processing-orange?style=for-the-badge&logo=apachespark">
  <img src="https://img.shields.io/badge/Docker-Containerized-blue?style=for-the-badge&logo=docker">
</p>

---

## 📌 About Project

An end-to-end **Real-Time Data Engineering Pipeline** designed to ingest, process, and orchestrate streaming data using a modern big data stack.

This project demonstrates how enterprise-grade systems handle continuous event streams using:

- **Apache Airflow** for workflow orchestration  
- **Apache Kafka** for real-time messaging  
- **Apache Spark** for distributed stream processing  
- **Docker Compose** for multi-service deployment  

---

## 🏗️ Architecture Overview

The pipeline follows a real-time event-driven architecture:

1️⃣ **Data Ingestion**  
A Python producer generates mock user activity and publishes events to **Kafka Topics**.

2️⃣ **Stream Processing**  
**PySpark Structured Streaming** consumes data from Kafka, transforms it, and writes processed output.

3️⃣ **Workflow Orchestration**  
**Airflow DAGs** monitor service health and execute tasks in parallel.

4️⃣ **Deployment Environment**  
All services run in isolated containers using **Docker Compose**.

---

## ⚙️ Tech Stack

<p align="center">
  <img src="https://skillicons.dev/icons?i=python,docker,vscode,github" />
</p>

- Apache Airflow  
- Apache Kafka  
- Apache Zookeeper  
- Apache Spark (PySpark)  
- Python 3.x  
- Docker & Docker Compose  

---

## 📂 Project Structure

```text
Real-Time-Data-Pipeline/
├── dags/               # Airflow DAG definitions
├── scripts/            # Kafka Producer & Spark jobs
├── data/               # Sample JSON datasets
├── logs/               # Runtime logs
├── Dockerfile          # Custom images
└── docker-compose.yml  # Multi-container setup
```

---

## 🚦 Getting Started

### 1️⃣ Prerequisites

- Docker installed  
- Docker Compose installed  
- Python 3.10+ (optional local testing)

### 2️⃣ Clone Repository

```bash
git clone https://github.com/YourUsername/RepoName.git
cd RepoName
```

### 3️⃣ Start Services

```bash
docker-compose up -d
```

---

## 🌐 Access Services

| Service | URL |
|--------|-----|
| Airflow UI | http://localhost:8080 |
| Spark UI | http://localhost:4040 |
| Kafka Broker | localhost:9092 |

**Default Airflow Login:** `airflow / airflow`

---

## 📊 Sample Streaming Data

```json
{
  "Title": "Avatar",
  "Year": "2009",
  "Genre": "Action, Adventure, Fantasy",
  "imdbRating": "7.9"
}
```

Spark transforms raw JSON into structured insights in real time.

---

## 🛡️ Key Features

✅ Real-Time Data Streaming  
✅ Parallel DAG Execution  
✅ Fault Tolerance with Kafka  
✅ Scalable Distributed Processing  
✅ Fully Containerized Environment  
✅ Easy Local Deployment  

---

## 📈 Future Enhancements

- Store output in PostgreSQL / Data Warehouse  
- Add Grafana Monitoring Dashboard  
- CI/CD Deployment Pipeline  
- Cloud Deployment (AWS / GCP / Azure)  
- Machine Learning Predictions on Streams  

---

## 👨‍💻 Author

**Esmail Zaid**

<p align="center">
  <a href="https://github.com/LeRoiZaid">
    <img src="https://img.shields.io/badge/GitHub-LeRoiZaid-black?style=for-the-badge&logo=github">
  </a>
  <a href="https://www.linkedin.com/in/esmail-zaid-bigdata">
    <img src="https://img.shields.io/badge/LinkedIn-Esmail%20Zaid-blue?style=for-the-badge&logo=linkedin">
  </a>
</p>

---

<p align="center">
⭐ If you found this project useful, give it a star ⭐
</p>
