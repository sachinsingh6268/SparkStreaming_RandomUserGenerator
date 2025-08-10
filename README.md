# Real-Time User Data Streaming Pipeline

## 📌 Project Overview
This project demonstrates a **real-time data streaming pipeline** that ingests random user data from the public API [randomuser.me](https://randomuser.me/api/), processes it with **Apache Spark Streaming**, and stores it in **Apache Cassandra** for querying and analysis.  
It uses **Apache Kafka** for message streaming, **Apache Airflow** for orchestration, and **Docker** for containerization (running on a Windows machine).

---

## 🛠️ Tech Stack
- **Docker** – Containerized deployment for portability (used on Windows host)
- **Apache Kafka** – Real-time message streaming
- **Apache Spark Streaming** – Stream processing engine
- **Apache Cassandra** – NoSQL database for storage
- **Apache Airflow** – Workflow orchestration and scheduling
- **Python** – API ingestion and data processing scripts
- **randomuser.me API** – Source of random user profile data

---

## 📂 Project Architecture

```plaintext
┌────────────────┐       ┌────────────────────────┐       ┌──────────────────────┐
│ RandomUser API │ --->  │ Kafka Producer (Python) │ --->  │ Kafka Topic           │
└────────────────┘       └────────────────────────┘       └──────────────────────┘
                                                                   │
                                                                   ▼
                                                      ┌──────────────────────────┐
                                                      │ Spark Streaming Consumer │
                                                      │ (Reads from Kafka)       │
                                                      │ Processes JSON Data      │
                                                      └──────────────────────────┘
                                                                   │
                                                                   ▼
                                                      ┌──────────────────────────┐
                                                      │ Cassandra Database       │
                                                      │ (Stores User Profiles)   │
                                                      └──────────────────────────┘
                                                                   │
                                                                   ▼
                                                      ┌──────────────────────────┐
                                                      │ Airflow DAG              │
                                                      │ Orchestrates Workflow    │
                                                      └──────────────────────────┘
```

---

## 🚀 Features
- Real-time data ingestion from `https://randomuser.me/api/`
- Stream processing with Spark Streaming
- Kafka as a distributed message broker
- Scalable NoSQL storage with Cassandra
- Automated orchestration using Airflow
- Fully containerized for easy setup on **Windows using Docker Desktop**

---

## 🖥️ Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed on Windows
- WSL2 backend enabled for Docker
- Basic familiarity with command-line operations
