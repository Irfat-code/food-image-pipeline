# 🍽️ Food Image Pipeline with Apache Airflow

A data engineering project built with **Apache Airflow** that automatically fetches food image URLs from the **Unsplash API**, downloads the images locally, and logs each pipeline execution.

This project demonstrates workflow orchestration, API integration, task dependencies, retries, environment variable management, and pipeline monitoring using Airflow.

---

## 📌 Project Overview

The pipeline runs on a **daily schedule** and performs the following steps:

1. Fetches food image URLs from the Unsplash API.
2. Downloads the images locally.
3. Displays a pipeline completion notification.
4. Logs the execution timestamp and image count.

---

## 🏗️ Pipeline Architecture

```mermaid
flowchart LR

A[Fetch Food URLs<br/>BashOperator]
B[Download Images<br/>PythonOperator]
C[Pipeline Notification<br/>BashOperator]
D[Write Results to File<br/>BashOperator]

A --> B
B --> C
B --> D
```

The final two tasks execute **in parallel** after the image download task completes.

---

## ⚙️ DAG Tasks

| Task                    | Operator       | Description                                                     |
| ----------------------- | -------------- | --------------------------------------------------------------- |
| `fetch_food_urls`       | BashOperator   | Calls the Unsplash API and saves five image URLs to a JSON file |
| `get_food_images`       | PythonOperator | Downloads each image from the saved JSON response               |
| `pipeline_notification` | BashOperator   | Prints the number of downloaded images                          |
| `write_results_to_file` | BashOperator   | Logs the pipeline execution timestamp and image count           |

---

## 📸 Airflow DAG

> Replace this screenshot after running the pipeline.

![Airflow DAG](docs/dag_screenshot.png)

---

## ✨ Features

* Daily scheduled workflow
* Apache Airflow orchestration
* Unsplash REST API integration
* Secure API key management using `.env`
* Automatic image downloads
* Retry mechanism with exponential backoff
* Parallel task execution
* Persistent execution logging
* Error handling for failed downloads

---

## 🛠️ Tech Stack

| Technology           | Purpose                         |
| -------------------- | ------------------------------- |
| Apache Airflow 2.9.1 | Workflow orchestration          |
| Python 3.12          | Pipeline logic                  |
| BashOperator         | API requests and shell commands |
| PythonOperator       | Image downloading               |
| Requests             | HTTP requests                   |
| Python Dotenv        | Environment variables           |
| Ubuntu (WSL2)        | Development environment         |
| VS Code              | IDE                             |

---

## 📂 Project Structure

```text
food-image-pipeline/
│
├── airflow/
│   ├── dags/
│   │   └── food_pipeline.py
│   ├── logs/
│   └── airflow.cfg
│
├── docs/
│   └── dag_screenshot.png
│
├── .env.example
├── requirements.txt
├── README.md
└── airflow-env/
```

---

## 🚀 Getting Started

### 1. Clone the repository

```bash
git clone https://github.com/Irfat-code/food-image-pipeline.git
cd food-image-pipeline
```

---

### 2. Create a virtual environment

```bash
python3 -m venv airflow-env
source airflow-env/bin/activate
```

---

### 3. Install dependencies

```bash
AIRFLOW_VERSION=2.9.1

PYTHON_VERSION="$(python3 --version | cut -d " " -f 2 | cut -d "." -f 1-2)"

CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"

pip install requests python-dotenv
```

---

### 4. Configure the Unsplash API

Create a `.env` file from the example:

```bash
cp .env.example .env
```

Add your API key:

```env
UNSPLASH_ACCESS_KEY=your_unsplash_access_key
```

> **Note:** Never commit your `.env` file to GitHub.

---

### 5. Initialize Airflow

```bash
export AIRFLOW_HOME=~/food-pipeline/airflow

airflow db init

airflow users create \
  --username admin \
  --password admin \
  --firstname Your \
  --lastname Name \
  --role Admin \
  --email admin@example.com
```

---

### 6. Start Airflow

#### Terminal 1

```bash
export AIRFLOW_HOME=~/food-pipeline/airflow

airflow scheduler
```

#### Terminal 2

```bash
export AIRFLOW_HOME=~/food-pipeline/airflow

airflow webserver --port 8080
```

---

### 7. Run the Pipeline

Open your browser:

```
http://localhost:8080
```

Locate the **Food_Image_Pipeline** DAG and trigger it manually.

---

## 📦 Output

Downloaded images are stored in:

```text
/tmp/food_images/
```

Pipeline execution logs are written to:

```text
/tmp/food_pipeline_log.txt
```

Example:

```text
[2026-06-25 18:16:21 UTC] Pipeline run complete. Images saved: 5

[2026-06-26 00:00:00 UTC] Pipeline run complete. Images saved: 5
```

---

## 📚 What I Learned

During this project I gained hands-on experience with:

* Building production-style Airflow DAGs
* Task orchestration and dependencies
* BashOperator and PythonOperator
* REST API integration
* Environment variable management
* Retry policies and exponential backoff
* Parallel task execution
* Logging and observability
* Running Apache Airflow on Windows using WSL2

---

## 🔒 Security

* API credentials are stored in a `.env` file.
* `.env` is excluded from version control using `.gitignore`.
* `.env.example` is included as a template.
* No secrets are committed to the repository.

---

## 🚀 Future Improvements

* Store metadata in PostgreSQL instead of local files.
* Upload downloaded images to AWS S3.
* Containerize the project using Docker.
* Add monitoring with Prometheus and Grafana.
* Integrate notifications using Slack or email.
* Write automated unit tests for DAG validation.

---

## 📄 License

This project is for educational purposes and demonstrates data engineering concepts using Apache Airflow.

---

**Built as part of my Data Engineering learning journey.**
