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

| Task                    | Operator       | Description                                                                 |
| ----------------------- | -------------- | --------------------------------------------------------------------------- |
| `fetch_food_urls`       | BashOperator   | Calls the Unsplash API for five random food photos and saves the JSON response |
| `get_food_images`       | PythonOperator | Downloads each photo and returns this run's image count through XCom        |
| `pipeline_notification` | BashOperator   | Prints how many images this run saved                                        |
| `write_results_to_file` | BashOperator   | Appends the run timestamp and image count to the run log                     |

Each run writes to its own folder, `data/runs/<run timestamp>/`, so runs never overwrite each other and the count is for that run only.

---

## 📸 Airflow DAG

![Airflow DAG](docs/dag_screenshot.png)

---

## ✨ Features

* Daily scheduled workflow with a fixed start date and no catch-up
* Unsplash REST API integration
* API key kept out of the DAG code, the Airflow UI and the task logs
* Fails fast and clearly: missing key, API errors (bad key, rate limit) and zero downloads all fail the task
* Retries with exponential backoff
* Parallel final tasks, passing the image count between tasks with XCom
* One output folder per run, plus a persistent run log
* Unit tests for the download logic, run on every push with GitHub Actions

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
├── .github/workflows/tests.yml   # runs the unit tests on every push
├── airflow/
│   └── dags/
│       ├── food_pipeline.py      # the DAG: tasks, schedule and dependencies
│       └── food_tasks.py         # download logic, kept Airflow-free so it can be tested
├── tests/
│   └── test_food_tasks.py        # unit tests (no Airflow or network needed)
├── docs/
│   └── dag_screenshot.png
├── data/                         # created by the pipeline (git-ignored)
│   ├── runs/<run timestamp>/     # unsplash_response.json + images/
│   └── pipeline_log.txt
├── .env.example
├── requirements.txt
└── README.md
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
python3 -m venv .venv
source .venv/bin/activate
```

---

### 3. Install dependencies

```bash
AIRFLOW_VERSION=2.9.1

PYTHON_VERSION="$(python3 --version | cut -d " " -f 2 | cut -d "." -f 1-2)"

CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"

pip install -r requirements.txt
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
# run from the repo folder
export AIRFLOW_HOME=$(pwd)/airflow
export AIRFLOW__CORE__LOAD_EXAMPLES=False   # hide Airflow's built-in example DAGs

airflow db migrate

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
export AIRFLOW_HOME=$(pwd)/airflow
export AIRFLOW__CORE__LOAD_EXAMPLES=False

airflow scheduler
```

#### Terminal 2

```bash
export AIRFLOW_HOME=$(pwd)/airflow
export AIRFLOW__CORE__LOAD_EXAMPLES=False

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

Each run saves its photos and the raw API response in its own folder:

```text
data/runs/20260625T181618/
├── unsplash_response.json
└── images/
    ├── <photo id>.jpg
    └── ...
```

Every run also adds a line to `data/pipeline_log.txt`:

```text
[2026-06-25 18:16:21 UTC] run 20260625T181618: 5 images saved
[2026-06-26 00:00:04 UTC] run 20260626T000000: 5 images saved
```

To store output somewhere else, set `FOOD_PIPELINE_DATA_DIR` in `.env`.

---

## 🧪 Tests

The download logic lives in `food_tasks.py`, separate from the DAG, so it can be tested without Airflow or a network connection:

```bash
pytest -v
```

The tests cover a normal run, skipped and failed downloads, a run where nothing downloads, an Unsplash error response, and the per-run count. GitHub Actions runs them, and checks that the DAG files compile, on every push.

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

* The API key lives in `.env`, which is git-ignored; `.env.example` is the template.
* The DAG loads `.env` into the environment, and the fetch command reads `$UNSPLASH_ACCESS_KEY` from there. The key is never written into the command text, so it doesn't appear in Airflow's rendered-template view or the task logs.
* The key is sent in an `Authorization` header rather than the URL, as Unsplash recommends.

---

## 🚀 Future Improvements

* Store metadata in PostgreSQL instead of local files.
* Upload downloaded images to AWS S3.
* Containerize the project using Docker.
* Add monitoring with Prometheus and Grafana.
* Integrate notifications using Slack or email.
* Add a DAG integrity test that loads the DAG with Airflow installed.

---

## 📄 License

This project is for educational purposes and demonstrates data engineering concepts using Apache Airflow.

---

**Built as part of my Data Engineering learning journey.**
