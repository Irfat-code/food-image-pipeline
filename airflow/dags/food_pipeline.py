"""
Food Image Pipeline — Apache Airflow
=====================================
A daily pipeline that fetches food photos from the Unsplash API,
downloads them, and logs how many each run saved.

Pipeline flow:
    fetch_food_urls  ->  get_food_images  ->  [pipeline_notification, write_results_to_file]

Design notes:
    - The API key is read from the environment inside the bash command
      ($UNSPLASH_ACCESS_KEY), so it never appears in the rendered command,
      the Airflow UI or the task logs.
    - Each run writes to its own folder (data/runs/<run timestamp>/), so
      runs don't overwrite each other and counts are per run.
    - The download task returns its count through XCom; the two final
      tasks report that number rather than counting files on disk.
"""

import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from dotenv import load_dotenv

from food_tasks import download_images

# ── Paths ─────────────────────────────────────────────────────────
# This file lives in <repo>/airflow/dags/, so the repo root is two levels up.
REPO_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(REPO_ROOT / ".env")  # puts UNSPLASH_ACCESS_KEY into the environment

DATA_DIR = Path(os.environ.get("FOOD_PIPELINE_DATA_DIR", REPO_ROOT / "data"))
RUN_DIR = f"{DATA_DIR}/runs/{{{{ ts_nodash }}}}"   # one folder per run
JSON_FILE = f"{RUN_DIR}/unsplash_response.json"
IMAGE_DIR = f"{RUN_DIR}/images"
LOG_FILE = f"{DATA_DIR}/pipeline_log.txt"
IMAGE_COUNT = "{{ ti.xcom_pull(task_ids='get_food_images') }}"

# ── Default args: retries and ownership ───────────────────────────
default_args = {
    "owner": "irfat",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="Food_Image_Pipeline",
    description="Daily pipeline to fetch and store food images from Unsplash",
    default_args=default_args,
    # A fixed start date: a moving one (days_ago, today) makes Airflow treat the
    # DAG as changed on every parse. catchup=False means it only needs to be in the past.
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=timedelta(days=1),
    catchup=False,
    tags=["food", "images", "unsplash", "learning"],
) as dag:

    # Task 1: ask Unsplash for 5 random food photos and save the JSON response.
    # -f makes curl fail on HTTP errors (401 bad key, 403 rate limit) instead of
    # saving the error page as if it were data.
    fetch_food_urls = BashOperator(
        task_id="fetch_food_urls",
        bash_command=(
            ': "${UNSPLASH_ACCESS_KEY:?UNSPLASH_ACCESS_KEY is not set - add it to .env}" && '
            f'mkdir -p "{RUN_DIR}" && '
            "curl -fsS -L "
            '-H "Authorization: Client-ID $UNSPLASH_ACCESS_KEY" '
            '-H "Accept-Version: v1" '
            f'-o "{JSON_FILE}" '
            '"https://api.unsplash.com/photos/random?query=food&count=5" && '
            "echo 'Fetched image URLs successfully'"
        ),
    )

    # Task 2: download each photo; returns this run's count via XCom.
    get_food_images = PythonOperator(
        task_id="get_food_images",
        python_callable=download_images,
        op_kwargs={"json_file": JSON_FILE, "save_path": IMAGE_DIR},
    )

    # Task 3a: report this run's result.
    pipeline_notification = BashOperator(
        task_id="pipeline_notification",
        bash_command=f'echo "Pipeline complete! {IMAGE_COUNT} food images saved to {IMAGE_DIR}"',
    )

    # Task 3b (in parallel): append a line to the run log.
    write_results_to_file = BashOperator(
        task_id="write_results_to_file",
        bash_command=(
            f'mkdir -p "{DATA_DIR}" && '
            f'echo "[$(date -u +"%Y-%m-%d %H:%M:%S UTC")] run {{{{ ts_nodash }}}}: '
            f'{IMAGE_COUNT} images saved" >> "{LOG_FILE}" && '
            f'echo "Log updated: {LOG_FILE}"'
        ),
    )

    fetch_food_urls >> get_food_images >> [pipeline_notification, write_results_to_file]
