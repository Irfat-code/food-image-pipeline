"""
Food Image Pipeline — Apache Airflow
=====================================
Author: Irfat (codeirfat)
Description:
    A daily pipeline that fetches fresh food images from the Unsplash API,
    downloads them locally, logs the results, and writes a summary report.

Pipeline Flow:
    fetch_food_urls
         |
    get_food_images
         |
    _____|_____
    |         |
    notify   write_log

Features demonstrated:
    - BashOperator and PythonOperator
    - Parallel task execution
    - Environment variable for API key (security best practice)
    - Error handling and retries
    - Observability via log file
    - Daily scheduling
"""

import os
import json
import pendulum
import requests
import requests.exceptions as request_exceptions
from pathlib import Path
from datetime import timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv(dotenv_path=os.path.expanduser('~/food-pipeline/.env'))

# ── API Configuration ────────────────────────────────────────────
CLIENT_ID = os.environ.get('UNSPLASH_ACCESS_KEY', '')

if not CLIENT_ID:
    raise ValueError(
        "UNSPLASH_ACCESS_KEY is not set. "
        "Please add it to your .env file."
    )

# ── File Paths ───────────────────────────────────────────────────
JSON_FILE   = '/tmp/food_urls.json'
SAVE_PATH   = '/tmp/food_images/'
LOG_FILE    = '/tmp/food_pipeline_log.txt'

# ── Default Args — Controls Retries and Ownership ───────────────
default_args = {
    'owner': 'codeirfat',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
    'retry_exponential_backoff': True,
}

# ── DAG Start Date ───────────────────────────────────────────────
# Using a FIXED date instead of days_ago()/pendulum.today() on purpose.
# A moving start_date causes Airflow to treat the DAG as "changed" on
# every parse, which can lead to unexpected scheduling/backfill behavior.
# catchup=False below means this date just needs to stay in the past —
# it doesn't need to be precise.
PIPELINE_START_DATE = pendulum.datetime(2026, 1, 1, tz='UTC')

# ── DAG Definition ───────────────────────────────────────────────
dag = DAG(
    dag_id='Food_Image_Pipeline',
    description='Daily pipeline to fetch and store food images from Unsplash',
    default_args=default_args,
    start_date=PIPELINE_START_DATE,
    schedule=timedelta(days=1),
    catchup=False,
    tags=['food', 'images', 'unsplash', 'learning'],
)

# ── Python Function: Download Food Images ────────────────────────
def _get_food_images(json_file: str, save_path: str):
    """
    Reads image URLs from the JSON file saved by fetch_food_urls,
    downloads each image, and saves it as a .jpg file.

    Args:
        json_file: Path to the JSON file containing Unsplash API response
        save_path: Folder where images will be saved
    """
    # Load the JSON response from Unsplash
    with open(json_file, 'r') as jsn_file:
        api_data = json.load(jsn_file)

    print(f"Found {len(api_data)} images to download...")

    # Create save folder if it doesn't exist
    save_folder = Path(save_path)
    save_folder.mkdir(parents=True, exist_ok=True)

    downloaded = 0
    failed = 0

    for item in api_data:
        image_id = item.get('id', 'unknown')
        image_url = item.get('urls', {}).get('small', '')

        if not image_url:
            print(f"No URL found for image {image_id}, skipping.")
            failed += 1
            continue

        try:
            response = requests.get(image_url, timeout=15)
            response.raise_for_status()

            img_path = save_folder / f"{image_id}.jpg"
            with open(img_path, 'wb') as img_file:
                img_file.write(response.content)

            print(f"✓ Saved: {img_path.name}")
            downloaded += 1

        except request_exceptions.RequestException as e:
            print(f"✗ Failed to download {image_id}: {e}")
            failed += 1

    print(f"\nSummary: {downloaded} downloaded, {failed} failed.")

    if downloaded == 0:
        raise ValueError("No images were downloaded successfully!")


# ── Task 1: Fetch Food Image URLs from Unsplash ──────────────────
fetch_food_urls = BashOperator(
    task_id='fetch_food_urls',
    bash_command=(
        f"curl -o {JSON_FILE} -L --request GET "
        f"'https://api.unsplash.com/photos/random"
        f"?query=food&count=5&client_id={CLIENT_ID}' "
        f"&& echo 'Fetched image URLs successfully'"
    ),
    dag=dag,
)

# ── Task 2: Download the Images ───────────────────────────────────
get_food_images = PythonOperator(
    task_id='get_food_images',
    python_callable=_get_food_images,
    op_kwargs={
        'json_file': JSON_FILE,
        'save_path': SAVE_PATH,
    },
    dag=dag,
)

# ── Task 3a: Print Notification to Console ────────────────────────
pipeline_notification = BashOperator(
    task_id='pipeline_notification',
    bash_command=(
        f'echo "Pipeline complete! '
        f'$(ls {SAVE_PATH} | wc -l) food images saved to {SAVE_PATH}"'
    ),
    dag=dag,
)

# ── Task 3b: Write Results to Log File (runs in parallel) ─────────
write_results_to_file = BashOperator(
    task_id='write_results_to_file',
    bash_command=(
        f'echo "[$(date -u +"%Y-%m-%d %H:%M:%S UTC")] '
        f'Pipeline run complete. '
        f'Images saved: $(ls {SAVE_PATH} | wc -l)" '
        f'>> {LOG_FILE} '
        f'&& echo "Log updated: {LOG_FILE}"'
    ),
    dag=dag,
)

# ── Task Dependencies ─────────────────────────────────────────────
# fetch → download → [notify + log] (notify and log run in parallel)
fetch_food_urls >> get_food_images >> [pipeline_notification, write_results_to_file]