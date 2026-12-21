"""
Task logic for the Food Image Pipeline.

Kept separate from the DAG file so it can be unit tested without
installing Airflow (see tests/test_food_tasks.py).
"""

import json
from pathlib import Path

import requests


def read_api_response(json_file: str) -> list:
    """Load the Unsplash response saved by fetch_food_urls and check it is a list of photos.

    Unsplash returns a JSON object such as {"errors": [...]} when the key is wrong
    or the hourly limit is reached. Catching that here gives a clear error instead
    of a confusing failure further down.
    """
    with open(json_file, "r", encoding="utf-8") as f:
        data = json.load(f)

    if isinstance(data, dict):
        errors = data.get("errors") or [str(data)[:200]]
        raise ValueError(f"Unsplash returned an error instead of photos: {errors}")
    if not isinstance(data, list):
        raise ValueError(f"Unexpected Unsplash response type: {type(data).__name__}")
    return data


def download_images(json_file: str, save_path: str, session=requests) -> int:
    """Download every photo listed in json_file into save_path.

    Returns the number of images downloaded in this run (pushed to XCom by Airflow).
    Raises if nothing could be downloaded, so the task is marked failed and retried.
    """
    photos = read_api_response(json_file)
    print(f"Found {len(photos)} images to download...")

    folder = Path(save_path)
    folder.mkdir(parents=True, exist_ok=True)

    downloaded, failed = 0, 0
    for photo in photos:
        image_id = photo.get("id", "unknown")
        image_url = (photo.get("urls") or {}).get("small", "")

        if not image_url:
            print(f"No URL found for image {image_id}, skipping.")
            failed += 1
            continue

        try:
            response = session.get(image_url, timeout=15)
            response.raise_for_status()
        except requests.exceptions.RequestException as e:
            print(f"Failed to download {image_id}: {e}")
            failed += 1
            continue

        (folder / f"{image_id}.jpg").write_bytes(response.content)
        print(f"Saved: {image_id}.jpg")
        downloaded += 1

    print(f"Summary: {downloaded} downloaded, {failed} failed.")
    if downloaded == 0:
        raise ValueError("No images were downloaded successfully.")
    return downloaded
