"""Unit tests for the download logic (no Airflow or network needed)."""

import json
import sys
from pathlib import Path

import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))
from food_tasks import download_images, read_api_response  # noqa: E402


class FakeResponse:
    def __init__(self, content=b"jpeg-bytes", status=200):
        self.content = content
        self.status = status

    def raise_for_status(self):
        if self.status >= 400:
            raise requests.exceptions.HTTPError(f"HTTP {self.status}")


class FakeSession:
    """Returns a fixed response per URL; raises for URLs listed in `broken`."""

    def __init__(self, broken=()):
        self.broken = set(broken)
        self.calls = []

    def get(self, url, timeout):
        self.calls.append(url)
        if url in self.broken:
            raise requests.exceptions.ConnectionError("connection reset")
        return FakeResponse()


def write_json(tmp_path, data):
    path = tmp_path / "response.json"
    path.write_text(json.dumps(data))
    return str(path)


def photo(i, url=True):
    return {"id": f"img{i}", "urls": {"small": f"https://images.example/{i}.jpg"} if url else {}}


def test_downloads_every_photo_and_returns_count(tmp_path):
    json_file = write_json(tmp_path, [photo(1), photo(2), photo(3)])
    count = download_images(json_file, str(tmp_path / "images"), session=FakeSession())
    assert count == 3
    assert sorted(p.name for p in (tmp_path / "images").iterdir()) == ["img1.jpg", "img2.jpg", "img3.jpg"]


def test_skips_missing_urls_and_failed_downloads(tmp_path):
    json_file = write_json(tmp_path, [photo(1), photo(2, url=False), photo(3)])
    session = FakeSession(broken={"https://images.example/3.jpg"})
    count = download_images(json_file, str(tmp_path / "images"), session=session)
    assert count == 1
    assert len(session.calls) == 2  # the photo without a URL is never requested


def test_fails_when_nothing_downloads(tmp_path):
    json_file = write_json(tmp_path, [photo(1)])
    with pytest.raises(ValueError, match="No images were downloaded"):
        download_images(json_file, str(tmp_path / "images"),
                        session=FakeSession(broken={"https://images.example/1.jpg"}))


def test_unsplash_error_response_gives_clear_message(tmp_path):
    json_file = write_json(tmp_path, {"errors": ["OAuth error: The access token is invalid"]})
    with pytest.raises(ValueError, match="Unsplash returned an error"):
        read_api_response(json_file)


def test_count_is_per_run_not_cumulative(tmp_path):
    images = tmp_path / "images"
    images.mkdir()
    (images / "old_run.jpg").write_bytes(b"old")
    json_file = write_json(tmp_path, [photo(1), photo(2)])
    assert download_images(json_file, str(images), session=FakeSession()) == 2
