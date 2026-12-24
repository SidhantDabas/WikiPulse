import gzip

import pytest
import requests

import capture


class FakeResponse:
    def __init__(self, content):
        self.content = content

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size):
        yield self.content


def test_capture_pageviews_downloads_hour_end_gzip_to_partitioned_landing(tmp_path, monkeypatch):
    payload = gzip.compress(b"en Example 42 100\n")
    requested = {}

    def fake_get(url, headers, stream, timeout):
        requested.update(url=url, headers=headers, stream=stream, timeout=timeout)
        return FakeResponse(payload)

    monkeypatch.setenv("WIKIPULSE_CONTACT", "test-contact")
    monkeypatch.setattr(capture.requests, "get", fake_get)

    path = capture.capture_pageviews(
        "2026-12-22T10:00:00Z",
        landing_dir=str(tmp_path),
    )

    assert requested["url"] == (
        "https://dumps.wikimedia.org/other/pageviews/2026/2026-12/"
        "pageviews-20261222-100000.gz"
    )
    assert requested["headers"]["User-Agent"] == "WikiPulse/0.1 (test-contact)"
    assert path.endswith(r"date=2026-12-22\hour=10\pageviews-20261222-100000.gz")
    with gzip.open(path, "rt", encoding="utf-8") as saved:
        assert saved.read() == "en Example 42 100\n"


def test_capture_pageviews_retries_temporary_connection_failure(tmp_path, monkeypatch):
    payload = gzip.compress(b"en Example 42 100\n")
    attempts = []

    def fake_get(url, headers, stream, timeout):
        attempts.append(url)
        if len(attempts) == 1:
            raise requests.ConnectionError("temporarily unavailable")
        return FakeResponse(payload)

    monkeypatch.setenv("WIKIPULSE_CONTACT", "test-contact")
    monkeypatch.setattr(capture.requests, "get", fake_get)
    monkeypatch.setattr(capture.time, "sleep", lambda delay: None)

    path = capture.capture_pageviews(
        "2026-12-22T10:00:00Z",
        landing_dir=str(tmp_path),
        retry_delay=0,
    )

    assert len(attempts) == 2
    assert path.endswith("pageviews-20261222-100000.gz")


@pytest.mark.parametrize(
    "hour_end",
    ["2026-12-22T10:30:00Z", "2026-12-22T10:00:00"],
)
def test_capture_pageviews_requires_timezone_and_top_of_hour(hour_end):
    with pytest.raises(ValueError):
        capture.parse_pageviews_hour_end(hour_end)
