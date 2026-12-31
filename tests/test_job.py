import gzip
from datetime import datetime, timedelta, timezone

import pytest

import job

NOW = datetime(2027, 1, 2, 12, 30, tzinfo=timezone.utc)


class Resp:
    def __init__(self, status=200, body=None):
        self.status_code, self.body = status, body

    def json(self):
        return self.body


def test_nothing_before_start(monkeypatch):
    monkeypatch.setattr(job, "exists", lambda path: False)
    assert job.pending_hours(datetime(2026, 12, 31, 12, tzinfo=timezone.utc)) == []


def test_oldest_missing_hours_first(monkeypatch):
    monkeypatch.setattr(job, "exists", lambda path: path.endswith("20270101-01"))
    hours = job.pending_hours(NOW)
    assert hours[0] == job.START + timedelta(hours=1)
    assert len(hours) == job.MAX_HOURS


def test_truncated_gzip_is_rejected(tmp_path):
    path = tmp_path / "x.gz"
    path.write_bytes(gzip.compress(b"en Page 1 0\n" * 1000)[:-10])
    with pytest.raises((EOFError, OSError)):
        job.check_gzip(path)


@pytest.mark.parametrize("final", ["FAILED", "CANCELED"])
def test_failed_pipeline_raises(monkeypatch, final):
    monkeypatch.setenv("PIPELINE_ID", "p")
    states = iter(["RUNNING", final])
    monkeypatch.setattr(job, "api", lambda method, path, **kw: Resp(
        body={"update_id": "u"} if method == "POST" else {"update": {"state": next(states)}}))
    with pytest.raises(RuntimeError):
        job.run_pipeline(poll=0)


def test_cleanup_deletes_only_old_files(monkeypatch):
    names = ["pageviews-20261201-010000.gz", "pageviews-20270101-010000.gz", "notes.txt"]
    monkeypatch.setattr(job, "list_dir", lambda path: [{"name": n, "path": f"/v/{n}"} for n in names])
    deleted = []
    monkeypatch.setattr(job, "api", lambda method, path, **kw: deleted.append(path))
    job.cleanup(NOW)
    assert deleted == ["/api/2.0/fs/files/v/pageviews-20261201-010000.gz"]
