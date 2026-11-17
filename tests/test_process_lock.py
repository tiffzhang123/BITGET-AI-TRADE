"""Single-writer and stale metadata behavior without terminating real workers."""
import json
import os
import subprocess
import sys

import pytest

from bitget_ai_trade.process_lock import InstanceRunningError, ProcessLock, process_start_time, resource_snapshot


def test_same_database_alias_cannot_acquire_a_second_lock(tmp_path):
    db = tmp_path / "state.db"
    first = ProcessLock(db).acquire()
    try:
        with pytest.raises(InstanceRunningError):
            ProcessLock(tmp_path / "sub" / ".." / "state.db").acquire()
        details = first.inspect()
        assert details["pid"] == os.getpid()
        assert details["instance_id"] == first.instance_id
        assert details["same_project"]
        assert details["identity_verified"] == (process_start_time(os.getpid()) is not None)
    finally:
        first.release()
    assert first.path.exists(), "keep inode stable across release/reacquire races"
    assert first.inspect()["status"] == "stopped"
    with ProcessLock(db) as second:
        assert second.snapshot()["locked"]
    first.release()


def test_independent_databases_have_independent_locks(tmp_path):
    with ProcessLock(tmp_path / "paper.db"), ProcessLock(tmp_path / "demo.db"):
        pass


def test_forged_metadata_cannot_override_a_real_os_lock(tmp_path):
    lock = ProcessLock(tmp_path / "state.db").acquire()
    try:
        data = dict(lock._metadata, pid=999999999, start_time="forged")
        lock.path.write_bytes(b"\0" + json.dumps(data).encode())
        assert not lock.inspect()["identity_verified"]
        with pytest.raises(InstanceRunningError):
            ProcessLock(tmp_path / "state.db").acquire()
    finally:
        lock.release()


def test_stale_metadata_from_another_project_is_replaced_only_after_os_lock(tmp_path):
    lock = ProcessLock(tmp_path / "state.db")
    lock.path.parent.mkdir(parents=True)
    lock.path.write_bytes(b'\0{"pid":999999999,"project_root":"foreign","instance_id":"old"}')
    assert not lock.inspect()["same_project"]
    with lock:
        assert lock.inspect()["same_project"]
        assert lock.inspect()["instance_id"] != "old"


def test_process_exit_releases_lock_even_without_finally(tmp_path):
    db = tmp_path / "crash.db"
    command = (
        "import os,sys; from bitget_ai_trade.process_lock import ProcessLock; "
        "lock=ProcessLock(sys.argv[1]).acquire(); os._exit(0)"
    )
    subprocess.run([sys.executable, "-c", command, str(db)], check=True, timeout=10)
    lock = ProcessLock(db)
    assert lock.inspect()["status"] == "running"  # stale metadata is not live authority
    assert not lock.inspect()["identity_verified"]
    with lock:
        assert lock.snapshot()["locked"]


def test_separate_process_cannot_start_while_database_is_owned(tmp_path):
    db = tmp_path / "owned.db"
    with ProcessLock(db):
        result = subprocess.run([sys.executable, "-c",
            "import sys; from bitget_ai_trade.process_lock import ProcessLock; ProcessLock(sys.argv[1]).acquire()",
            str(db)], capture_output=True, text=True, timeout=10)
        assert result.returncode != 0
        assert "InstanceRunningError" in result.stderr


def test_resource_snapshot_has_bounded_counts_and_no_environment(monkeypatch):
    monkeypatch.setenv("BITGET_API_SECRET", "never-export-me")
    snapshot = resource_snapshot()
    assert snapshot["pid"] == os.getpid()
    assert snapshot["thread_count"] >= 1
    assert all(isinstance(v, int) and v >= 0 for v in snapshot["workers"].values())
    assert "never-export-me" not in json.dumps(snapshot)
