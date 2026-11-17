"""OS-backed single-writer locks; metadata never grants process-kill authority.

Lock files deliberately remain in place after release. Unlinking an unlocked
file can split contenders between two inodes and defeat an otherwise good lock.
"""
from __future__ import annotations

import hashlib
import json
import os
import stat
import threading
import time
import uuid
from pathlib import Path


class InstanceRunningError(RuntimeError):
    """Another OS lock owner already manages the requested database."""


def process_start_time(pid: int) -> str | None:
    """Read a PID's birth identity, avoiding PID-reuse mistakes; never signal it."""
    try:
        if os.name == "nt":
            import ctypes
            from ctypes import wintypes
            kernel = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
            kernel.OpenProcess.restype = wintypes.HANDLE
            kernel.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4
            kernel.GetProcessTimes.restype = wintypes.BOOL
            kernel.CloseHandle.argtypes = [wintypes.HANDLE]
            handle = kernel.OpenProcess(0x1000, False, pid)  # QUERY_LIMITED_INFORMATION
            if not handle:
                return None
            try:
                creation, exit_time, kernel_time, user_time = (wintypes.FILETIME() for _ in range(4))
                if not kernel.GetProcessTimes(handle, creation, exit_time, kernel_time, user_time):
                    return None
                return f"windows:{(creation.dwHighDateTime << 32) | creation.dwLowDateTime}"
            finally:
                kernel.CloseHandle(handle)
        # comm can contain spaces and ')' characters, so split after its final ')'.
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        boot_id = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        return f"linux:{boot_id}:{fields[19]}"
    except (OSError, ValueError, IndexError):
        return None


def resource_snapshot() -> dict:
    """Bounded worker counts, without commands, environment variables or keys."""
    threads = threading.enumerate()
    prefixes = {
        "engine": ("bitget-market", "bitget-exchange-runtime"),
        "websocket": ("bitget-private-ws", "bitget-public-ws"),
        "bootstrap": ("bitget-bootstrap",),
        "supervisor": ("local-supervisor", "local-workbench"),
        "notification": ("dingtalk",),
        "ai_monitor": ("ai-monitor",),
    }
    return {"pid": os.getpid(), "thread_count": len(threads),
            "workers": {role: sum(t.name.startswith(names) for t in threads)
                        for role, names in prefixes.items()}}


class ProcessLock:
    def __init__(self, db_path: str | Path, *, project_root: str | Path | None = None):
        self.db_path = Path(db_path).expanduser().resolve()
        self.project_root = Path(project_root or Path(__file__).resolve().parents[2]).resolve()
        digest = hashlib.sha256(os.path.normcase(str(self.db_path)).encode()).hexdigest()
        self.path = self.db_path.parent / ".bitget-locks" / f"{digest}.lock"
        self.instance_id = uuid.uuid4().hex
        self._fd: int | None = None
        self._guard = threading.Lock()
        self._metadata = {}

    def _metadata_read(self) -> dict:
        try:
            with self.path.open("rb") as stream:
                stream.seek(1)
                value = json.loads(stream.read(4097))
            return value if isinstance(value, dict) else {}
        except (OSError, ValueError):
            return {}

    def inspect(self) -> dict:
        data = self._metadata_read()
        owned = data.get("project_root") == str(self.project_root) and data.get("db_path") == str(self.db_path)
        pid = data.get("pid")
        birth = process_start_time(pid) if isinstance(pid, int) and pid > 0 else None
        return {"same_project": owned, "pid": pid if isinstance(pid, int) else None,
                "start_time": data.get("start_time"), "instance_id": data.get("instance_id"),
                "identity_verified": bool(owned and birth and birth == data.get("start_time")),
                "status": data.get("status", "unknown")}

    def acquire(self) -> ProcessLock:
        with self._guard:
            if self._fd is not None:
                return self
            self.path.parent.mkdir(parents=True, exist_ok=True)
            flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(self.path, flags, 0o600)
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                os.close(fd)
                raise RuntimeError("实例锁不是普通文件")
            try:
                if os.fstat(fd).st_size == 0:
                    os.write(fd, b"\0")
                os.lseek(fd, 0, os.SEEK_SET)
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                os.close(fd)
                raise InstanceRunningError("同一数据库已有运行实例；请使用现有窗口完成安全停止") from None
            self._fd = fd
            self._metadata = {"pid": os.getpid(), "start_time": process_start_time(os.getpid()),
                "instance_id": self.instance_id, "project_root": str(self.project_root),
                "db_path": str(self.db_path), "status": "running", "acquired_ms": time.time_ns() // 1_000_000}
            try:
                self._write_metadata()
            except BaseException:
                self._unlock()
                raise
            return self

    def _write_metadata(self) -> None:
        payload = json.dumps(self._metadata, ensure_ascii=True).encode()
        os.lseek(self._fd, 1, os.SEEK_SET)
        os.write(self._fd, payload)
        os.ftruncate(self._fd, len(payload) + 1)
        os.fsync(self._fd)

    def _unlock(self) -> None:
        fd, self._fd = self._fd, None
        if fd is None:
            return
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def release(self) -> None:
        with self._guard:
            if self._fd is None:
                return
            try:
                self._metadata["status"] = "stopped"
                self._write_metadata()
            finally:
                self._unlock()

    def snapshot(self) -> dict:
        return {**resource_snapshot(), "instance_id": self.instance_id, "locked": self._fd is not None}

    def __enter__(self) -> ProcessLock:
        return self.acquire()

    def __exit__(self, *_args) -> None:
        self.release()
