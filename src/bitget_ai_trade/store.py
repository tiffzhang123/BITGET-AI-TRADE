"""SQLite WAL journal. Values are JSON, never executable pickle; no API credentials are stored."""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import asdict, is_dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator

_SECRET_KEYS = {"secret", "api_key", "apikey", "api_secret", "passphrase", "authorization", "access-sign", "access-key", "access-passphrase", "token"}


def clean(value: Any) -> Any:
    if is_dataclass(value) and not isinstance(value, type):
        value = asdict(value)
    if isinstance(value, dict):
        return {str(k): "[REDACTED]" if str(k).lower() in _SECRET_KEYS else clean(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [clean(v) for v in value]
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("non-finite Decimal is not persistent state")
        return str(value)
    return value


def encode(value: Any) -> str:
    return json.dumps(clean(value), ensure_ascii=False, separators=(",", ":"), allow_nan=False, sort_keys=True)


class SQLiteStore:
    def __init__(self, path: str | Path = "data/trading.db") -> None:
        self.path = str(path)
        if self.path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(self.path, timeout=10, check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript("""
            CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT,ts_ms INTEGER NOT NULL,
              kind TEXT NOT NULL,payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS intents(client_oid TEXT PRIMARY KEY,status TEXT NOT NULL,
              payload TEXT NOT NULL,updated_ms INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS fills(fill_id TEXT PRIMARY KEY,client_oid TEXT NOT NULL,
              payload TEXT NOT NULL,ts_ms INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS funding(settlement_id TEXT PRIMARY KEY,ts_ms INTEGER NOT NULL,
              payload TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS ix_events_ts ON events(ts_ms);
        """)
        if self.get_state("schema_version") not in (None, 1):
            raise RuntimeError("Unsupported database schema; do not overwrite existing state")
        self.set_state("schema_version", 1)

    @contextmanager
    def transaction(self) -> Iterator[None]:
        with self._lock:
            # Nested calls share outer transaction, so state + journal can commit together.
            nested = self.conn.in_transaction
            if not nested:
                self.conn.execute("BEGIN IMMEDIATE")
            try:
                yield
                if not nested:
                    self.conn.execute("COMMIT")
            except BaseException:
                if not nested and self.conn.in_transaction:
                    self.conn.execute("ROLLBACK")
                raise

    def set_state(self, key: str, value: Any) -> None:
        with self.transaction():
            self.conn.execute("INSERT INTO state VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                              (key, encode(value)))

    def get_state(self, key: str, default: Any = None) -> Any:
        with self._lock:
            row = self.conn.execute("SELECT value FROM state WHERE key=?", (key,)).fetchone()
            return json.loads(row[0]) if row else default

    def event(self, kind: str, payload: Any, ts_ms: int | None = None) -> int:
        with self.transaction():
            cur = self.conn.execute("INSERT INTO events(ts_ms,kind,payload) VALUES(?,?,?)",
                                    (int(time.time() * 1000) if ts_ms is None else ts_ms, kind, encode(payload)))
            return int(cur.lastrowid)

    def events(self, limit: int = 100, after_id: int = 0) -> list[dict]:
        with self._lock:
            rows = self.conn.execute("SELECT * FROM events WHERE id>? ORDER BY id DESC LIMIT ?",
                                     (after_id, min(max(limit, 1), 1000))).fetchall()
            return [{"id": r["id"], "ts_ms": r["ts_ms"], "kind": r["kind"],
                     "payload": json.loads(r["payload"])} for r in rows]

    def events_forward(self, after_id: int, limit: int = 200) -> list[dict]:
        """Bounded oldest-first cursor pages, so a burst cannot skip history."""
        with self._lock:
            rows = self.conn.execute("SELECT * FROM events WHERE id>? ORDER BY id ASC LIMIT ?",
                (after_id, min(max(limit,1),1000))).fetchall()
            return [{"id":r["id"],"ts_ms":r["ts_ms"],"kind":r["kind"],
                     "payload":json.loads(r["payload"])} for r in rows]

    def save_intent(self, payload: dict) -> None:
        oid = payload.get("client_oid") or payload.get("clientOid")
        if not oid:
            raise ValueError("client_oid required before submission")
        with self.transaction():
            self.conn.execute("INSERT INTO intents VALUES(?,?,?,?)", (str(oid), payload.get("status", "CREATED"),
                              encode(payload), int(time.time() * 1000)))
            self.event("ORDER_INTENT", payload)

    def get_intent(self, client_oid: str) -> dict | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM intents WHERE client_oid=?", (client_oid,)).fetchone()
            if not row:
                return None
            return {**json.loads(row["payload"]), "status": row["status"], "updated_ms": row["updated_ms"]}

    def update_intent(self, client_oid: str, status: str, **fields: Any) -> None:
        with self.transaction():
            current = self.get_intent(client_oid)
            if current is None:
                raise KeyError(client_oid)
            current.update(fields)
            current["status"] = status
            self.conn.execute("UPDATE intents SET status=?,payload=?,updated_ms=? WHERE client_oid=?",
                              (status, encode(current), int(time.time() * 1000), client_oid))
            self.event("ORDER_STATE", {"client_oid": client_oid, "status": status, **fields})

    def intents(self, active_only: bool = False) -> list[dict]:
        with self._lock:
            rows = self.conn.execute("SELECT client_oid FROM intents ORDER BY updated_ms").fetchall()
            result = [self.get_intent(row[0]) for row in rows]
            terminal = {"CANCELED", "CANCELLED", "REJECTED", "FILLED", "EXPIRED"}
            return [x for x in result if x and (not active_only or x["status"] not in terminal)]

    def add_fill(self, payload: dict) -> bool:
        fill_id = payload.get("fill_id") or payload.get("tradeId")
        oid = payload.get("client_oid") or payload.get("clientOid")
        if not fill_id or not oid:
            raise ValueError("stable exchange fill_id and client_oid required")
        scoped_id = ":".join(str(payload.get(k, d)) for k, d in (("venue", "BITGET"), ("account", "default"), ("symbol", ""))) + ":" + str(fill_id)
        with self._lock:
            prior = self.conn.execute("SELECT payload FROM fills WHERE fill_id=?", (scoped_id,)).fetchone()
            if prior and prior[0] != encode(payload):
                self.event("FILL_ID_CONFLICT", {"fill_id": scoped_id})
                raise ValueError("duplicate fill identifier with conflicting payload; reconcile before continuing")
        with self.transaction():
            cur = self.conn.execute("INSERT OR IGNORE INTO fills VALUES(?,?,?,?)",
              (str(payload.get("venue", "BITGET")) + ":" + str(payload.get("account", "default")) + ":" + str(payload.get("symbol", "")) + ":" + str(fill_id), str(oid), encode(payload), int(payload.get("ts_ms", time.time() * 1000))))
            if cur.rowcount:
                self.event("FILL", payload)
            return bool(cur.rowcount)

    def add_funding(self, settlement_id: str, payload: dict) -> bool:
        with self.transaction():
            cur = self.conn.execute("INSERT OR IGNORE INTO funding VALUES(?,?,?)",
              (settlement_id, int(payload["ts_ms"]), encode(payload)))
            if cur.rowcount:
                self.event("FUNDING", payload, int(payload["ts_ms"]))
            return bool(cur.rowcount)

    def checkpoint(self, state: dict, kind: str = "CHECKPOINT", payload: dict | None = None) -> None:
        with self.transaction():
            self.set_state("runtime", state)
            self.event(kind, payload or {})

    def close(self) -> None:
        with self._lock:
            self.conn.close()
