"""Best-effort outbound notifications, isolated from exchange and control threads.

Configuration lives only in memory. No response body, URL, secret or raw transport
exception reaches status callbacks. Tests inject an HTTPX transport; no receiver
or remote command path exists.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import threading
import time
import uuid
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from typing import Callable
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx

EVENT_TYPES = frozenset({"orders", "positions", "selfcheck", "disconnect", "alerts", "trading", "risk"})
DEFAULT_EVENTS = ("orders", "positions", "selfcheck", "disconnect", "alerts")


@dataclass(frozen=True)
class _Config:
    url: str = field(repr=False)
    secret: str = field(repr=False)
    enabled: bool
    event_types: frozenset[str]
    generation: int


@dataclass
class _Pending:
    event_id: str
    text: str
    generation: int
    attempts: int = 0
    ready_at: float = 0


def _destination(url: str) -> str:
    try:
        parsed = urlsplit(url)
        query = parse_qsl(parsed.query, keep_blank_values=True)
        valid = (len(url) <= 2048 and parsed.scheme == "https" and parsed.hostname == "oapi.dingtalk.com"
                 and parsed.port in (None, 443) and parsed.path == "/robot/send"
                 and not parsed.username and not parsed.password and not parsed.fragment
                 and len(query) == 1 and query[0][0] == "access_token" and bool(query[0][1].strip())
                 and not any(ord(c) < 33 for c in url))
    except (ValueError, TypeError):
        valid = False
    if not valid:
        raise ValueError("通知仅支持官方HTTPS机器人地址和单个access_token") from None
    return url


class DingTalkNotifier:
    def __init__(self, *, on_status: Callable[[dict], None] | None = None,
                 transport: httpx.BaseTransport | None = None, clock_ms=None,
                 monotonic=None, max_queue: int = 128, min_interval: float = 3.1,
                 max_attempts: int = 3, auto_worker: bool = True):
        if max_queue < 1 or min_interval < 0 or max_attempts < 1:
            raise ValueError("通知队列与重试参数无效")
        self._on_status = on_status
        self._transport = transport
        self._clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self._monotonic = monotonic or time.monotonic
        self._max_queue, self._min_interval, self._max_attempts = max_queue, min_interval, max_attempts
        self._auto_worker = auto_worker
        self._condition = threading.Condition(threading.RLock())
        self._send_lock = threading.Lock()
        self._queue: deque[_Pending] = deque()
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._config = _Config("", "", False, frozenset(DEFAULT_EVENTS), 0)
        self._worker: threading.Thread | None = None
        self._stopped = False
        self._next_send = 0.0
        self._inflight = 0
        self._sent = self._dropped = self._failures = 0
        self._last_status, self._last_error = "not_configured", None
        self._last_success_ms: int | None = None

    def configure(self, *, enabled: bool, url: str = "", secret: str = "", event_types=None) -> dict:
        if not isinstance(enabled, bool) or not isinstance(url, str) or not isinstance(secret, str) or len(secret) > 512:
            raise ValueError("通知配置格式无效")
        selected = list(DEFAULT_EVENTS) if event_types is None else event_types
        if not isinstance(selected, (list, tuple, set, frozenset)) or any(not isinstance(s, str) or s not in EVENT_TYPES for s in selected):
            raise ValueError("通知事件范围无效")
        url = _destination(url) if url else ""
        if enabled and not url:
            raise ValueError("启用通知需要官方机器人地址")
        with self._condition:
            if self._stopped:
                raise RuntimeError("通知服务已关闭")
            generation = self._config.generation + 1
            self._config = _Config(url, secret, enabled, frozenset(selected), generation)
            self._dropped += len(self._queue)
            self._queue.clear()
            self._seen.clear()
            self._last_status = "ready" if enabled else "disabled" if url else "not_configured"
            self._last_error = None
            if enabled and self._auto_worker and (self._worker is None or not self._worker.is_alive()):
                self._worker = threading.Thread(target=self._run, name="dingtalk-outbound", daemon=True)
                self._worker.start()
            self._condition.notify_all()
        return self.snapshot()

    def _text(self, event: dict, config: _Config) -> str:
        # The notifier never serializes arbitrary event objects or account blobs.
        parts = ["Bitget 策略工作台"]
        for key in ("kind", "category", "field", "symbol", "side", "status", "before", "after", "reason", "timestamp_ms"):
            value = event.get(key)
            if not isinstance(value, (str, bool, int, float)):
                continue
            value = str(value)[:400]
            for sensitive in (config.url, config.secret, dict(parse_qsl(urlsplit(config.url).query)).get("access_token", "")):
                if sensitive:
                    value = value.replace(sensitive, "[已隐藏]")
            value = re.sub(r"https?://\S+", "[地址已隐藏]", value)
            value = re.sub(r"(?i)(secret|passphrase|api[_-]?key|access[_-]?token|authorization)\s*[:=]\s*\S+",
                           r"\1=[已隐藏]", value)
            value = "".join(c for c in value if c >= " " or c == "\n")
            parts.append(f"{key}: {value}")
        return "\n".join(parts)[:3000]

    def enqueue(self, event: dict) -> bool:
        if not isinstance(event, dict):
            return False
        with self._condition:
            config = self._config
            if self._stopped or not config.enabled:
                return False
            category = event.get("category", "alerts")
            if not isinstance(category, str):
                return False
            matching = {category}
            if category == "trading":
                matching.update({"orders", "positions"})
            elif category == "risk":
                matching.add("alerts")
            elif category in {"orders", "positions"}:
                matching.add("trading")
            elif category == "alerts":
                matching.add("risk")
            if category != "test" and not matching.intersection(config.event_types):
                return False
            event_id = event.get("id")
            if not isinstance(event_id, str) or not event_id or len(event_id) > 160:
                return False
            if event_id in self._seen:
                return False
            if len(self._queue) + self._inflight >= self._max_queue:
                self._dropped += 1
                self._last_status = "queue_full"
                return False
            self._seen[event_id] = None
            while len(self._seen) > max(1024, self._max_queue * 4):
                self._seen.popitem(last=False)
            self._queue.append(_Pending(event_id, self._text(event, config), config.generation))
            self._condition.notify_all()
            return True

    def test(self) -> str:
        event_id = f"test:{uuid.uuid4().hex}"
        if not self.enqueue({"id": event_id, "kind": "NOTIFICATION_TEST", "category": "test",
                             "reason": "用户请求的出站通知测试；不包含账户或凭证", "timestamp_ms": self._clock_ms()}):
            raise RuntimeError("通知未启用或队列已满")
        return event_id

    def snapshot(self) -> dict:
        with self._condition:
            return {"configured": bool(self._config.url), "enabled": self._config.enabled and not self._stopped,
                    "event_types": sorted(self._config.event_types), "queued": len(self._queue),
                    "inflight": self._inflight, "capacity": self._max_queue, "sent": self._sent,
                    "dropped": self._dropped, "failures": self._failures, "last_status": self._last_status,
                    "last_error": self._last_error, "last_success_ms": self._last_success_ms,
                    "worker_alive": bool(self._worker and self._worker.is_alive()),
                    "retry_in_ms": max(0, int((self._next_send-self._monotonic())*1000))}

    def _deliver(self, pending: _Pending, config: _Config) -> tuple[str, bool, float]:
        url = config.url
        if config.secret:
            timestamp = str(self._clock_ms())
            digest = hmac.new(config.secret.encode(), f"{timestamp}\n{config.secret}".encode(), hashlib.sha256).digest()
            parsed = urlsplit(url)
            query = parse_qsl(parsed.query) + [("timestamp", timestamp), ("sign", base64.b64encode(digest).decode())]
            url = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(query), ""))
        try:
            with httpx.Client(transport=self._transport, timeout=5, follow_redirects=False, trust_env=False) as client:
                with client.stream("POST", url, json={"msgtype": "text", "text": {"content": pending.text}}) as response:
                    body = bytearray()
                    deadline = time.monotonic() + 5
                    for chunk in response.iter_bytes():
                        if time.monotonic() > deadline:
                            return "transport_unavailable", True, 0
                        body.extend(chunk)
                        if len(body) > 65536:
                            return "invalid_response", False, 0
            if response.status_code == 429:
                try:
                    delay = min(300, max(1, float(response.headers.get("Retry-After", "0"))))
                except (ValueError, TypeError):
                    delay = 0
                return "rate_limited", True, delay
            if response.status_code >= 500:
                return "service_unavailable", True, 0
            if response.status_code != 200:
                return "http_rejected", False, 0
            result = json.loads(body)
            if isinstance(result, dict) and type(result.get("errcode")) is int and result["errcode"] == 0:
                return "delivered", False, 0
            return "robot_rejected", False, 0
        except (ValueError, json.JSONDecodeError):
            return "invalid_response", False, 0
        except Exception:  # noqa: BLE001 -- transport exception text can contain the signed URL
            return "transport_unavailable", True, 0

    def process_once(self) -> bool:
        """Attempt one due item; deterministic test hook, also used by the worker."""
        if not self._send_lock.acquire(blocking=False):
            return False
        try:
            with self._condition:
                now = self._monotonic()
                if self._stopped or not self._config.enabled or not self._queue or now < self._next_send:
                    return False
                pending = self._queue[0]
                if now < pending.ready_at:
                    return False
                self._queue.popleft()
                config = self._config
                if pending.generation != config.generation:
                    self._dropped += 1
                    return True
                self._inflight = 1
            status, retryable, requested_delay = self._deliver(pending, config)
            now = self._monotonic()
            with self._condition:
                self._inflight = 0
                self._next_send = max(self._next_send, now + self._min_interval)
                if self._stopped or config.generation != self._config.generation:
                    self._condition.notify_all()
                    return True
                pending.attempts += 1
                self._last_status = status
                self._last_error = None if status == "delivered" else status
                if status == "delivered":
                    self._sent += 1
                    self._last_success_ms = self._clock_ms()
                else:
                    self._failures += 1
                    if retryable and pending.attempts < self._max_attempts:
                        delay = max(requested_delay, min(300, 2 ** pending.attempts), self._min_interval)
                        pending.ready_at = now + delay
                        self._next_send = pending.ready_at
                        self._queue.appendleft(pending)
                    else:
                        self._dropped += 1
                safe_status = {"status": status, "attempt": pending.attempts,
                               "retrying": retryable and pending.attempts < self._max_attempts,
                               "timestamp_ms": self._clock_ms()}
                self._condition.notify_all()
            if self._on_status:
                try:
                    self._on_status(safe_status)
                except Exception:  # noqa: BLE001 -- callback failures cannot kill the outbound worker
                    pass
            return True
        finally:
            self._send_lock.release()

    def _run(self) -> None:
        while True:
            with self._condition:
                if self._stopped:
                    return
            if self.process_once():
                continue
            with self._condition:
                if self._stopped:
                    return
                delay = .5
                if self._queue:
                    delay = max(.01, min(.5, max(self._next_send, self._queue[0].ready_at)-self._monotonic()))
                self._condition.wait(delay)

    def stop(self) -> None:
        with self._condition:
            self._stopped = True
            self._dropped += len(self._queue)
            self._queue.clear()
            self._config = _Config("", "", False, frozenset(), self._config.generation + 1)
            self._condition.notify_all()
        if self._worker and self._worker is not threading.current_thread():
            self._worker.join(timeout=6)
