"""Classic-v2 exchange runtime. All money, fills and exposure come from Bitget.

Unlike the historical simulator, this runtime consumes observed ticker prices in
arrival order. It never chooses an invented OHLC path or credits paper cash.
"""
from __future__ import annotations

import hashlib
import json
import queue
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from collections.abc import Callable
from dataclasses import asdict, replace
from decimal import Decimal, InvalidOperation

from .exchange import BitgetRestExchange, Credentials, sign_request
from .execution import (
    ExecutionBlocked,
    ExecutionCoordinator,
    HealthSnapshot,
    LiveReadiness,
    OrderIntent,
    OrderSnapshot,
    UnknownOutcome,
)
from .market import BAR_MS, BitgetPublic, Bootstrapper, CandleCache, MarketError, approved_instrument
from .runtime import STRATEGIES, candle_from_row, parse_signal, parse_sizing
from .store import SQLiteStore, clean
from .strategy import (
    COOLDOWN,
    HOUR,
    MAJORS,
    Candle,
    IndicatorState,
    Layer,
    LeverageTier,
    Position,
    Signal,
    _at_stop,
    _tighten,
    _update,
    size_entry,
)

D = Decimal


def websocket_login(credentials: Credentials, timestamp_seconds: int) -> dict:
    """Bitget WS uses epoch seconds and /user/verify (REST uses milliseconds)."""
    timestamp = str(timestamp_seconds)
    return {"op": "login", "args": [{"apiKey": credentials.key,
        "passphrase": credentials.passphrase, "timestamp": timestamp,
        "sign": sign_request(credentials.secret, timestamp, "GET", "/user/verify")}]}


class BitgetWebSocket:
    """Bounded reconnect, explicit login/subscription ACKs and text ping/pong.

    A new socket is never current until every subscription is acknowledged.
    Private pushes are hints to REST reconciliation, never fill accounting.
    """
    def __init__(self, *, private: bool, sandbox: bool, credentials: Credentials,
                 subscriptions: list[dict], on_message: Callable[[dict], None],
                 on_health: Callable[[bool], None], clock_ms=None, connector=None):
        self.private, self.credentials = private, credentials
        self.subscriptions, self.on_message, self.on_health = subscriptions, on_message, on_health
        self.clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
        host = "wspap.bitget.com" if sandbox else "ws.bitget.com"
        self.url = f"wss://{host}/v2/ws/{'private' if private else 'public'}"
        self.connector = connector
        self._stop = threading.Event()
        self.thread: threading.Thread | None = None
        self.socket = None
        self.last_message_ms = 0
        self.current = False

    @staticmethod
    def _key(arg: dict) -> str:
        return json.dumps(arg, sort_keys=True, separators=(",", ":"))

    def _health(self, current: bool) -> None:
        self.current = current
        self.on_health(current)

    def _send_subscriptions(self, socket) -> None:
        batch = []
        for subscription in self.subscriptions:
            candidate = {"op": "subscribe", "args": batch + [subscription]}
            if len(json.dumps(candidate, separators=(",", ":")).encode()) > 3500:
                if not batch:
                    raise ExecutionBlocked("subscription exceeds websocket request limit")
                socket.send(json.dumps({"op": "subscribe", "args": batch}))
                batch = []
            batch.append(subscription)
        if batch:
            socket.send(json.dumps({"op": "subscribe", "args": batch}))

    def _session(self, socket) -> None:
        self.socket = socket
        self._health(False)
        pending = {self._key(arg) for arg in self.subscriptions}
        authenticated = not self.private
        if self.private:
            socket.send(json.dumps(websocket_login(self.credentials, self.clock_ms() // 1000)))
        else:
            self._send_subscriptions(socket)
        started = last_ping = last_pong = self.clock_ms()
        while not self._stop.is_set():
            now = self.clock_ms()
            if now - last_pong > 40_000 or (not self.current and now - started > 15_000):
                raise TimeoutError("WebSocket heartbeat/login/subscription timeout")
            if now - last_ping >= 20_000:
                socket.send("ping")
                last_ping = now
            try:
                raw = socket.recv(timeout=1)
            except TimeoutError:
                continue
            self.last_message_ms = self.clock_ms()
            if raw == "pong":
                last_pong = self.last_message_ms
                continue
            message = json.loads(raw)
            if not isinstance(message, dict):
                raise UnknownOutcome("invalid websocket payload")
            if message.get("event") == "error":
                raise ExecutionBlocked("WebSocket rejected login/subscription")
            if message.get("event") == "login":
                if not self.private or str(message.get("code")) != "0":
                    raise ExecutionBlocked("WebSocket login failed")
                authenticated = True
                self._send_subscriptions(socket)
            elif message.get("event") == "subscribe":
                if not authenticated or str(message.get("code", "0")) != "0":
                    raise ExecutionBlocked("WebSocket subscription failed")
                pending.discard(self._key(message.get("arg", {})))
                if not pending:
                    self._health(True)
            elif "data" in message:
                if not authenticated:
                    raise ExecutionBlocked("unauthenticated private data")
                self.on_message(message)

    def run(self) -> None:
        attempt = 0
        while not self._stop.is_set():
            try:
                connector = self.connector
                if connector is None:
                    from websockets.sync.client import connect
                    connector = connect
                with connector(self.url, open_timeout=10, close_timeout=2,
                               ping_interval=None, max_size=2**20, max_queue=256) as socket:
                    self._session(socket)
                attempt = 0
            except Exception:  # noqa: BLE001 - websocket libraries expose multiple disconnect errors
                # Never persist websocket frames: login contains credentials.
                attempt = min(attempt + 1, 5)
            finally:
                self.socket = None
                self._health(False)
            self._stop.wait(min(30, 2 ** attempt))

    def start(self) -> None:
        if self.thread and self.thread.is_alive():
            return
        self._stop.clear()
        self.thread = threading.Thread(target=self.run, daemon=True,
                                       name="bitget-private-ws" if self.private else "bitget-public-ws")
        self.thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self.socket:
            self.socket.close()
        if self.thread and self.thread is not threading.current_thread():
            self.thread.join(timeout=4)


class LiveRuntime:
    """One account, one serialized strategy writer; demo is real exchange demo.

    Injected transports support deterministic failure tests. Explicit live enable
    is required even when an exchange is injected. Credentials are never saved.
    """
    @property
    def halted(self) -> bool:
        return bool(getattr(self, "_halted", False) or getattr(self, "_control_inhibit", False)
                    or not getattr(self, "_bootstrap_complete", True))

    @halted.setter
    def halted(self, value: bool) -> None:
        self._halted = bool(value)

    def __init__(self, store: SQLiteStore, *, mode: str = "demo", strategy: str = "V005",
                 symbols: list[str] | None = None, credentials: Credentials | None = None,
                 enable_live: bool = False, public: BitgetPublic | None = None,
                 exchange: BitgetRestExchange | None = None, clock_ms=None,
                 websocket_factory=BitgetWebSocket, acceptance_evidence: str = ""):
        if mode not in {"demo", "live"} or strategy not in STRATEGIES:
            raise ValueError("invalid exchange mode/strategy")
        if mode == "live" and not enable_live:
            raise ExecutionBlocked("live requires explicit --enable-live")
        if credentials is None or not all((credentials.key, credentials.secret, credentials.passphrase)):
            raise ExecutionBlocked("demo/live requires all three API credentials")
        if store.get_state("paper_venue") is not None or (store.get_state("runtime") or {}).get("mode") == "paper":
            raise ExecutionBlocked("use a separate database for exchange demo/live; paper cash cannot migrate")
        self.store, self.mode, self.strategy = store, mode, strategy
        self.credentials, self.public = credentials, public or BitgetPublic()
        self.clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self.requested_symbols = symbols or ["all"]
        self.websocket_factory = websocket_factory
        self.acceptance_evidence = acceptance_evidence
        self._lock, self._stop, self._dirty = threading.RLock(), threading.Event(), threading.Event()
        self.thread = None
        self.public_ws = self.private_ws = None
        self._public_current = self._private_current = False
        self._rest_reconciled = self._account_verified = self._stop_probe_ok = False
        self._runtime_error: str | None = None
        self.heartbeat_ms = self.clock_ms()
        self.tick_path_complete = True
        self.tick_metrics = {"received_ms": None, "processed_ms": None, "exchange_ms": None,
                             "receive_lag_ms": None, "processing_lag_ms": None, "overflow_count": 0,
                             "out_of_order_count": 0}
        self._diagnostic_sync_ms: int | None = None
        self._checks = {key: {"state": "pending", "reason": "等待实际探测", "checked_at_ms": None}
            for key in ("environment", "credentials", "authentication", "classic_account", "one_way_mode", "crossed_margin",
                        "clock", "contracts", "precision", "tiers", "rwa_filter", "history", "public_stream", "private_stream",
                        "market_freshness", "account_balance", "positions", "working_orders", "fills", "native_plans", "local_diff",
                        "unknown_outcomes", "protection_coverage", "engine")}
        self._metadata_ms = self._last_reconcile_ms = 0
        self._user_halted = False
        self._ticks = queue.Queue(maxsize=10_000)
        self._defer_native_sync = False
        self._native_dirty: set[str] = set()
        self._bootstrap_complete = True
        self._bootstrap_cancel = threading.Event()
        self._bootstrap_pool = None
        self._bootstrap_future = None
        self._bootstrap_symbols: list[str] = []
        self._next_stop_sync_ms: dict[str, int] = {}
        self.clock_offset_ms = None
        self.feed_status = "等待自动初始化"
        self.halted = True
        self.positions: dict[str, Position] = {}
        self.position_strategies: dict[str, str] = {}
        self.pending: dict[str, dict] = {}
        self.applied: dict[str, dict] = {}
        self.position_intents: dict[str, list[str]] = {}
        self.cooldown: dict[str, int] = {}
        self.indicators: dict[str, IndicatorState] = {}
        self.instruments, self.tiers, self.bootstrap = {}, {}, {}
        self.marks: dict[str, Decimal] = {}
        self.tick_times: dict[str, int] = {}
        self._tick_signatures: dict[str, tuple] = {}
        self.ready_symbols: set[str] = set()
        self.alerts: list[dict] = []
        self.account: dict = {}
        self.last_bar_ms = None
        self.monitoring_count = 0
        self._funding_known = False
        self._funding_last_ms = self.store.get_state("exchange_funding_cursor_ms", 0)
        self._funding_attempt_ms = 0
        self._cost_start_ms = self.store.get_state("exchange_cost_start_ms", self.clock_ms())
        self.store.set_state("exchange_cost_start_ms", self._cost_start_ms)
        fingerprint = hashlib.sha256(credentials.key.encode()).hexdigest()
        self._account_fingerprint = fingerprint
        previous_account = self.store.get_state("exchange_account_fingerprint")
        if previous_account is not None and previous_account != fingerprint:
            raise ExecutionBlocked("database belongs to a different API account")
        self.store.set_state("exchange_account_fingerprint", fingerprint)
        self._restore()
        self.exchange = exchange or BitgetRestExchange(credentials, sandbox=mode == "demo",
            trading_enabled=True, readiness_provider=self.readiness, clock_ms=self.clock_ms)
        self.exchange.readiness_provider = self.readiness
        self.coordinator = ExecutionCoordinator(store, self.exchange, mode=mode, clock_ms=self.clock_ms)

    def _restore(self) -> None:
        saved = self.store.get_state("exchange_runtime")
        if not saved:
            return
        if saved.get("mode") != self.mode:
            raise ExecutionBlocked("database exchange environment differs from requested mode")
        self.strategy = saved["strategy"]
        self.positions = {s: Position.load_state(p) for s, p in saved.get("positions", {}).items()}
        self.position_strategies = saved.get("position_strategies", {})
        self.pending, self.applied = saved.get("pending", {}), saved.get("applied", {})
        self.cooldown = saved.get("cooldown", {})
        self.position_intents = saved.get("position_intents", {})
        self._user_halted = bool(saved.get("user_halted", False))
        # A process restart always rechecks venue state before new exposure.
        self.halted = True

    def _save(self) -> None:
        self.store.set_state("exchange_runtime", clean({"mode": self.mode, "strategy": self.strategy,
            "positions": {s: p.dump_state() for s, p in self.positions.items()},
            "position_strategies": self.position_strategies, "pending": self.pending,
            "applied": self.applied, "cooldown": self.cooldown, "halted": self.halted,
            "position_intents": self.position_intents, "user_halted": self._user_halted}))

    def _alert(self, message: str, symbol: str | None = None) -> None:
        item = {"time": self.clock_ms(), "message": message, "symbol": symbol}
        self.alerts.append(item)
        self.alerts = self.alerts[-100:]
        self.store.event("EXCHANGE_ALERT", item)

    def _progress(self, data: dict) -> None:
        with self._lock:
            self.bootstrap[data["symbol"]] = {**self.bootstrap.get(data["symbol"], {}), **data}

    def readiness(self) -> LiveReadiness:
        now = self.clock_ms()
        return LiveReadiness(classic_account=self._account_verified, one_way_mode=self._account_verified,
            crossed_margin=self._account_verified,
            metadata_verified=bool(self.instruments) and now - self._metadata_ms < HOUR,
            fresh_clock=self.clock_offset_ms is not None and abs(self.clock_offset_ms) <= 1000 and
                self.exchange.clock_checked_ms is not None and now - self.exchange.clock_checked_ms < 60_000,
            rest_reconciled=self._rest_reconciled and now - self._last_reconcile_ms < 15_000,
            private_websocket_current=self._private_current,
            native_stop_readback_verified=self._stop_probe_ok,
            venue_acceptance_evidence=self.acceptance_evidence)

    def _health(self, symbol: str) -> HealthSnapshot:
        return HealthSnapshot(self.clock_ms() + (self.clock_offset_ms or 0) - self.tick_times.get(symbol, 0),
            self.clock_offset_ms or 0, self._rest_reconciled,
            rate_limited=self.clock_ms() < self.exchange.blocked_until_ms,
            private_stream_ok=self._private_current and self._public_current)

    def _stream_health(self, private: bool, current: bool) -> None:
        with self._lock:
            key = "private_stream" if private else "public_stream"
            previous = self._checks[key]["state"]
            self._checked(key, "passed" if current else "failed" if previous in {"passed", "failed"} else "pending",
                "登录及全部订阅ACK已确认" if current else "连接中断，等待重新登录/全部订阅ACK")
            if private:
                self._private_current = current
            else:
                self._public_current = current
            if not current:
                self._rest_reconciled = False
                if not private:
                    self.tick_path_complete = False
            self._dirty.set()

    def _private_message(self, message: dict) -> None:
        # Bitget has no monotonic account-wide sequence suitable for lossless
        # replay. Always reconcile orders/fills/positions from signed REST.
        if message.get("arg", {}).get("channel") in {"orders", "fill", "positions", "account"}:
            self._dirty.set()

    def _public_message(self, message: dict) -> None:
        if message.get("arg", {}).get("channel") != "ticker":
            return
        symbol = message.get("arg", {}).get("instId")
        for row in message.get("data", []):
            ts = int(row.get("ts", message.get("ts", 0)))
            if symbol in self.instruments:
                try:
                    self._ticks.put_nowait((symbol, D(str(row["lastPr"])), ts,
                        D(str(row.get("markPrice", row["lastPr"]))), self.clock_ms()))
                except queue.Full:
                    self._public_current = False
                    self._rest_reconciled = False
                    self.tick_path_complete = False
                    self.tick_metrics["overflow_count"] += 1
                    self._dirty.set()
                    raise ExecutionBlocked("ticker queue overflow; exposure blocked")

    def _socket_start(self) -> None:
        if self.public_ws is not None or self.private_ws is not None:
            raise ExecutionBlocked("WebSocket managers already started")
        symbols = sorted(self.instruments)
        if len(symbols) > 1000:
            raise ExecutionBlocked("public universe exceeds 1000 channels per socket")
        # The websocket client chunks requests below the 4096-byte frame limit.
        public_args = [{"instType": "USDT-FUTURES", "channel": "ticker", "instId": s} for s in symbols]
        # Classic v2 orders pushes carry fill updates. The standalone `fill`
        # topic belongs to UTA v3 and must not be subscribed on this adapter.
        private_args = [{"instType": "USDT-FUTURES", "channel": c, "instId": "default"}
                        for c in ("orders", "positions")]
        private_args.append({"instType": "USDT-FUTURES", "channel": "account", "coin": "default"})
        for private, args in ((False, public_args), (True, private_args)):
            stream = self.websocket_factory(private=private, sandbox=self.mode == "demo",
                credentials=self.credentials, subscriptions=args,
                on_message=self._private_message if private else self._public_message,
                on_health=lambda ok, p=private: self._stream_health(p, ok),
                clock_ms=lambda: self.clock_ms() + (self.clock_offset_ms or 0))
            if private:
                self.private_ws = stream
            else:
                self.public_ws = stream
            stream.start()
        self._streams_started_ms = self.clock_ms()

    def equity(self) -> Decimal:
        return D(str(self.account.get("accountEquity", "0")))

    def wallet_balance(self) -> Decimal | None:
        try:
            wallet = self.equity() - D(str(self.account["unrealizedPL"]))
        except (KeyError, InvalidOperation):
            return None
        return wallet if wallet.is_finite() else None

    def used_margin(self) -> Decimal:
        # Venue available balance includes both order reservations and margin.
        available = D(str(self.account.get("available", "0")))
        return max(D(0), self.equity() - available)

    def warmup(self, symbol: str, rows: list[list]) -> None:
        """Use Runtime.warmup's indicator pipeline without paper position replay."""
        saved = self.store.get_state(f"indicator:{symbol}")
        state = IndicatorState.load_state(saved) if saved else IndicatorState(symbol)
        for row in rows:
            if state.last_open_ms is None or int(row[0]) > state.last_open_ms:
                state.update(candle_from_row(symbol, row))
        self.indicators[symbol] = state
        self.store.set_state(f"indicator:{symbol}", state.dump_state())
        self.ready_symbols.add(symbol)

    def _ensure_clock(self) -> None:
        checked = self.exchange.clock_checked_ms
        if checked is None or self.clock_ms() - checked >= 30_000:
            self.clock_offset_ms = self.exchange.sync_clock()

    def _probe_account(self, *, full: bool = True) -> None:
        self._ensure_clock()
        try:
            accounts = self.exchange.accounts()
        except Exception as exc:
            self._checked("authentication", "failed", "签名账户请求失败：" + type(exc).__name__)
            raise
        self._checked("authentication", "passed", "签名私有账户端点请求成功")
        usdt = [a for a in accounts if a.get("marginCoin") == "USDT"]
        if len(usdt) != 1:
            raise ExecutionBlocked("classic USDT account is not uniquely identified")
        self._checked("classic_account", "passed", "经典v2端点已返回唯一USDT保证金账户")
        for symbol in self.instruments if full else []:
            self._ensure_clock()
            account = self.exchange.account(symbol)
            self._checked("one_way_mode", "passed" if account.get("posMode") == "one_way_mode" else "failed", "逐合约实际账户持仓模式检查")
            self._checked("crossed_margin", "passed" if account.get("marginMode") == "crossed" else "failed", "逐合约实际账户共享保证金模式检查")
            if account.get("posMode") != "one_way_mode" or account.get("marginMode") != "crossed":
                raise ExecutionBlocked("set Bitget classic account to one-way crossed before starting")
        self.account = usdt[0]
        if not all(k in self.account for k in ("accountEquity", "available")):
            raise ExecutionBlocked("exchange account balance fields missing")
        if not all(D(str(self.account[k])).is_finite() for k in ("accountEquity", "available")):
            raise ExecutionBlocked("nonfinite exchange balances")
        self._checked("account_balance", "passed", "真实账户权益与可用保证金已验证")
        self._account_verified = True
        # This is endpoint capability verification, not a claim that any demo
        # order has been accepted. Every actual fill still requires strict SL readback.
        plans = self.exchange._request("GET", "/api/v2/mix/order/orders-plan-pending",
            {"productType": "USDT-FUTURES", "planType": "profit_loss"})
        if not isinstance(plans, dict) or not isinstance(plans.get("entrustedList"), list):
            raise ExecutionBlocked("native stop endpoint unavailable")
        self._stop_probe_ok = True

    def bootstrap_market(self) -> None:
        """Authenticate and restore management before downloading other history.

        One worker performs public reads/cache writes. Only the trading writer
        applies indicators, account-mode checks, orders or protection changes.
        """
        self._bootstrap_complete = False
        self._bootstrap_cancel.clear()
        self.clock_offset_ms = self.exchange.sync_clock()
        eligible = {}
        for row in self.public.contracts():
            try:
                instrument = approved_instrument(row)
                eligible[instrument.symbol] = instrument
            except MarketError:
                continue
        requested = sorted(eligible) if self.requested_symbols == ["all"] else self.requested_symbols
        owned_symbols = set(self.positions) | {meta["signal"]["symbol"] for meta in self.pending.values()}
        symbols = sorted(set(requested) | owned_symbols)
        self.monitoring_count = len(symbols)
        for symbol in symbols:
            if symbol not in eligible:
                if symbol in owned_symbols:
                    raise ExecutionBlocked("owned position metadata unavailable; retain venue protection for review")
                self._alert("标的未通过官方永续/加密/RWA排除检查", symbol)
                continue
            self.instruments[symbol] = eligible[symbol]
            saved = self.store.get_state(f"indicator:{symbol}")
            self.indicators[symbol] = IndicatorState.load_state(saved) if saved else IndicatorState(symbol)
            self.bootstrap[symbol] = {"symbol": symbol, "stage": "queued", "downloaded": 0, "total": 28800}
        if not self.instruments:
            raise ExecutionBlocked("no approved perpetual instruments")
        self._metadata_ms = self.clock_ms()
        for key in ("contracts", "precision", "rwa_filter"):
            self._checked(key, "passed", "官方合约精度与资产分类已逐合约验证")
        self._probe_account(full=False)
        # No tick or history strategy action runs before this real REST
        # ownership/quantity/native-protection reconciliation succeeds.
        self._socket_start()
        self.reconcile()
        self.feed_status = "恢复仓位实时管理；历史由单独下载工人逐合约初始化"
        self._bootstrap_symbols = sorted(self.instruments, key=lambda symbol: (symbol not in owned_symbols, symbol))
        self._bootstrap_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="bitget-live-history")
        self._advance_bootstrap()

    def _download_history(self, symbol: str):
        rows = self.public.tiers(symbol)
        tiers = [LeverageTier(int(r["leverage"]), D(r["endUnit"]), int(r["level"]),
            D(r["startUnit"])) for r in rows]
        result = Bootstrapper(self.public, self.cache, self._progress,
            cancelled=lambda: self._stop.is_set() or self._bootstrap_cancel.is_set()).run(symbol)
        return tiers, result

    def _advance_bootstrap(self) -> None:
        """Nonblocking handover; called only by the existing trading writer."""
        if self._bootstrap_complete or self._stop.is_set():
            return
        if self._bootstrap_future is not None:
            symbol, future = self._bootstrap_future
            if not future.done():
                return
            self._bootstrap_future = None
            try:
                tiers, result = future.result()
                # Account mode is checked on the writer before this symbol can
                # become eligible for entry/add. History alone grants no authority.
                account = self.exchange.account(symbol)
                if account.get("posMode") != "one_way_mode" or account.get("marginMode") != "crossed":
                    raise ExecutionBlocked("symbol account mode is not one-way crossed")
                self.tiers[symbol] = tiers
                if result.ready:
                    self.warmup(symbol, result.rows)
                else:
                    self._alert(result.reason, symbol)
            except Exception as exc:  # noqa: BLE001 -- isolate download failures without suspending exits
                self.tiers[symbol] = []
                self.ready_symbols.discard(symbol)
                self._progress({"symbol": symbol, "stage": "failed", "reason": "历史或账户检查失败："+type(exc).__name__})
                self._alert("历史或账户检查失败；保留退出管理："+type(exc).__name__, symbol)
        if self._bootstrap_symbols:
            symbol = self._bootstrap_symbols.pop(0)
            self._bootstrap_future = (symbol, self._bootstrap_pool.submit(self._download_history, symbol))
        else:
            self._bootstrap_complete = True
            valid = bool(self.ready_symbols) and all(self.tiers.get(s) for s in self.ready_symbols)
            for key in ("tiers", "one_way_mode", "crossed_margin"):
                self._checked(key, "passed" if valid else "failed", "启用标的历史、档位与单向全仓已核验；失败合约单独隔离")
            if self._bootstrap_pool is not None:
                self._bootstrap_pool.shutdown(wait=False)
                self._bootstrap_pool = None

    @property
    def cache(self) -> CandleCache:
        if not hasattr(self, "_cache"):
            self._cache = CandleCache(self.store)
        return self._cache

    def _oid(self, symbol: str, timestamp: int, purpose: str) -> str:
        value = f"{self.mode}:{symbol}:{timestamp}:{purpose}"
        return "bg" + hashlib.sha256(value.encode()).hexdigest()[:22]

    def submit_signal(self, signal: Signal) -> bool:
        with self._lock:
            if self.halted or self.store.get_state("execution_halt") or signal.symbol not in self.ready_symbols:
                return False
            if signal.symbol in self.positions or any(p["signal"]["symbol"] == signal.symbol for p in self.pending.values()):
                return False
            if signal.signal_time_ms < self.cooldown.get(f"{signal.symbol}:{signal.side}", 0):
                return False
            instrument = self.instruments[signal.symbol]
            wallet = self.wallet_balance()
            if wallet is None:
                return False
            sizing = size_entry(signal, self.equity(), self.used_margin(), self.tiers[signal.symbol],
                                STRATEGIES[self.strategy], instrument.max_leverage, wallet_balance=wallet)
            if not sizing:
                return False
            price = instrument.round_price(signal.price)
            quantity = instrument.round_quantity(sizing.quantity)
            if quantity < instrument.min_quantity or quantity * price < instrument.min_notional:
                return False
            sizing = replace(sizing, quantity=quantity, notional=quantity * price,
                             margin=quantity * price / sizing.leverage)
            signal = replace(signal, price=price)
            self._health(signal.symbol).check()
            self.exchange.validate_readiness()
            self.exchange.set_leverage(signal.symbol, sizing.leverage)
            oid = self._oid(signal.symbol, signal.signal_time_ms, "entry")
            stop = price * (1 - D(".04") if signal.side == 1 and signal.symbol in MAJORS else
                1 + D(".04") if signal.side == -1 and signal.symbol in MAJORS else
                1 - signal.side * D(".033"))
            stop = instrument.round_price(stop)
            intent = OrderIntent(oid, signal.symbol, "buy" if signal.side == 1 else "sell", quantity,
                stop, price, signal.signal_time_ms + 6 * BAR_MS)
            self.pending[oid] = {"signal": clean(asdict(signal)), "sizing": clean(asdict(sizing)),
                "strategy": self.strategy, "layer": 0}
            self._save()  # durable strategy metadata before network mutation
            try:
                snapshot = self.coordinator.submit_entry(intent, self._health(signal.symbol))
            except Exception:
                self._dirty.set()
                raise
            if snapshot:
                self._apply_snapshot(snapshot)
            elif (self.store.get_intent(oid) or {}).get("status") == "REJECTED":
                self.pending.pop(oid, None)
            self._save()
            return snapshot is not None

    def _apply_snapshot(self, snapshot: OrderSnapshot) -> None:
        meta = self.pending.get(snapshot.client_oid)
        if meta is None:
            return
        total = sum((f.quantity for f in snapshot.fills), D(0))
        nominal = sum((f.quantity * f.price for f in snapshot.fills), D(0))
        prior = self.applied.get(snapshot.client_oid, {"quantity": "0", "notional": "0"})
        qty, cash = total - D(prior["quantity"]), nominal - D(prior["notional"])
        if qty < 0 or (qty == 0 and cash != 0) or total != snapshot.filled_quantity:
            self.coordinator.halt("fill cumulative changed/regressed during strategy reconciliation")
            raise ExecutionBlocked("fill cumulative conflict")
        signal, sizing = parse_signal(meta["signal"]), parse_sizing(meta["sizing"])
        symbol, index = signal.symbol, int(meta["layer"])
        if qty > 0:
            p = self.positions.get(symbol)
            price = cash / qty
            exchange_times = [f.ts_ms for f in snapshot.fills if getattr(f, "ts_ms", 0) > 0]
            if len(exchange_times) != len(snapshot.fills):
                # Missing exchange time cannot silently extend holding expiry on
                # recovery. Keep exposure managed, use earlier intent creation,
                # and stop all new exposure until the missing data is reviewed.
                self.coordinator.halt("exchange fill timestamp missing; conservative intent-time expiry")
            fill_time = min(exchange_times) if exchange_times else int(
                (self.store.get_intent(snapshot.client_oid) or {}).get("created_ms", signal.signal_time_ms))
            if p is None:
                if index != 0 or D(prior["quantity"]) > 0:
                    self.coordinator.halt("late entry fill after position closure")
                    raise ExecutionBlocked("late fill requires manual recovery")
                p = Position.open(replace(signal, price=price), replace(sizing,
                    quantity=qty, margin=qty * price / sizing.leverage), fill_time)
                self.positions[symbol] = p
                self.position_strategies[symbol] = meta["strategy"]
                self.cooldown[f"{symbol}:{signal.side}"] = p.fill_time_ms + COOLDOWN
            else:
                old_stop = p.stop_price
                layer = Layer(nominal / total, total, nominal / p.leverage, fill_time)
                if index < len(p.layers):
                    layer = replace(layer, opened_at_ms=p.layers[index].opened_at_ms)
                    p.layers[index] = layer
                elif index == len(p.layers):
                    p.layers.append(layer)
                else:
                    raise ExecutionBlocked("noncontiguous fill layers")
                if index > 0:
                    p.stop = p.side * (old_stop / p.avg_price - 1)
                    p.best = p.direction_return(price)
                    p.rebound_active, p.reb_best = False, None
                    p.add_attempted = False
            if index == 0:
                p.original_margin = p.layers[0].margin
            owned = self.position_intents.setdefault(symbol, [])
            if snapshot.client_oid not in owned:
                owned.append(snapshot.client_oid)
            raw = self.store.get_intent(snapshot.client_oid) or {}
            identity = {"account": self._account_fingerprint, "environment": self.mode,
                "symbol": symbol, "side": "buy" if p.side == 1 else "sell",
                "lifecycle_ms": p.fill_time_ms, "purpose": "native_loss", "venue_id": raw.get("stop_id")}
            if raw.get("protection_identity", identity) != identity:
                self.coordinator.halt("fill protection belongs to a different position lifecycle")
                raise ExecutionBlocked("native protection lifecycle mismatch")
            if raw:
                self.store.update_intent(snapshot.client_oid, raw["status"], protection_identity=identity)
            self.applied[snapshot.client_oid] = {"quantity": str(total), "notional": str(nominal)}
            self.store.event("EXCHANGE_STRATEGY_FILL", {"client_oid": snapshot.client_oid,
                "symbol": symbol, "quantity": qty, "price": price, "layer": index})
        if snapshot.status in {"FILLED", "CANCELED", "REJECTED"}:
            self.pending.pop(snapshot.client_oid, None)

    def reconcile(self) -> None:
        with self._lock:
            for key in ("positions", "working_orders", "fills", "native_plans", "local_diff", "unknown_outcomes", "protection_coverage"):
                self._checks[key] = {"state": "pending", "reason": "本次实际对账尚未完成", "checked_at_ms": None}
            try:
                self._reconcile()
            except Exception as exc:
                self._rest_reconciled = False
                self._checked("local_diff", "failed", "实际对账未完成：" + type(exc).__name__)
                if self.store.get_state("execution_halt"):
                    self._checked("unknown_outcomes", "failed", "执行异常待核验，禁止据旧证据继续操作")
                raise

    def _reconcile(self) -> None:
        with self._lock:
            self._rest_reconciled = False
            for raw in self.store.intents():
                owned = {oid for ids in self.position_intents.values() for oid in ids}
                if raw["client_oid"] not in self.pending and raw["client_oid"] not in owned:
                    continue
                snapshot = self.coordinator.reconcile(raw["client_oid"])
                if snapshot is None:
                    raise ExecutionBlocked("intent REST reconciliation unresolved")
                self._apply_snapshot(snapshot)
            rows = self.exchange.positions()
            venue: dict[str, Decimal] = {}
            for row in rows:
                qty = D(str(row["total"]))
                if qty == 0:
                    continue
                symbol = row["symbol"].upper()
                if row.get("posMode") != "one_way_mode" or row.get("marginMode") != "crossed":
                    raise ExecutionBlocked("venue position mode changed")
                side = 1 if row.get("holdSide") == "long" else -1 if row.get("holdSide") == "short" else 0
                if not side or symbol in venue:
                    raise ExecutionBlocked("ambiguous venue position side")
                venue[symbol] = side * qty
            for symbol, p in list(self.positions.items()):
                actual = venue.pop(symbol, D(0))
                if actual == 0:
                    self._close_position(symbol)
                    self.store.event("VENUE_POSITION_CLOSED", {"symbol": symbol})
                elif actual != p.side * p.quantity:
                    raise ExecutionBlocked("venue/local quantity mismatch; external/manual fill requires review")
            if venue:
                raise ExecutionBlocked("unowned venue positions; cannot infer strategy from balances")
            known = {x["client_oid"] for x in self.store.intents()}
            for order in self.exchange.open_orders():
                if order.get("clientOid") not in known:
                    raise ExecutionBlocked("unowned exchange open order")
            self._reconcile_stops()
            self._probe_account(full=False)
            self._last_reconcile_ms = self.clock_ms()
            self._rest_reconciled = True
            self._audit_venue()
            self._save()

    def _close_position(self, symbol: str) -> None:
        for oid in self.position_intents.pop(symbol, []):
            raw = self.store.get_intent(oid)
            if raw:
                self.store.update_intent(oid, raw["status"], position_status="CLOSED")
        self.positions.pop(symbol, None)
        self.position_strategies.pop(symbol, None)

    def _reconcile_stops(self) -> None:
        intents = self.store.intents()
        by_stop = {str(x["stop_id"]): x for x in intents if x.get("stop_id")}
        by_oid = {x["client_oid"]: x for x in intents}
        for stop in self.exchange.pending_stops():
            stop_id, symbol = str(stop.get("orderId", "")), stop.get("symbol", "").upper()
            client_oid = str(stop.get("clientOid", ""))
            raw = by_stop.get(stop_id) or by_oid.get(client_oid) or by_oid.get(client_oid.removesuffix("_sl"))
            if raw is None or raw["symbol"] != symbol:
                raise ExecutionBlocked("unowned pending native stop requires operator review")
            if symbol not in self.positions and not any(m["signal"]["symbol"] == symbol for m in self.pending.values()):
                self.exchange.cancel_stop(stop_id, symbol)
                self.store.event("ORPHAN_OWNED_STOP_CANCELED", {"symbol": symbol, "stop_id": stop_id})

    def _exit(self, p: Position, reason: str, timestamp: int) -> None:
        # Cancel all possible future fills before flattening confirmed exposure.
        for oid, meta in list(self.pending.items()):
            if meta["signal"]["symbol"] == p.symbol:
                result = self.coordinator.cancel_residual(oid)
                if result:
                    self._apply_snapshot(result)
        quantity = self.exchange.position_quantity(p.symbol, "buy" if p.side == 1 else "sell")
        if quantity > 0:
            oid = self._oid(p.symbol, p.fill_time_ms, "exit")
            self.store.event("EXCHANGE_EXIT_REQUEST", {"symbol": p.symbol, "reason": reason, "client_oid": oid})
            self.coordinator.exit_position(oid, p.symbol, "buy" if p.side == 1 else "sell", quantity)
        # Venue read-back, not an acknowledgement, decides if the position closed.
        remaining = self.exchange.position_quantity(p.symbol, "buy" if p.side == 1 else "sell")
        if remaining == 0:
            self._close_position(p.symbol)
            self._reconcile_stops()
        else:
            self.coordinator.halt("reduce-only exit did not flatten venue position")
        self._rest_reconciled = False
        self._dirty.set()
        self._save()

    def _add(self, p: Position, price: Decimal, timestamp: int) -> None:
        if self.halted or p.symbol not in self.ready_symbols:
            p.add_attempted = True  # A crossed threshold while paused is consumed, never chased on resume.
            return
        if self.store.get_state("execution_halt") or any(
            m["signal"]["symbol"] == p.symbol for m in self.pending.values()):
            return
        self._health(p.symbol).check()
        instrument = self.instruments[p.symbol]
        nominal = p.original_margin * p.leverage
        qty = instrument.round_quantity(nominal / price)
        if qty < instrument.min_quantity or qty * price < instrument.min_notional:
            p.add_attempted = True
            return
        if not any(t.initial_leverage >= p.leverage and p.quantity * price + qty * price <= t.notional_cap
                   for t in self.tiers[p.symbol]) or self.used_margin() + nominal / p.leverage + nominal * D(".0006") > self.equity():
            p.add_attempted = True
            return
        index = len(p.layers)
        signal = Signal(p.symbol, p.side, timestamp, price, self.indicators[p.symbol].mean_quote_volume)
        # Additions keep the original actual per-layer margin; no V005 recapping.
        from .strategy import Sizing
        sizing = Sizing(p.original_margin, nominal / p.leverage, p.leverage, nominal, qty,
                        nominal * D(".0006"), False, STRATEGIES[self.position_strategies[p.symbol]])
        oid = self._oid(p.symbol, p.fill_time_ms, f"add{index}")
        # A market add may already be above the tightened stop. The native stop
        # uses the current book's absolute protection price, never a fictitious fill.
        stop = instrument.round_price(p.stop_price)
        if p.side * (price - stop) <= 0:
            return
        intent = OrderIntent(oid, p.symbol, "buy" if p.side == 1 else "sell", qty, stop,
                             price, timestamp + BAR_MS, "market")
        self.pending[oid] = {"signal": clean(asdict(signal)), "sizing": clean(asdict(sizing)),
                            "strategy": self.position_strategies[p.symbol], "layer": index}
        self._save()
        result = self.coordinator.submit_entry(intent, self._health(p.symbol))
        if result:
            self._apply_snapshot(result)
        self._save()

    def on_tick(self, symbol: str, price: Decimal, timestamp: int, *, mark_price: Decimal | None = None,
                received_ms: int | None = None) -> None:
        with self._lock:
            if not price.is_finite() or price <= 0:
                raise ValueError("invalid live ticker price")
            out_of_order = timestamp < self.tick_times.get(symbol, 0)
            now = self.clock_ms()
            received_ms = now if received_ms is None else received_ms
            age = now + (self.clock_offset_ms or 0) - timestamp
            if age < 0:
                self._rest_reconciled = False
                return
            self.tick_metrics.update(exchange_ms=timestamp, received_ms=received_ms, processed_ms=now,
                receive_lag_ms=received_ms + (self.clock_offset_ms or 0) - timestamp,
                processing_lag_ms=max(0, now-received_ms))
            if out_of_order:
                self.tick_metrics["out_of_order_count"] += 1
                p = self.positions.get(symbol)
                # A late observed high can tighten this lifecycle's protection,
                # but cannot rewind the current mark, trigger an add or create
                # a historical stop fill. Prices from before entry are excluded.
                if p is not None and timestamp >= p.fill_time_ms and p.direction_return(price) > p.best:
                    _update(p, price)
                    if p.next_add_price is not None and p.side * (price-p.next_add_price) >= 0:
                        p.add_attempted = True
                    if self._defer_native_sync:
                        self._native_dirty.add(symbol)
                    else:
                        self._sync_native_stops(p)
                    self._save()
                return
            if self.tick_times.get(symbol) and timestamp-self.tick_times[symbol] > 10_000:
                self.tick_path_complete = False
            fresh = age <= 3000
            if not fresh:
                self._rest_reconciled = False
            signature = (timestamp, price, mark_price)
            if self._tick_signatures.get(symbol) == signature:
                return
            self._tick_signatures[symbol] = signature
            self.tick_times[symbol], self.marks[symbol] = timestamp, price
            p = self.positions.get(symbol)
            if p is None:
                return
            if fresh and (_at_stop(p, price) or (mark_price is not None and _at_stop(p, mark_price))):
                self._exit(p, p.stop_reason, timestamp)
                return
            if p.symbol not in MAJORS and p.best < D(".03") and not p.rebound_active and p.direction_return(price) <= D("-.03"):
                p.rebound_active, p.reb_best = True, D("-.03")
            _update(p, price)
            if p.next_add_price is not None and p.side * (price - p.next_add_price) >= 0:
                if fresh:
                    self._add(p, price, timestamp)
                else:
                    p.add_attempted = True
            if symbol in self.positions:
                if self._defer_native_sync:
                    self._native_dirty.add(symbol)
                else:
                    self._sync_native_stops(p)
            self._save()

    def _sync_native_stops(self, p: Position) -> None:
        # All amendments share the runtime writer lock. REST completion cannot
        # race a newer tick or a new position lifecycle on the same symbol.
        with self._lock:
            self._sync_native_stops_locked(p)

    def _sync_native_stops_locked(self, p: Position) -> None:
        if not self.position_intents.get(p.symbol):
            return
        if self.positions.get(p.symbol) is not p:
            raise ExecutionBlocked("stale position cannot amend protection")
        target = self.instruments[p.symbol].round_price(p.stop_price)
        try:
            for oid in self.position_intents.get(p.symbol, []):
                raw = self.store.get_intent(oid) or {}
                identity = {"account": self._account_fingerprint, "environment": self.mode,
                    "symbol": p.symbol, "side": "buy" if p.side == 1 else "sell",
                    "lifecycle_ms": p.fill_time_ms, "purpose": "native_loss", "venue_id": raw.get("stop_id")}
                if (raw.get("symbol") != p.symbol or raw.get("side") != identity["side"]
                    or raw.get("position_status") == "CLOSED"
                    or raw.get("protection_identity", identity) != identity):
                    raise UnknownOutcome("native stop ownership differs from position lifecycle")
                recorded_target = D(raw.get("managed_stop_price", raw.get("stop_price", "0")))
                if p.side * (target - recorded_target) <= 0:
                    continue
                # Preserve the newest target separately while coalescing REST
                # updates. Every observed tick has already updated p.best.
                version = int(raw.get("stop_target_version", 0))
                if raw.get("target_stop_price") != str(target):
                    version += 1
                self.store.update_intent(oid, raw["status"], target_stop_price=str(target),
                    stop_target_version=version, protection_identity=identity)
                if self.clock_ms() < self._next_stop_sync_ms.get(oid, 0):
                    self._native_dirty.add(p.symbol)
                    continue
                stop_id = raw.get("stop_id")
                if not stop_id:
                    raise UnknownOutcome("owned fill has no confirmed native stop")
                confirmation = self.exchange.query_stop(stop_id, p.symbol)
                if (not confirmation or not confirmation.active or not confirmation.native
                    or confirmation.stop_id != stop_id or confirmation.symbol != p.symbol
                    or confirmation.side != identity["side"]):
                    raise UnknownOutcome("owned native stop absent")
                if raw.get("stop_amend_pending"):
                    sent_price = D(raw.get("stop_sent_price", raw.get("target_stop_price", "0")))
                    if sent_price <= 0 or p.side * (confirmation.trigger_price-sent_price) < 0:
                        raise UnknownOutcome("previous native amendment still unresolved; do not resend")
                if p.side * (target - confirmation.trigger_price) <= 0:
                    self.store.update_intent(oid, raw["status"], protection_identity=identity,
                        managed_stop_price=str(confirmation.trigger_price),
                        confirmed_stop_price=str(confirmation.trigger_price), stop_amend_pending=False,
                        unknown_protection_since_ms=None)
                    continue  # Tick rounding must never loosen native protection.
                quantity = D(raw.get("filled_quantity", str(confirmation.quantity)))
                self._next_stop_sync_ms[oid] = self.clock_ms() + 1000
                self.store.update_intent(oid, raw["status"], stop_amend_pending=True,
                    target_stop_price=str(target), stop_target_version=version, protection_identity=identity,
                    stop_sent_price=str(target), stop_sent_version=version,
                    unknown_protection_since_ms=raw.get("unknown_protection_since_ms") or self.clock_ms())
                confirmation = self.exchange.amend_stop(stop_id, p.symbol, target, quantity)
                if (not confirmation or not confirmation.active or confirmation.symbol != p.symbol
                    or not confirmation.native or confirmation.stop_id != stop_id
                    or confirmation.side != ("buy" if p.side == 1 else "sell")
                    or confirmation.trigger_price != target or confirmation.quantity < quantity):
                    raise UnknownOutcome("native trailing amendment readback mismatch")
                current = self.store.get_intent(oid) or {}
                if current.get("stop_target_version") != version or current.get("protection_identity") != identity:
                    raise UnknownOutcome("stale native amendment acknowledgement")
                self.store.update_intent(oid, raw["status"], managed_stop_price=str(target),
                    confirmed_stop_price=str(target), stop_confirmed_version=version,
                    managed_stop_quantity=str(quantity), stop_amend_pending=False, unknown_protection_since_ms=None)
        except Exception as exc:  # noqa: BLE001 - fail closed at runtime safety boundary
            self.coordinator.halt("native trailing protection unconfirmed: " + type(exc).__name__)
            self._exit(p, "native_trailing_unconfirmed", self.clock_ms())
            raise ExecutionBlocked("native trailing readback failed; flatten attempted") from None

    def on_candle(self, candle: Candle, *, scan: bool = True) -> None:
        with self._lock:
            state = self.indicators.setdefault(candle.symbol, IndicatorState(candle.symbol))
            if state.last_open_ms is not None and candle.open_time_ms <= state.last_open_ms:
                return
            gap = state.last_open_ms is not None and candle.open_time_ms - state.last_open_ms != BAR_MS
            p = self.positions.get(candle.symbol)
            # Closed bars drive only close/hour rules and signals. Stops and adds
            # are processed solely from actual observed price pushes.
            if p and scan:
                if gap:
                    self._exit(p, "data_gap", self.clock_ms())
                elif p.symbol not in MAJORS and candle.close_time_ms >= p.fill_time_ms + COOLDOWN:
                    self._exit(p, "expiry_168h", self.clock_ms())
                elif p.symbol in MAJORS and p.side == 1:
                    if state.daily_atr is not None and candle.close < p.avg_price * (1 + p.best) - 4 * state.daily_atr:
                        self._exit(p, "chandelier", self.clock_ms())
                    elif candle.close_time_ms % HOUR == 0 and p.direction_return(candle.close) >= D(".04"):
                        _tighten(p, D(0), "hourly_breakeven")
                        self._sync_native_stops(p)
            signal = state.update(candle)
            self.store.set_state(f"indicator:{candle.symbol}", state.dump_state())
            self.last_bar_ms = max(self.last_bar_ms or 0, candle.close_time_ms)
            if signal and scan and not gap and 0 <= self.clock_ms() + (self.clock_offset_ms or 0) - candle.close_time_ms <= BAR_MS:
                self.submit_signal(signal)
            self._save()

    def poll_symbol(self, symbol: str, *, scan: bool = True) -> None:
        self.heartbeat_ms = self.clock_ms()
        now = self.clock_ms() + (self.clock_offset_ms or 0)
        self.cache.put(symbol, self.public.latest(symbol), now)
        state = self.indicators[symbol]
        start = (state.last_open_ms if state.last_open_ms is not None else now // BAR_MS * BAR_MS - BAR_MS) + BAR_MS
        end = now // BAR_MS * BAR_MS
        rows = self.cache.rows(symbol, start, end)
        present = {int(r[0]) for r in rows}
        if any(t not in present for t in range(start, end, BAR_MS)):
            for left in range(start, end, 200 * BAR_MS):
                self.cache.put(symbol, self.public.history(symbol, left, min(end, left + 200 * BAR_MS)), now)
            rows = self.cache.rows(symbol, start, end)
        for row in rows:
            self.on_candle(candle_from_row(symbol, row), scan=scan)

    def request_reconcile(self) -> None:
        """Schedule one audit on the existing writer; never start another worker."""
        self._dirty.set()

    def halt(self) -> None:
        with self._lock:
            self.halted = True
            self._user_halted = True
            for oid in list(self.pending):
                result = self.coordinator.cancel_residual(oid)
                if result:
                    self._apply_snapshot(result)
            self._save()

    def resume(self) -> None:
        with self._lock:
            self.reconcile()
            if self.store.get_state("execution_halt"):
                raise ExecutionBlocked("sticky execution halt requires reviewed reconciliation; cannot auto-resume")
            blockers = self.readiness().blockers()
            # Acceptance evidence is a production gate, not a demo prerequisite.
            if self.mode == "demo":
                blockers = [x for x in blockers if x != "venue_acceptance_evidence"]
            if blockers or not self._public_current:
                raise ExecutionBlocked("exchange not ready: " + ", ".join(blockers))
            self.halted = False
            self._user_halted = False
            self._save()

    def switch_strategy(self, name: str) -> None:
        if name not in STRATEGIES:
            raise ValueError("unknown strategy")
        with self._lock:
            self.strategy = name
            self._save()

    def refresh_funding(self) -> None:
        """Journal actual classic account bills; never debit account equity again.

        Official v2 businessType contract_settle_fee; amount is signed USDT.
        Pagination uses endId/idLessThan, with <=30-day request windows.
        """
        now = self.clock_ms() + (self.clock_offset_ms or 0)
        start = max(self._cost_start_ms, self._funding_last_ms - 600_000)
        self._funding_known = False
        if now - start > 90 * 86_400_000:
            raise ExecutionBlocked("funding outage exceeds venue 90-day history; official import required")
        for left in range(start, now + 1, 30 * 86_400_000):
            right = min(now, left + 30 * 86_400_000)
            params = {"productType": "USDT-FUTURES", "businessType": "contract_settle_fee",
                      "startTime": str(left), "endTime": str(right), "limit": "100"}
            cursors = set()
            for _ in range(1000):
                data = self.exchange._request("GET", "/api/v2/mix/account/bill", params)
                rows = data.get("bills") if isinstance(data, dict) else None
                if not isinstance(rows, list):
                    raise UnknownOutcome("funding bills response missing")
                for row in rows:
                    if row.get("businessType") != "contract_settle_fee" or row.get("coin") != "USDT":
                        raise UnknownOutcome("funding bill scope mismatch")
                    cash, ts = D(str(row["amount"])), int(row["cTime"])
                    if not cash.is_finite() or not left <= ts <= right:
                        raise UnknownOutcome("funding bill value/time mismatch")
                    identity = f"{self.mode}:{row['billId']}"
                    self.store.add_funding(identity, {"ts_ms": ts, "symbol": row.get("symbol"),
                        "cash": cash, "source": "Bitget classic account bill", "businessType": "contract_settle_fee"})
                if len(rows) < 100:
                    break
                cursor = str(data.get("endId", ""))
                if not cursor or cursor in cursors:
                    raise UnknownOutcome("funding bill pagination did not advance")
                cursors.add(cursor)
                params["idLessThan"] = cursor
            else:
                raise UnknownOutcome("funding bill pagination exceeded bound")
        self._funding_known = True
        self._funding_last_ms = now
        self.store.set_state("exchange_funding_cursor_ms", now)

    def costs(self) -> dict:
        with self.store._lock:
            fills = [json.loads(row[0]) for row in self.store.conn.execute("SELECT payload FROM fills")]
            funding = [json.loads(row[0]) for row in self.store.conn.execute("SELECT payload FROM funding")]
        fees_known = all(f.get("fee_known", True) for f in fills)
        fees = -sum((D(f["fee"]) for f in fills), D(0)) if fees_known else None
        return clean({"fees": fees, "funding": sum((D(f["cash"]) for f in funding), D(0)) if self._funding_known else None,
            "source": "Bitget actual fills feeDetail + classic account contract_settle_fee bills",
            "known": self._funding_known and fees_known, "fees_known": fees_known, "funding_known": self._funding_known,
            "non_usdt_fee_details": [detail for f in fills for detail in f.get("fee_details", [])
                if detail.get("feeCoin") != "USDT"],
            "scope": "owned fills; account funding since runtime journal start", "since_ms": self._cost_start_ms,
            "model": False})

    def _refresh_metadata(self) -> None:
        rows = {r.get("symbol"): r for r in self.public.contracts()}
        valid_metadata = True
        for symbol in list(self.instruments):
            try:
                self.instruments[symbol] = approved_instrument(rows.get(symbol, {}))
                self.tiers[symbol] = [LeverageTier(int(r["leverage"]), D(r["endUnit"]),
                    int(r["level"]), D(r["startUnit"])) for r in self.public.tiers(symbol)]
            except (MarketError, KeyError, ValueError):
                valid_metadata = False
                self.tiers[symbol] = []
                self.ready_symbols.discard(symbol)
                self._alert("合约状态或档位失效；仅管理退出", symbol)
        self._probe_account()
        self._metadata_ms = self.clock_ms()
        for key in ("contracts", "precision", "rwa_filter"):
            self._checked(key, "passed" if valid_metadata else "failed", "官方元数据及分类已重新验证" if valid_metadata else "部分合约元数据或分类失效")
        tiers_ok = all(self.tiers.get(symbol) for symbol in self.instruments)
        self._checked("tiers", "passed" if tiers_ok else "failed", "官方杠杆档位已重新检查")

    def _run(self) -> None:
        try:
            self.bootstrap_market()
            if self._stop.is_set():
                return
            last_poll = 0
            while not self._stop.wait(.5):
                self.heartbeat_ms = self.clock_ms()
                try:
                    self._ensure_clock()
                    self._defer_native_sync = True
                    for _ in range(1000):
                        try:
                            symbol, price, ts, mark, received_ms = self._ticks.get_nowait()
                        except queue.Empty:
                            break
                        self.on_tick(symbol, price, ts, mark_price=mark, received_ms=received_ms)
                    self._defer_native_sync = False
                    with self._lock:
                        dirty_symbols = sorted(self._native_dirty)
                        self._native_dirty.clear()
                        for symbol in dirty_symbols:
                            if symbol in self.positions:
                                self._sync_native_stops(self.positions[symbol])
                        self._advance_bootstrap()
                        if self.clock_ms() - self._funding_attempt_ms > 60_000:
                            self._funding_attempt_ms = self.clock_ms()
                            try:
                                self.refresh_funding()
                            except Exception as exc:  # noqa: BLE001 - fail closed at runtime safety boundary
                                self._alert("真实资金费账单暂不可用：" + type(exc).__name__)
                        if self._bootstrap_complete and self.clock_ms() - self._metadata_ms > HOUR // 2:
                            self._refresh_metadata()
                        if self.clock_ms() - (self.exchange.clock_checked_ms or 0) > 30_000:
                            self.clock_offset_ms = self.exchange.sync_clock()
                        if self._dirty.is_set() or self.clock_ms() - self._last_reconcile_ms >= 5000:
                            self._dirty.clear()
                            self.reconcile()
                        if self.halted and not self._user_halted and not self.store.get_state("execution_halt") and self._public_current and self._private_current:
                            self.resume()
                        # A disconnected stream or absent actual ticker disables
                        # exposure immediately; hard stops remain exchange native.
                        stale = [s for s in self.positions if
                            (s in self.tick_times or self.clock_ms()-getattr(self, "_streams_started_ms", 0) > 20_000)
                            and (not self._public_current or self.clock_ms() + (self.clock_offset_ms or 0)
                                - self.tick_times.get(s, 0) > 10_000)]
                        for symbol in stale:
                            self._exit(self.positions[symbol], "market_stream_stale", self.clock_ms())
                        if not self._private_current or not self._public_current:
                            for oid in list(self.pending):
                                result = self.coordinator.cancel_residual(oid)
                                if result:
                                    self._apply_snapshot(result)
                        for symbol, position in list(self.positions.items()):
                            if symbol not in MAJORS and self.clock_ms() + (self.clock_offset_ms or 0) >= position.fill_time_ms + COOLDOWN:
                                self._exit(position, "expiry_168h", self.clock_ms())
                        self.feed_status = (f"{self.mode} 官方WebSocket + REST对账" if self._bootstrap_complete
                            else "恢复仓位实时管理；历史由单独下载工人逐合约初始化")
                    if self.clock_ms() - last_poll > 10_000:
                        for symbol in sorted(self.ready_symbols):
                            self.poll_symbol(symbol)
                        last_poll = self.clock_ms()
                except Exception as exc:  # noqa: BLE001 - fail closed at runtime safety boundary
                    self._defer_native_sync = False
                    with self._lock:
                        self._rest_reconciled = False
                        self._alert("交易对账/保护失败：" + type(exc).__name__)
                        self._stop.wait(1)
        except Exception as exc:  # noqa: BLE001 - fail closed at runtime safety boundary
            self._runtime_error = type(exc).__name__
            self._alert("启动失败：" + type(exc).__name__ + ": " + str(exc))
            self.feed_status = "交易所模式启动失败；未绕过验收"
            self.halted = True
        finally:
            self._bootstrap_cancel.set()
            if self._bootstrap_pool is not None:
                self._bootstrap_pool.shutdown(wait=True, cancel_futures=True)
                self._bootstrap_pool = None
            if self.public_ws:
                self.public_ws.stop()
            if self.private_ws:
                self.private_ws.stop()

    def start(self, paused: bool = False) -> None:
        if self.thread and self.thread.is_alive():
            return
        if paused:
            self.halted = True
            self._user_halted = True
        self._stop.clear()
        self.heartbeat_ms = self.clock_ms()
        self.thread = threading.Thread(target=self._run, daemon=True, name="bitget-exchange-runtime")
        self.thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self.public_ws:
            self.public_ws.stop()
        if self.private_ws:
            self.private_ws.stop()
        if self.thread:
            self.thread.join(timeout=5)
        with self._lock:
            self.halt()
            self._save()

    def _checked(self, key: str, state: str, reason: str) -> None:
        self._checks[key] = {"state": state, "reason": reason, "checked_at_ms": self.clock_ms()}

    def _audit_venue(self) -> dict:
        """Independent signed reads only: no cancellation, protection or fills writes.

        This audit is also the atomic safe-stop precondition. It deliberately
        avoids coordinator.reconcile(), whose expiry/protection recovery mutates
        orders, so asking whether stopping is safe cannot cancel a working order.
        """
        domain = ("account_balance", "positions", "working_orders", "fills", "native_plans",
                  "local_diff", "unknown_outcomes", "protection_coverage")
        for key in domain:
            self._checks[key] = {"state": "pending", "reason": "本次独立REST核对尚未完成", "checked_at_ms": None}
        stage = "authentication"
        blockers = []
        try:
            self._ensure_clock()
            accounts = self.exchange.accounts()
            usdt = [row for row in accounts if row.get("marginCoin") == "USDT"]
            if len(usdt) != 1:
                raise ExecutionBlocked("account identity ambiguous")
            self._checked("authentication", "passed", "签名私有账户请求已成功")
            self._checked("classic_account", "passed", "经典v2 USDT账户端点返回唯一保证金账户")
            stage = "account_balance"
            if not all(k in usdt[0] and D(str(usdt[0][k])).is_finite() for k in ("accountEquity", "available")):
                raise ExecutionBlocked("account balances invalid")
            self._checked(stage, "passed", "真实账户权益及可用保证金已读取")
            stage = "positions"
            rows = self.exchange.positions()
            if not isinstance(rows, list):
                raise ExecutionBlocked("position response missing")
            venue = {}
            for row in rows:
                qty = D(str(row["total"]))
                if not qty.is_finite() or qty < 0:
                    raise ExecutionBlocked("invalid position quantity")
                if not qty:
                    continue
                symbol = str(row["symbol"]).upper()
                side = 1 if row.get("holdSide") == "long" else -1 if row.get("holdSide") == "short" else 0
                if row.get("posMode") != "one_way_mode":
                    self._checked("one_way_mode", "failed", "实际持仓账户已不是单向模式")
                if row.get("marginMode") != "crossed":
                    self._checked("crossed_margin", "failed", "实际持仓账户已不是共享保证金")
                if not side or symbol in venue or row.get("posMode") != "one_way_mode" or row.get("marginMode") != "crossed":
                    raise ExecutionBlocked("position identity or mode mismatch")
                venue[symbol] = side * qty
            self._checked(stage, "passed", f"真实持仓快照已读取：{len(venue)}个非零仓位")
            if venue or self.positions:
                blockers.append("positions")
            local = {symbol: p.side * p.quantity for symbol, p in self.positions.items()}
            diff = local != venue
            intents = self.store.intents()
            known = {row["client_oid"]: row for row in intents}
            stage = "working_orders"
            orders = self.exchange.open_orders()
            if not isinstance(orders, list):
                raise ExecutionBlocked("working orders missing")
            working_ids = set()
            for order in orders:
                oid = str(order.get("clientOid", ""))
                raw = known.get(oid)
                if (not raw or oid in working_ids or not order.get("orderId")
                    or str(order.get("symbol", "")).upper() != raw["symbol"]):
                    raise ExecutionBlocked("unowned or conflicting working order")
                if raw.get("order_id") and str(order.get("orderId", raw["order_id"])) != str(raw["order_id"]):
                    raise ExecutionBlocked("working order identity mismatch")
                working_ids.add(oid)
            self._checked(stage, "passed", f"真实普通挂单已读取并核对归属：{len(orders)}笔")
            if orders or self.pending:
                blockers.append("working_orders")
            active_states = {"PENDING_SEND", "CREATED", "UNKNOWN", "NEW", "PARTIALLY_FILLED"}
            owned = {oid for ids in self.position_intents.values() for oid in ids}
            candidates = [row for row in intents if row["client_oid"] in owned or row["client_oid"] in self.pending
                          or row["status"] in active_states or row.get("position_status") == "OPEN"
                          or row.get("stop_pending") or row.get("stop_amend_pending")]
            stage = "fills"
            with self.store._lock:
                local_fills = {(json.loads(row[0]).get("symbol"), json.loads(row[0])["fill_id"]): json.loads(row[0])
                               for row in self.store.conn.execute("SELECT payload FROM fills")}
                exits = [(row[0][5:], json.loads(row[1])) for row in self.store.conn.execute(
                    "SELECT key,value FROM state WHERE key LIKE 'exit:%'")]
            unknown = bool(self.store.get_state("execution_halt"))
            count = 0
            for raw in candidates:
                snapshot = self.exchange.query_order(raw["client_oid"], raw["symbol"])
                if snapshot is None or snapshot.status == "UNKNOWN":
                    unknown = True
                    raise UnknownOutcome("order outcome not confirmed")
                if snapshot.client_oid != raw["client_oid"] or (raw.get("order_id") and str(raw["order_id"]) != snapshot.order_id):
                    raise UnknownOutcome("order identity mismatch")
                if not D(0) <= snapshot.filled_quantity <= D(raw["quantity"]):
                    raise UnknownOutcome("invalid order cumulative")
                if sum((f.quantity for f in snapshot.fills), D(0)) != snapshot.filled_quantity:
                    raise UnknownOutcome("fills cumulative differs from order")
                ids = set()
                for fill in snapshot.fills:
                    if (fill.fill_id in ids or fill.client_oid != raw["client_oid"] or fill.order_id != snapshot.order_id
                        or fill.symbol != raw["symbol"] or fill.side != raw["side"]):
                        raise UnknownOutcome("fill identity mismatch")
                    ids.add(fill.fill_id)
                    old = local_fills.get((fill.symbol, fill.fill_id))
                    if (not old or old.get("client_oid") != fill.client_oid or old.get("order_id") != fill.order_id
                        or old.get("side") != fill.side or D(old["quantity"]) != fill.quantity or D(old["price"]) != fill.price):
                        diff = True
                count += len(ids)
                if D(raw.get("filled_quantity", "0")) != snapshot.filled_quantity or raw["status"] != snapshot.status:
                    diff = True
                if raw["status"] in {"PENDING_SEND", "CREATED", "UNKNOWN"} or raw.get("stop_pending") or raw.get("stop_amend_pending"):
                    unknown = True
            for oid, raw in exits:
                if raw.get("status") != "FILLED":
                    unknown = True
                    if raw.get("symbol"):
                        result = self.exchange.query_order(oid, raw["symbol"])
                        if result is None or result.client_oid != oid or result.status != "FILLED":
                            blockers.append("exit_unresolved")
                    else:
                        blockers.append("exit_identity_missing")
            self._checked(stage, "passed", f"真实订单逐笔成交与累计数量已核验：{count}笔成交")
            stage = "native_plans"
            plans = self.exchange.pending_stops()
            if not isinstance(plans, list):
                raise ExecutionBlocked("native plans missing")
            known_stops = {str(row["stop_id"]): row for row in intents if row.get("stop_id")}
            plan_ids = set()
            for plan in plans:
                plan_id = str(plan.get("orderId", ""))
                if not plan_id or plan_id in plan_ids:
                    raise ExecutionBlocked("native plan identity missing or duplicated")
                plan_ids.add(plan_id)
                oid = str(plan.get("clientOid", ""))
                raw = known_stops.get(str(plan.get("orderId", ""))) or known.get(oid) or known.get(oid.removesuffix("_sl"))
                if raw is None or str(plan.get("symbol", "")).upper() != raw["symbol"]:
                    raise ExecutionBlocked("native plan ownership mismatch")
            self._checked(stage, "passed", f"真实原生条件单已读取并核对归属：{len(plans)}笔")
            if plans:
                blockers.append("native_plans")
            stage = "protection_coverage"
            for symbol, position in self.positions.items():
                covered, stop_ids = D(0), set()
                for oid in self.position_intents.get(symbol, []):
                    raw = known.get(oid, {})
                    stop_id = raw.get("stop_id")
                    if not stop_id or stop_id in stop_ids:
                        raise ExecutionBlocked("protection identity missing or duplicated")
                    confirmation = self.exchange.query_stop(stop_id, symbol)
                    expected = D(raw.get("managed_stop_price", raw.get("stop_price", "0")))
                    local_stop = self.instruments[symbol].round_price(position.stop_price)
                    expected = max(expected, local_stop) if position.side == 1 else min(expected, local_stop)
                    required = D(raw.get("filled_quantity", "0"))
                    if (not confirmation or not confirmation.native or not confirmation.active
                        or confirmation.symbol != symbol or confirmation.side != ("buy" if position.side == 1 else "sell")
                        or confirmation.quantity < required or position.side * (confirmation.trigger_price - expected) < 0):
                        raise ExecutionBlocked("native protection coverage not confirmed")
                    stop_ids.add(stop_id)
                    covered += min(required, confirmation.quantity)
                if covered < position.quantity:
                    raise ExecutionBlocked("native protection undercovers actual position")
            self._checked(stage, "passed", "每层真实原生止损方向/数量/价格已回读" if self.positions else "真实空仓；无待保护数量")
            self._checked("unknown_outcomes", "failed" if unknown else "passed",
                          "存在未知发送/撤单/退出/保护状态或执行停机待审查" if unknown else "无待查UNKNOWN订单或保护状态")
            self._checked("local_diff", "failed" if diff else "passed",
                          "真实仓位/订单/逐笔成交与本地记录有差异" if diff else "真实仓位、订单累计与本地逐笔成交一致")
            if unknown:
                blockers.append("unknown_outcomes")
            if diff:
                blockers.append("local_diff")
            if not unknown and not diff:
                self._diagnostic_sync_ms = self.clock_ms()
            return {"safe": not blockers, "blockers": list(dict.fromkeys(blockers))}
        except Exception as exc:  # noqa: BLE001 - a partial audit cannot authorize a stop
            self._checked(stage, "failed", "独立REST核验失败：" + type(exc).__name__)
            if isinstance(exc, UnknownOutcome):
                self._checked("unknown_outcomes", "failed", "订单/成交身份或累计结果尚未确认")
            self._checked("local_diff", "pending", "本次完整独立对账未完成")
            self._rest_reconciled = False
            return {"safe": False, "blockers": list(dict.fromkeys([*blockers, stage, "unreconciled"]))}

    def diagnostics(self) -> dict:
        """Return actual probe evidence, keeping never-probed checks pending."""
        with self._lock:
            now = self.clock_ms()
            checks = {key: dict(value) for key, value in self._checks.items()}
            def current(key, state, reason, checked=None):
                checks[key] = {"state": state, "reason": reason, "checked_at_ms": checked}
            environment = bool(getattr(self.exchange, "sandbox", False)) == (self.mode == "demo") and not self.exchange.is_paper
            current("environment", "passed" if environment else "failed", "REST/WS交易环境与运行模式一致" if environment else "交易环境不一致", now)
            credentials = all((self.credentials.key, self.credentials.secret, self.credentials.passphrase))
            current("credentials", "passed" if credentials else "pending", "三项API凭证已提供；不代表认证成功" if credentials else "等待API凭证", now)
            checked = self.exchange.clock_checked_ms
            clock_ok = checked is not None and 0 <= now - checked < 60_000 and self.clock_offset_ms is not None and abs(self.clock_offset_ms) <= 1000
            current("clock", "passed" if clock_ok else "pending" if checked is None else "failed", "官方时钟偏差与同步时效有效" if clock_ok else "官方时钟尚未同步或已过期/偏差超限", checked)
            for key in ("contracts", "precision", "tiers", "rwa_filter"):
                if checks[key]["state"] == "passed" and now - (checks[key]["checked_at_ms"] or 0) >= HOUR:
                    current(key, "pending", "官方元数据已过期，等待重新验证", checks[key]["checked_at_ms"])
            mature = [s for s, state in self.indicators.items() if state.completed_hours >= 2327 and not state.gap_detected]
            history_ok = self._bootstrap_complete and bool(self.ready_symbols) and self.ready_symbols.issubset(mature)
            current("history", "passed" if history_ok else "pending", f"连续完整小时≥2327：{len(mature)}/{len(self.instruments)}；历史未完成或不足的合约禁止新增风险", now if self.indicators else None)
            live_times = [self.tick_times.get(s, 0) for s in self.ready_symbols]
            fresh = bool(live_times) and all(0 <= now + (self.clock_offset_ms or 0) - ts <= 3000 for ts in live_times)
            current("market_freshness", "passed" if fresh else "pending" if not any(live_times) else "failed", "全部启用标的ticker新鲜" if fresh else "等待全部启用标的新鲜ticker", min(live_times) if live_times else None)
            for key in ("account_balance", "positions", "working_orders", "fills", "native_plans", "local_diff", "unknown_outcomes", "protection_coverage"):
                if checks[key]["state"] == "passed" and now - (checks[key]["checked_at_ms"] or 0) > 15_000:
                    current(key, "pending", "私有REST证据超过15秒，等待实际重新对账", checks[key]["checked_at_ms"])
            unresolved = any(row["status"] in {"UNKNOWN", "PENDING_SEND", "CREATED"} or row.get("stop_pending")
                             or row.get("stop_amend_pending") for row in self.store.intents())
            if unresolved or self.store.get_state("execution_halt"):
                current("unknown_outcomes", "failed", "持久记录存在未知结果或执行异常待审查", now)
            alive = bool(self.thread and self.thread.is_alive())
            current("engine", "failed" if self._runtime_error else "passed" if alive or self._stop.is_set() else "pending", "运行线程错误：" + self._runtime_error if self._runtime_error else "运行中（允许暂停新风险）" if alive else "已停止" if self._stop.is_set() else "等待启动", now)
            return {"mode": self.mode, "checks": checks, "last_sync_ms": self._diagnostic_sync_ms}

    def stop_safety(self) -> dict:
        with self._lock:
            result = self._audit_venue()
            if result["safe"]:
                result = self._audit_venue()  # Two independent flat snapshots before stopping the writer.
            if self._runtime_error:
                result = {"safe": False, "blockers": list(dict.fromkeys([*result["blockers"], "engine_error"]))}
            return result

    def safe_stop(self) -> dict:
        with self._lock:
            safety = self.stop_safety()
            if not safety["safe"]:
                raise ExecutionBlocked("安全停止被阻断：" + ", ".join(safety["blockers"]))
            self.halted = True
            self._user_halted = True
            self._stop.set()
            self._save()
        if self.public_ws:
            self.public_ws.stop()
        if self.private_ws:
            self.private_ws.stop()
        if self.thread and self.thread is not threading.current_thread():
            self.thread.join(timeout=25)
            if self.thread.is_alive():
                raise ExecutionBlocked("运行线程仍在结束；保留引擎并继续等待")
        return {"safe": True, "blockers": []}

    def snapshot(self) -> dict:
        with self._lock:
            positions = []
            for s, p in self.positions.items():
                mark = self.marks.get(s, p.avg_price)
                protections = [self.store.get_intent(oid) or {} for oid in self.position_intents.get(s, [])]
                confirmed = [D(raw["confirmed_stop_price"]) for raw in protections if raw.get("confirmed_stop_price")]
                covered = sum((D(raw.get("protected_quantity", "0")) for raw in protections
                    if raw.get("protection_status") == "PROTECTED"), D(0))
                positions.append({"symbol": s, "side": "多" if p.side == 1 else "空",
                    "strategy": self.position_strategies.get(s), "quantity": str(p.quantity),
                    "entry_price": str(p.avg_price), "mark_price": str(mark), "stop_price": str(p.stop_price),
                    "target_stop_price": str(self.instruments[s].round_price(p.stop_price)) if s in self.instruments else str(p.stop_price),
                    "confirmed_stop_price": (min(confirmed) if p.side == 1 else max(confirmed)) if confirmed else None,
                    "protection_confirmed": covered >= p.quantity and len(confirmed) == len(protections) and bool(protections),
                    "protection_pending": any(raw.get("stop_amend_pending") or raw.get("stop_pending") for raw in protections),
                    "pnl": str(p.side * p.quantity * (mark - p.avg_price)), "reason": p.stop_reason,
                    "layers": clean([asdict(x) for x in p.layers])})
            readiness = self.readiness()
            orders = []
            intents = self.store.intents()
            unresolved_ages = []
            for raw in intents:
                since = (raw.get("unknown_since_ms") or raw.get("created_ms")) if raw["status"] in {"UNKNOWN", "PENDING_SEND", "CREATED"} else None
                if raw.get("stop_pending") or raw.get("stop_amend_pending"):
                    since = raw.get("unknown_protection_since_ms") or since or raw.get("created_ms")
                if since is not None:
                    unresolved_ages.append(max(0, self.clock_ms()-since))
                if raw["client_oid"] not in self.pending and raw["status"] not in {"UNKNOWN", "PENDING_SEND", "CREATED"}:
                    continue
                meta = self.pending.get(raw["client_oid"], {})
                orders.append({"client_oid": raw["client_oid"], "symbol": raw["symbol"],
                    "quantity": raw["quantity"], "price": raw.get("reference_price"),
                    "strategy": meta.get("strategy"), "status": raw["status"],
                    "created_ms": raw.get("created_ms"), "updated_ms": raw.get("updated_ms"),
                    "unknown_since_ms": raw.get("unknown_since_ms") or (raw.get("created_ms") if raw["status"] == "UNKNOWN" else None)})
            tick_ages = [max(0, self.clock_ms() + (self.clock_offset_ms or 0)-self.tick_times[s])
                for s in self.ready_symbols if self.tick_times.get(s)]
            return clean({"mode": self.mode, "strategy": self.strategy,
                "unknown_age_ms": max(unresolved_ages) if unresolved_ages else None,
                "live_ready": not readiness.blockers(), "readiness": asdict(readiness),
                "halted": self.halted or bool(self.store.get_state("execution_halt")),
                "account": {"wallet": self.wallet_balance(),
                    "equity": self.equity(), "used_margin": self.used_margin(),
                    "free_margin": self.account.get("available", "0")}, "positions": positions,
                "orders": orders, "alerts": self.alerts[-20:],
                "events": self.store.events(100), "bootstrap": list(self.bootstrap.values()),
                "monitoring_count": self.monitoring_count, "ready_symbols": len(self.ready_symbols),
                "feed": {"status": self.feed_status, "last_bar_ms": self.last_bar_ms,
                    "heartbeat_ms": self.heartbeat_ms, "tick_queue_depth": self._ticks.qsize(),
                    "tick_age_ms": max(tick_ages) if tick_ages else None,
                    "tick_min_age_ms": min(tick_ages) if tick_ages else None,
                    "tick_queue_capacity": self._ticks.maxsize, "tick_path_complete": self.tick_path_complete,
                    "bootstrap_complete": self._bootstrap_complete,
                    "history_worker_count": int(self._bootstrap_pool is not None),
                    "history_queued_symbols": len(self._bootstrap_symbols),
                    "tick_metrics": dict(self.tick_metrics),
                    "clock_offset_ms": self.clock_offset_ms, "public_ws": self._public_current,
                    "private_ws": self._private_current, "rest_reconciled": self._rest_reconciled},
                "costs": self.costs(), "equity_curve": [], "maturity": {"adapter": "自研Bitget classic v2，原生止损逐笔readback",
                    "execution": "真实demo撮合" if self.mode == "demo" else "真实资金；显式live启用"}})
