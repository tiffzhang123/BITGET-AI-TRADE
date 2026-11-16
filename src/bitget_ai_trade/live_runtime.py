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
from collections.abc import Callable
from dataclasses import asdict, replace
from decimal import Decimal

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
        self._metadata_ms = self._last_reconcile_ms = 0
        self._user_halted = False
        self._ticks = queue.Queue(maxsize=10_000)
        self._defer_native_sync = False
        self._native_dirty: set[str] = set()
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
            if private:
                self._private_current = current
            else:
                self._public_current = current
            if not current:
                self._rest_reconciled = False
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
                        D(str(row.get("markPrice", row["lastPr"])))))
                except queue.Full:
                    self._public_current = False
                    self._rest_reconciled = False
                    raise ExecutionBlocked("ticker queue overflow; exposure blocked")

    def _socket_start(self) -> None:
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

    def equity(self) -> Decimal:
        return D(str(self.account.get("accountEquity", "0")))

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
        accounts = self.exchange.accounts()
        usdt = [a for a in accounts if a.get("marginCoin") == "USDT"]
        if len(usdt) != 1:
            raise ExecutionBlocked("classic USDT account is not uniquely identified")
        for symbol in self.instruments if full else []:
            self._ensure_clock()
            account = self.exchange.account(symbol)
            if account.get("posMode") != "one_way_mode" or account.get("marginMode") != "crossed":
                raise ExecutionBlocked("set Bitget classic account to one-way crossed before starting")
        self.account = usdt[0]
        if not all(k in self.account for k in ("accountEquity", "available")):
            raise ExecutionBlocked("exchange account balance fields missing")
        if not all(D(str(self.account[k])).is_finite() for k in ("accountEquity", "available")):
            raise ExecutionBlocked("nonfinite exchange balances")
        self._account_verified = True
        # This is endpoint capability verification, not a claim that any demo
        # order has been accepted. Every actual fill still requires strict SL readback.
        plans = self.exchange._request("GET", "/api/v2/mix/order/orders-plan-pending",
            {"productType": "USDT-FUTURES", "planType": "profit_loss"})
        if not isinstance(plans, dict) or not isinstance(plans.get("entrustedList"), list):
            raise ExecutionBlocked("native stop endpoint unavailable")
        self._stop_probe_ok = True

    def bootstrap_market(self) -> None:
        self.clock_offset_ms = self.exchange.sync_clock()
        eligible = {}
        for row in self.public.contracts():
            try:
                instrument = approved_instrument(row)
                eligible[instrument.symbol] = instrument
            except MarketError:
                continue
        symbols = sorted(eligible) if self.requested_symbols == ["all"] else self.requested_symbols
        self.monitoring_count = len(symbols)
        for symbol in symbols:
            if symbol not in eligible:
                self._alert("标的未通过官方永续/加密/RWA排除检查", symbol)
                continue
            self.instruments[symbol] = eligible[symbol]
            rows = self.public.tiers(symbol)
            self.tiers[symbol] = [LeverageTier(int(r["leverage"]), D(r["endUnit"]),
                int(r["level"]), D(r["startUnit"])) for r in rows]
        if not self.instruments:
            raise ExecutionBlocked("no approved perpetual instruments")
        self._metadata_ms = self.clock_ms()
        self._probe_account()
        self.feed_status = "官方100天历史初始化中"
        for symbol in self.instruments:
            if self._stop.is_set():
                return
            result = Bootstrapper(self.public, self.cache, self._progress).run(symbol)
            if result.ready:
                self.warmup(symbol, result.rows)
            else:
                self._alert(result.reason, symbol)
        self._probe_account()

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
            sizing = size_entry(signal, self.equity(), self.used_margin(), self.tiers[signal.symbol],
                                STRATEGIES[self.strategy], instrument.max_leverage)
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
            self.applied[snapshot.client_oid] = {"quantity": str(total), "notional": str(nominal)}
            self.store.event("EXCHANGE_STRATEGY_FILL", {"client_oid": snapshot.client_oid,
                "symbol": symbol, "quantity": qty, "price": price, "layer": index})
        if snapshot.status in {"FILLED", "CANCELED", "REJECTED"}:
            self.pending.pop(snapshot.client_oid, None)

    def reconcile(self) -> None:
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
        if self.halted or self.store.get_state("execution_halt") or any(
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

    def on_tick(self, symbol: str, price: Decimal, timestamp: int, *, mark_price: Decimal | None = None) -> None:
        with self._lock:
            if not price.is_finite() or price <= 0:
                raise ValueError("invalid live ticker price")
            if timestamp <= self.tick_times.get(symbol, 0):
                return  # duplicated/out-of-order pushes cannot rewind trailing state
            age = self.clock_ms() + (self.clock_offset_ms or 0) - timestamp
            if not 0 <= age <= 3000:
                self._rest_reconciled = False
                return
            self.tick_times[symbol], self.marks[symbol] = timestamp, price
            p = self.positions.get(symbol)
            if p is None:
                return
            if _at_stop(p, price) or (mark_price is not None and _at_stop(p, mark_price)):
                self._exit(p, p.stop_reason, timestamp)
                return
            if p.symbol not in MAJORS and p.best < D(".03") and not p.rebound_active and p.direction_return(price) <= D("-.03"):
                p.rebound_active, p.reb_best = True, D("-.03")
            _update(p, price)
            if p.next_add_price is not None and p.side * (price - p.next_add_price) >= 0:
                self._add(p, price, timestamp)
            if symbol in self.positions:
                if self._defer_native_sync:
                    self._native_dirty.add(symbol)
                else:
                    self._sync_native_stops(p)
            self._save()

    def _sync_native_stops(self, p: Position) -> None:
        if not self.position_intents.get(p.symbol):
            return
        target = self.instruments[p.symbol].round_price(p.stop_price)
        try:
            for oid in self.position_intents.get(p.symbol, []):
                raw = self.store.get_intent(oid) or {}
                recorded_target = D(raw.get("managed_stop_price", raw.get("stop_price", "0")))
                if p.side * (target - recorded_target) <= 0:
                    continue
                stop_id = raw.get("stop_id")
                if not stop_id:
                    raise UnknownOutcome("owned fill has no confirmed native stop")
                confirmation = self.exchange.query_stop(stop_id, p.symbol)
                if not confirmation or not confirmation.active:
                    raise UnknownOutcome("owned native stop absent")
                if p.side * (target - confirmation.trigger_price) <= 0:
                    continue  # Tick rounding must never loosen native protection.
                quantity = D(raw.get("filled_quantity", str(confirmation.quantity)))
                self.store.update_intent(oid, raw["status"], stop_amend_pending=True)
                confirmation = self.exchange.amend_stop(stop_id, p.symbol, target, quantity)
                if (not confirmation or not confirmation.active or confirmation.symbol != p.symbol
                    or confirmation.side != ("buy" if p.side == 1 else "sell")
                    or confirmation.trigger_price != target or confirmation.quantity < quantity):
                    raise UnknownOutcome("native trailing amendment readback mismatch")
                self.store.update_intent(oid, raw["status"], managed_stop_price=str(target),
                    managed_stop_quantity=str(quantity), stop_amend_pending=False)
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
        for symbol in list(self.instruments):
            try:
                self.instruments[symbol] = approved_instrument(rows.get(symbol, {}))
                self.tiers[symbol] = [LeverageTier(int(r["leverage"]), D(r["endUnit"]),
                    int(r["level"]), D(r["startUnit"])) for r in self.public.tiers(symbol)]
            except (MarketError, KeyError, ValueError):
                self.tiers[symbol] = []
                self.ready_symbols.discard(symbol)
                self._alert("合约状态或档位失效；仅管理退出", symbol)
        self._probe_account()
        self._metadata_ms = self.clock_ms()

    def _run(self) -> None:
        try:
            self.bootstrap_market()
            if self._stop.is_set():
                return
            self._socket_start()
            last_poll = 0
            while not self._stop.wait(.5):
                try:
                    self._ensure_clock()
                    self._defer_native_sync = True
                    for _ in range(1000):
                        try:
                            symbol, price, ts, mark = self._ticks.get_nowait()
                        except queue.Empty:
                            break
                        self.on_tick(symbol, price, ts, mark_price=mark)
                    self._defer_native_sync = False
                    with self._lock:
                        for symbol in sorted(self._native_dirty):
                            if symbol in self.positions:
                                self._sync_native_stops(self.positions[symbol])
                        self._native_dirty.clear()
                        if self.clock_ms() - self._funding_attempt_ms > 60_000:
                            self._funding_attempt_ms = self.clock_ms()
                            try:
                                self.refresh_funding()
                            except Exception as exc:  # noqa: BLE001 - fail closed at runtime safety boundary
                                self._alert("真实资金费账单暂不可用：" + type(exc).__name__)
                        if self.clock_ms() - self._metadata_ms > HOUR // 2:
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
                        stale = [s for s in self.positions if not self._public_current or
                            self.clock_ms() + (self.clock_offset_ms or 0) - self.tick_times.get(s, 0) > 10_000]
                        for symbol in stale:
                            self._exit(self.positions[symbol], "market_stream_stale", self.clock_ms())
                        if not self._private_current or not self._public_current:
                            for oid in list(self.pending):
                                result = self.coordinator.cancel_residual(oid)
                                if result:
                                    self._apply_snapshot(result)
                        self.feed_status = f"{self.mode} 官方WebSocket + REST对账"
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
            self._alert("启动失败：" + type(exc).__name__ + ": " + str(exc))
            self.feed_status = "交易所模式启动失败；未绕过验收"
            self.halted = True
        finally:
            if self.public_ws:
                self.public_ws.stop()
            if self.private_ws:
                self.private_ws.stop()

    def start(self) -> None:
        if self.thread and self.thread.is_alive():
            return
        self._stop.clear()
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

    def snapshot(self) -> dict:
        with self._lock:
            positions = []
            for s, p in self.positions.items():
                mark = self.marks.get(s, p.avg_price)
                positions.append({"symbol": s, "side": "多" if p.side == 1 else "空",
                    "strategy": self.position_strategies.get(s), "quantity": str(p.quantity),
                    "entry_price": str(p.avg_price), "mark_price": str(mark), "stop_price": str(p.stop_price),
                    "pnl": str(p.side * p.quantity * (mark - p.avg_price)), "reason": p.stop_reason,
                    "layers": clean([asdict(x) for x in p.layers])})
            readiness = self.readiness()
            return clean({"mode": self.mode, "strategy": self.strategy,
                "live_ready": not readiness.blockers(), "readiness": asdict(readiness),
                "halted": self.halted or bool(self.store.get_state("execution_halt")),
                "account": {"wallet": self.account.get("usdtEquity", self.account.get("accountEquity", "0")),
                    "equity": self.equity(), "used_margin": self.used_margin(),
                    "free_margin": self.account.get("available", "0")}, "positions": positions,
                "orders": [{"client_oid": oid, "symbol": meta["signal"]["symbol"],
                    "quantity": meta["sizing"]["quantity"], "price": meta["signal"]["price"],
                    "strategy": meta["strategy"], "status": (self.store.get_intent(oid) or {}).get("status", "PREPARED")}
                    for oid, meta in self.pending.items()], "alerts": self.alerts[-20:],
                "events": self.store.events(100), "bootstrap": list(self.bootstrap.values()),
                "monitoring_count": self.monitoring_count, "ready_symbols": len(self.ready_symbols),
                "feed": {"status": self.feed_status, "last_bar_ms": self.last_bar_ms,
                    "clock_offset_ms": self.clock_offset_ms, "public_ws": self._public_current,
                    "private_ws": self._private_current, "rest_reconciled": self._rest_reconciled},
                "costs": self.costs(), "equity_curve": [], "maturity": {"adapter": "自研Bitget classic v2，原生止损逐笔readback",
                    "execution": "真实demo撮合" if self.mode == "demo" else "真实资金；显式live启用"}})
