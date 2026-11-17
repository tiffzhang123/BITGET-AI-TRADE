"""Single-account paper runtime, persistent strategy state and official-data bootstrap.

Paper prices use the source's adverse OHLC model. This is not a venue fill claim.
"""
from __future__ import annotations

import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import asdict, replace
from decimal import Decimal
from itertools import groupby

from .execution import ExecutionBlocked
from .market import (
    BAR_MS,
    BitgetPublic,
    Bootstrapper,
    CandleCache,
    Instrument,
    MarketError,
    approved_instrument,
)
from .store import SQLiteStore, clean
from .strategy import (
    COOLDOWN,
    FEE_RATE,
    Candle,
    IndicatorState,
    LeverageTier,
    Position,
    Signal,
    Sizing,
    evaluate_bar,
    size_entry,
    slippage_cash,
)

D = Decimal
_INITIAL_WALLET = D("10000")
STRATEGIES = {"V004精选": D("0"), "V005": D(".05")}


def candle_from_row(symbol: str, row: list) -> Candle:
    # Cache uses six columns; official API uses base volume then quote volume.
    return Candle(symbol, int(row[0]), *(D(str(v)) for v in row[1:5]), D(str(row[6 if len(row) >= 7 else 5])))


def parse_signal(data: dict) -> Signal:
    return Signal(**{**data, "price": D(data["price"]),
        "mean_quote_volume": D(data["mean_quote_volume"]) if data["mean_quote_volume"] is not None else None,
        "parkinson_rank": D(data["parkinson_rank"]) if data.get("parkinson_rank") is not None else None})


def parse_sizing(data: dict) -> Sizing:
    return Sizing(**{k: D(v) if k not in ("leverage", "capped") else v for k, v in data.items()})


class Runtime:
    mode = "paper"

    @property
    def halted(self) -> bool:
        return bool(getattr(self, "_halted", False) or getattr(self, "_control_inhibit", False))

    @halted.setter
    def halted(self, value: bool) -> None:
        self._halted = bool(value)

    def __init__(self, store: SQLiteStore, *, strategy: str = "V005", initial_wallet: Decimal = _INITIAL_WALLET,
                 symbols: list[str] | None = None, public: BitgetPublic | None = None,
                 clock_ms=None, replay: bool = False, fixed_margin: Decimal | None = None) -> None:
        if strategy not in STRATEGIES:
            raise ValueError("策略必须为 V004精选 或 V005")
        self.store = store
        self.public = public or BitgetPublic()
        self.cache = CandleCache(store)
        store.conn.execute("""CREATE TABLE IF NOT EXISTS paper_layers(trade_id TEXT NOT NULL,symbol TEXT NOT NULL,
            layer_no INTEGER NOT NULL,side INTEGER NOT NULL,quantity TEXT NOT NULL,opened_at_ms INTEGER NOT NULL,
            closed_at_ms INTEGER,PRIMARY KEY(trade_id,layer_no))""")
        store.conn.execute("CREATE INDEX IF NOT EXISTS ix_paper_exposure ON paper_layers(symbol,opened_at_ms,closed_at_ms)")
        self.clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self.replay = replay
        self.fixed_margin = fixed_margin
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._runtime_error: str | None = None
        self._last_sync_ms: int | None = None
        self.heartbeat_ms = self.clock_ms()
        self.thread: threading.Thread | None = None
        self.requested_symbols = symbols
        self.strategy, self.wallet = strategy, D(initial_wallet)
        self.halted = False
        self.positions: dict[str, Position] = {}
        self.position_strategies: dict[str, str] = {}
        self.pending: dict[str, dict] = {}
        self.cooldown: dict[str, int] = {}
        self.indicators: dict[str, IndicatorState] = {}
        self.instruments: dict[str, Instrument] = {}
        self.tiers: dict[str, list[LeverageTier]] = {}
        self.marks: dict[str, Decimal] = {}
        self.bootstrap: dict[str, dict] = {}
        self.alerts: list[dict] = []
        self.equity_curve: list[dict] = []
        self.last_bar_ms: int | None = None
        self.feed_status = "未连接"
        self.clock_offset_ms: int | None = None
        self.monitoring_count = 0
        self.ready_symbols: set[str] = set()
        self.funding_rates: dict[str, list[dict]] = {}
        self.costs = {"fees": D(0), "funding": D(0), "slippage": D(0)}
        self.funding_known: set[str] = set()
        self.last_funding_refresh = 0
        self._recovery_bars: list[Candle] = []
        self._restore()

    def _restore(self) -> None:
        state = self.store.get_state("runtime")
        if not state:
            self._save("INITIALIZED")
            return
        if state.get("mode") != "paper":
            raise RuntimeError("数据库模式不符，禁止把真实账户恢复为paper")
        self.strategy, self.wallet = state["strategy"], D(state["wallet"])
        self.halted = state["halted"]
        self.positions = {s: Position.load_state(p) for s, p in state.get("positions", {}).items()}
        self.position_strategies = state.get("position_strategies", {})
        self.pending = state.get("pending", {})
        self.cooldown = state.get("cooldown", {})
        self.marks = {s: D(v) for s, v in state.get("marks", {}).items()}
        self.equity_curve = state.get("equity_curve", [])
        self.last_bar_ms = state.get("last_bar_ms")
        self.costs = {k: D(v) for k,v in state.get("costs", {"fees":"0","funding":"0","slippage":"0"}).items()}
        self.store.event("PAPER_RECOVERED", {"positions": len(self.positions), "pending": len(self.pending)})

    def _state(self) -> dict:
        return clean({"mode": self.mode, "strategy": self.strategy, "wallet": self.wallet,
          "halted": self.halted, "positions": {s: p.dump_state() for s, p in self.positions.items()},
          "position_strategies": self.position_strategies, "pending": self.pending,
          "cooldown": self.cooldown, "marks": self.marks, "equity_curve": self.equity_curve[-1000:],
          "last_bar_ms": self.last_bar_ms, "costs": self.costs})

    def _save(self, kind: str = "CHECKPOINT", payload: dict | None = None) -> None:
        self.store.checkpoint(self._state(), kind, payload)

    def _alert(self, message: str, symbol: str | None = None) -> None:
        with self._lock:
            item = {"time": self.clock_ms(), "message": message, "symbol": symbol}
            self.alerts.append(item)
            self.alerts = self.alerts[-100:]
            self.store.event("ALERT", item)

    def _progress(self, data: dict) -> None:
        with self._lock:
            self.bootstrap[data["symbol"]] = {**self.bootstrap.get(data["symbol"], {}), **data}

    def equity(self, replacement: Position | None = None, price: Decimal | None = None) -> Decimal:
        total = self.wallet
        for symbol, original in self.positions.items():
            p = replacement if replacement is not None and replacement.symbol == symbol else original
            mark = price if replacement is not None and replacement.symbol == symbol else self.marks.get(symbol, p.avg_price)
            total += p.side * p.quantity * (mark - p.avg_price)
        return total

    def used_margin(self, replacement: Position | None = None) -> Decimal:
        used = sum((p.margin for s, p in self.positions.items() if replacement is None or s != replacement.symbol), D(0))
        if replacement is not None:
            used += replacement.margin
        used += sum((D(p["sizing"]["margin"]) + D(p["sizing"]["fee"]) for p in self.pending.values()), D(0))
        return used

    def snapshot(self) -> dict:
        with self._lock:
            equity, used = self.equity(), self.used_margin()
            positions = []
            for symbol, p in self.positions.items():
                mark = self.marks.get(symbol, p.avg_price)
                positions.append({"symbol": symbol, "side": "多" if p.side == 1 else "空",
                  "strategy": self.position_strategies.get(symbol), "layers": clean([asdict(x) for x in p.layers]),
                  "quantity": str(p.quantity), "entry_price": str(p.avg_price), "mark_price": str(mark),
                  "stop_price": str(p.stop_price), "pnl": str(p.side * p.quantity * (mark - p.avg_price)),
                  "reason": p.stop_reason, "cooldown_until": self.cooldown.get(f"{symbol}:{p.side}")})
            return {"mode": self.mode, "strategy": self.strategy, "live_ready": False, "halted": self.halted,
              "account": {"wallet": str(self.wallet), "equity": str(equity), "used_margin": str(used),
                          "free_margin": str(equity - used)}, "positions": positions,
              "orders": [{"symbol": s, "side": "多" if p["signal"]["side"] == 1 else "空", "type": "限价",
                "quantity": p["sizing"]["quantity"], "price": p["signal"]["price"],
                "expires_at": p["deadline_ms"], "status": "NEW", "strategy": p["strategy"]} for s, p in self.pending.items()],
              "alerts": self.alerts[-20:], "events": self.store.events(100),
              "feed": {"status": self.feed_status, "last_bar_ms": self.last_bar_ms,
                "heartbeat_ms": self.heartbeat_ms,
                "lag_ms": self.clock_ms() - self.last_bar_ms if self.last_bar_ms else None,
                "clock_offset_ms": self.clock_offset_ms}, "equity_curve": self.equity_curve[-1000:],
              "costs": {"fees": str(self.costs["fees"]), "slippage": str(self.costs["slippage"]),
                "funding": str(self.costs["funding"]) if self.funding_known.issuperset(self.positions) else None,
                "known": self.funding_known.issuperset(self.positions),
                "source": "paper：手续费每边4bp与现金滑点模型；资金费取Bitget官方历史，非真实账户费用"},
              "bootstrap": list(self.bootstrap.values()), "monitoring_count": self.monitoring_count,
              "ready_symbols": len(self.ready_symbols),
              "maturity": {"adapter": "自研经典v2 REST原语；实盘私有流/原生保护验收未完成，live阻断",
                "nautilus": "1.231.0策略桥；历史双路径单独建模", "paper": "官方行情 + OHLC最不利双路径，非交易所真实成交"}}

    def switch_strategy(self, name: str) -> None:
        if name not in STRATEGIES:
            raise ValueError("未知策略")
        with self._lock:
            self.strategy = name
            self._save("STRATEGY_SWITCH", {"strategy": name, "scope": "new_signals_only"})

    def halt(self) -> None:
        with self._lock:
            self.halted = True
            # Existing pending entry orders are exposure and are cancelled on a halt.
            self.pending.clear()
            self._save("HALTED", {"exits_still_managed": True})

    def resume(self) -> None:
        with self._lock:
            self.halted = False
            self._save("RESUMED")

    def submit_signal(self, signal: Signal) -> bool:
        symbol = signal.symbol
        if (self.halted or symbol in self.positions or symbol in self.pending or symbol not in self.instruments
            or (not self.replay and symbol not in self.ready_symbols)):
            return False
        if signal.signal_time_ms < self.cooldown.get(f"{symbol}:{signal.side}", 0):
            return False
        instrument = self.instruments[symbol]
        sizing = size_entry(signal, self.equity(), self.used_margin(), self.tiers.get(symbol, []),
                            STRATEGIES[self.strategy], instrument.max_leverage, fixed_margin=self.fixed_margin)
        if not sizing:
            self.store.event("SIGNAL_REJECTED", {"symbol": symbol, "reason": "leverage/equity/volume/margin"})
            return False
        quantity = sizing.quantity if self.replay else instrument.round_quantity(sizing.quantity)
        notional = quantity * signal.price
        if quantity < instrument.min_quantity or notional < instrument.min_notional:
            self.store.event("SIGNAL_REJECTED", {"symbol": symbol, "reason": "exchange_minimum"})
            return False
        sizing = replace(sizing, quantity=quantity, notional=notional,
                         margin=notional / sizing.leverage, fee=notional * FEE_RATE)
        self.pending[symbol] = {"signal": clean(asdict(signal)), "sizing": clean(asdict(sizing)),
          "deadline_ms": signal.signal_time_ms + 6 * BAR_MS, "strategy": self.strategy}
        self.store.event("PAPER_LIMIT_SUBMITTED", self.pending[symbol])
        return True

    def _allow_add(self, branch: Position, price: Decimal, candle: Candle) -> bool:
        if self.halted or (not self.replay and branch.symbol not in self.ready_symbols):
            return False
        # Existing accepted branch additions pay their fees/slippage before the next layer.
        existing = self.positions[branch.symbol]
        costs = sum((x.price * x.quantity * FEE_RATE + slippage_cash(x.price*x.quantity, candle.quote_volume)
                     for x in branch.layers[len(existing.layers):]), D(0))
        margin, nominal = branch.original_margin, branch.original_margin * branch.leverage
        total_nominal = branch.quantity * price + nominal
        tier_ok = any(t.initial_leverage >= branch.leverage and total_nominal <= t.notional_cap
                      for t in self.tiers.get(branch.symbol, []))
        return tier_ok and self.used_margin(branch) + margin + nominal * FEE_RATE <= self.equity(branch, price) - costs

    def _register_layers(self, p: Position, closed_at_ms: int | None = None) -> None:
        identity = f"{p.symbol}:{p.fill_time_ms}"
        for index, layer in enumerate(p.layers):
            self.store.conn.execute("""INSERT INTO paper_layers VALUES(?,?,?,?,?,?,?)
              ON CONFLICT(trade_id,layer_no) DO UPDATE SET closed_at_ms=COALESCE(excluded.closed_at_ms,paper_layers.closed_at_ms)""",
              (identity, p.symbol, index, p.side, str(layer.quantity), layer.opened_at_ms, closed_at_ms))

    def _catchup_funding(self, symbol: str) -> None:
        """Funding rates can publish after the price bar; settle persisted exposure later."""
        with self._lock, self.store.transaction():
            for row in self.funding_rates.get(symbol, []):
                ts = int(row["fundingTime"])
                layers = self.store.conn.execute("""SELECT trade_id,side,quantity FROM paper_layers
                    WHERE symbol=? AND opened_at_ms<? AND (closed_at_ms IS NULL OR ?<closed_at_ms)""",
                    (symbol,ts,ts)).fetchall()
                if not layers:
                    continue
                mark_rows = self.cache.rows(symbol, ts//BAR_MS*BAR_MS, ts//BAR_MS*BAR_MS+BAR_MS)
                if not mark_rows:
                    self.funding_known.discard(symbol)
                    continue
                mark = D(mark_rows[0][4])
                books = {}
                for layer in layers:
                    trade, side, quantity = layer
                    books[trade] = (int(side), books.get(trade,(0,D(0)))[1]+D(quantity))
                for trade,(side,quantity) in books.items():
                    fill_time = int(trade.rsplit(":",1)[1])
                    identity = f"paper:{symbol}:{ts}:{fill_time}"
                    cash = -side*D(row["fundingRate"])*quantity*mark
                    if self.store.add_funding(identity,{"ts_ms":ts,"symbol":symbol,"cash":cash,
                        "rate":row["fundingRate"],"quantity":quantity,"source":"Bitget official funding history"}):
                        self.wallet += cash
                        self.costs["funding"] += cash
                        self.store.event("LATE_FUNDING_RECONCILED", {"symbol":symbol,"ts_ms":ts,"cash":cash})
            self._save("FUNDING_RECONCILED", {"symbol":symbol})

    def _funding(self, p: Position, candle: Candle, exit_time: int | None) -> None:
        for row in self.funding_rates.get(p.symbol, []):
            ts = int(row["fundingTime"])
            if not candle.open_time_ms <= ts < candle.close_time_ms or not p.fill_time_ms < ts:
                continue
            if exit_time is not None and ts >= exit_time:
                continue
            quantity = sum((x.quantity for x in p.layers if x.opened_at_ms < ts), D(0))
            cash = -p.side * D(row["fundingRate"]) * quantity * candle.close
            identity = f"paper:{p.symbol}:{ts}:{p.fill_time_ms}"
            if self.store.add_funding(identity, {"ts_ms": ts, "symbol": p.symbol, "cash": cash,
                        "rate": row["fundingRate"], "quantity": quantity, "source": "Bitget official funding history"}):
                self.wallet += cash
                self.costs["funding"] += cash

    def on_candle(self, candle: Candle, *, scan: bool = True) -> Signal | None:
        with self._lock:
            state = self.indicators.setdefault(candle.symbol, IndicatorState(candle.symbol))
            if state.last_open_ms is not None and candle.open_time_ms <= state.last_open_ms:
                return
            gap = state.last_open_ms is not None and candle.open_time_ms - state.last_open_ms != BAR_MS
            self.marks[candle.symbol] = candle.close
            with self.store.transaction():
                if candle.quote_volume is not None and candle.quote_volume.is_finite():
                    self.cache.put(candle.symbol, [[candle.open_time_ms,str(candle.open),str(candle.high),
                        str(candle.low),str(candle.close),"0",str(candle.quote_volume)]], candle.close_time_ms)
                newly_filled = False
                pending = self.pending.get(candle.symbol)
                if pending and candle.open_time_ms >= pending["signal"]["signal_time_ms"]:
                    signal = parse_signal(pending["signal"])
                    touched = candle.low <= signal.price if signal.side == 1 else candle.high >= signal.price
                    if gap:
                        self.pending.pop(candle.symbol)
                        self.store.event("PAPER_LIMIT_CANCELLED", {"symbol": candle.symbol, "reason": "data_gap"})
                    elif touched and candle.close_time_ms <= pending["deadline_ms"]:
                        sizing = parse_sizing(pending["sizing"])
                        self.positions[candle.symbol] = Position.open(signal, sizing, candle.close_time_ms)
                        self.position_strategies[candle.symbol] = pending["strategy"]
                        self.wallet -= sizing.fee
                        self.costs["fees"] += sizing.fee
                        self.cooldown[f"{candle.symbol}:{signal.side}"] = candle.close_time_ms + COOLDOWN
                        self.store.event("PAPER_ENTRY_FILL", {**pending, "fill_time_ms": candle.close_time_ms,
                            "wait_bars": (candle.close_time_ms-signal.signal_time_ms)//BAR_MS, "fee": sizing.fee, "slippage": "0"})
                        self.pending.pop(candle.symbol)
                        newly_filled = True
                    elif candle.close_time_ms >= pending["deadline_ms"]:
                        self.pending.pop(candle.symbol)
                        self.store.event("PAPER_LIMIT_EXPIRED", {"symbol": candle.symbol})
                p = self.positions.get(candle.symbol)
                if p is not None:
                    self._register_layers(p)
                    # Settlement belongs to the bar beginning at its timestamp, before additions.
                    if not gap:
                        self._funding(p, candle, None)
                    result = evaluate_bar(p, candle, state.daily_atr,
                       add_allowed=lambda branch, price: self._allow_add(branch, price, candle),
                       gap=gap and not newly_filled, entry_pending=newly_filled,
                       quantity_quantizer=None if self.replay else self.instruments[candle.symbol].round_quantity)
                    for addition in result.additions:
                        self.wallet -= addition.fee + addition.slippage
                        self.costs["fees"] += addition.fee
                        self.costs["slippage"] += addition.slippage
                        self.store.event("PAPER_ADD_FILL", {"symbol": candle.symbol, "strategy": self.position_strategies[candle.symbol],
                                                           **asdict(addition), "path": result.path})
                    self._register_layers(result.position, result.exit.time_ms if result.exit else None)
                    if result.exit:
                        self.wallet += result.exit.pnl - result.exit.fee - result.exit.slippage
                        self.costs["fees"] += result.exit.fee
                        self.costs["slippage"] += result.exit.slippage
                        self.positions.pop(candle.symbol)
                        self.store.event("PAPER_EXIT", {"symbol": candle.symbol, "strategy": self.position_strategies.pop(candle.symbol),
                                                        **asdict(result.exit), "path": result.path})
                    else:
                        self.positions[candle.symbol] = result.position
                signal = state.update(candle)
                self.last_bar_ms = max(self.last_bar_ms or 0, candle.close_time_ms)
                fresh = self.replay or abs(self.clock_ms() - candle.close_time_ms) <= BAR_MS
                if scan and fresh and signal and not gap:
                    self.submit_signal(signal)
                point = {"time": candle.close_time_ms, "equity": str(self.equity())}
                if self.equity_curve and self.equity_curve[-1]["time"] == candle.close_time_ms:
                    self.equity_curve[-1] = point
                else:
                    self.equity_curve.append(point)
                self.equity_curve = self.equity_curve[-1000:]
                self.store.set_state(f"indicator:{candle.symbol}", state.dump_state())
                self._save("BAR_PROCESSED", {"symbol": candle.symbol, "open_time_ms": candle.open_time_ms})
            return signal if not gap else None

    def on_batch(self, candles: list[Candle], *, scan: bool = True) -> None:
        """Shared account sees time in order; same-close marks update before signals."""
        with self._lock, self.store.transaction():
            ordered = sorted(candles, key=lambda c: (c.open_time_ms, c.symbol))
            for _, group in groupby(ordered, key=lambda c: c.open_time_ms):
                batch = list(group)
                self.marks.update({c.symbol: c.close for c in batch})
                signals = []
                # Shared wallet settles every symbol before any symbol can add risk.
                for candle in batch:
                    position = self.positions.get(candle.symbol)
                    state = self.indicators.get(candle.symbol)
                    is_gap = state is not None and state.last_open_ms is not None and candle.open_time_ms-state.last_open_ms != BAR_MS
                    if position is not None and not is_gap:
                        self._funding(position, candle, None)
                for candle in batch:
                    signal = self.on_candle(candle, scan=False)
                    if signal is not None:
                        signals.append(signal)
                if scan:
                    for signal in signals:
                        if self.replay or abs(self.clock_ms()-signal.signal_time_ms) <= BAR_MS:
                            self.submit_signal(signal)
                if batch:
                    self._save("BATCH_COMMITTED", {"time_ms": batch[0].close_time_ms, "symbols": len(batch)})

    def warmup(self, symbol: str, rows: list[list]) -> None:
        # Restore existing position management over downtime, but never open retroactive signals.
        with self._lock:
            saved = self.store.get_state(f"indicator:{symbol}")
            state = IndicatorState.load_state(saved) if saved else IndicatorState(symbol)
            self.indicators[symbol] = state
        if saved:
            for row in rows:
                if int(row[0]) > (state.last_open_ms if state.last_open_ms is not None else -1):
                    self._recovery_bars.append(candle_from_row(symbol, row))
        else:
            for row in rows:
                state.update(candle_from_row(symbol, row))  # Ignore all historical signals.
            with self._lock:
                if rows:
                    self.marks[symbol] = D(rows[-1][4])
                    self.last_bar_ms = max(self.last_bar_ms or 0, int(rows[-1][0])+BAR_MS)
                self.store.set_state(f"indicator:{symbol}", state.dump_state())
        self.ready_symbols.add(symbol)

    def _bootstrap_symbol(self, symbol: str) -> bool:
        result = Bootstrapper(self.public, self.cache, self._progress, cancelled=self._stop.is_set).run(symbol)
        if not result.ready:
            self._alert(result.reason, symbol)
            return False
        self._refresh_funding([symbol])
        if symbol in self.positions and not self.funding_rates.get(symbol):
            self._alert("恢复资金费缺失，拒绝回放持仓账本；费用状态未知", symbol)
            return False
        self.warmup(symbol, result.rows)
        # Download may have crossed a five-minute boundary; close the handover gap.
        self._progress({"symbol": symbol, "stage": "monitoring"})
        return True

    def collect_symbol(self, symbol: str) -> list[Candle]:
        server_ms = self.clock_ms() + (self.clock_offset_ms or 0)
        rows = self.public.latest(symbol)
        self.cache.put(symbol, rows, server_ms)
        state = self.indicators[symbol]
        start = (state.last_open_ms if state.last_open_ms is not None else -BAR_MS) + BAR_MS
        end = server_ms // BAR_MS * BAR_MS
        cached = self.cache.rows(symbol, start, end)
        # >100 bars since bootstrap or outage requires historical backfill, never jump over an empty window.
        present = {int(row[0]) for row in cached}
        if state.last_open_ms is not None and any(t not in present for t in range(start, end, BAR_MS)):
            for left in range(start, end, 200 * BAR_MS):
                self.cache.put(symbol, self.public.history(symbol, left, min(end, left+200*BAR_MS)), server_ms)
            cached = self.cache.rows(symbol, start, end)
        return [candle_from_row(symbol, row) for row in cached]

    def poll_symbol(self, symbol: str, scan: bool = True) -> None:
        self.on_batch(self.collect_symbol(symbol), scan=scan)

    def _poll_ready(self) -> None:
        candles = []
        with self._lock:
            # Existing shared-account holdings must all be recovered before any symbol advances.
            if not set(self.positions).issubset(self.ready_symbols):
                return
            recovery = self._recovery_bars[:]
            self._recovery_bars.clear()
        if recovery:
            self.on_batch(recovery, scan=False)
        for symbol in sorted(self.ready_symbols):
            try:
                candles.extend(self.collect_symbol(symbol))
            except Exception as exc:  # noqa: BLE001 - retain local state and expose worker/feed failure
                self._alert(f"行情中断：{type(exc).__name__}，该标的新信号暂停", symbol)
        # Deduplicate staged recovery bars vs handover polling, never scan old bars.
        unique = {(c.symbol,c.open_time_ms): c for c in candles}
        self.on_batch(list(unique.values()))

    def _refresh_funding(self, symbols: list[str]) -> None:
        for symbol in symbols:
            if self._stop.is_set():
                return
            earliest = self.positions[symbol].fill_time_ms if symbol in self.positions else self.clock_ms()
            try:
                records = []
                for page_no in range(1, 1001):
                    page = self.public.get("/api/v2/mix/market/history-fund-rate", {
                        "symbol": symbol, "productType": "USDT-FUTURES", "pageSize": 100, "pageNo": page_no})
                    records.extend(page)
                    if not page or min(int(r["fundingTime"]) for r in page) <= earliest:
                        break
                    if page_no == 1000:
                        raise MarketError("资金费历史分页超限，拒绝截断")
                if symbol in self.positions and (not records or min(int(r["fundingTime"]) for r in records) > earliest):
                    raise MarketError("资金费历史未覆盖持仓开仓时间，费用未知")
                self.funding_rates[symbol] = records
                self.funding_known.add(symbol)
                self._catchup_funding(symbol)
            except (MarketError, KeyError, ValueError) as exc:
                self.funding_rates[symbol] = []
                self.funding_known.discard(symbol)
                self._alert(f"资金费历史不可用：{exc}，禁止把缺失费用报告为0", symbol)
        self.last_funding_refresh = self.clock_ms()

    def _run(self) -> None:
        retry: set[str] = set()
        try:
            remote_ms = self.public.server_time()
            self.clock_offset_ms = remote_ms - self.clock_ms()
            if abs(self.clock_offset_ms) > 1000:
                self._alert("本机与交易所时钟偏差超过1秒，暂停新开仓，请同步Windows时间")
                self.halted = True
            contracts = self.public.contracts()
            eligible = {}
            for row in contracts:
                try:
                    instrument = approved_instrument(row)
                    eligible[instrument.symbol] = instrument
                except MarketError:
                    pass
            requested = sorted(eligible) if not self.requested_symbols or self.requested_symbols == ["all"] else self.requested_symbols
            self.monitoring_count = len(requested)
            for symbol in requested:
                if self._stop.is_set():
                    return
                if symbol not in eligible:
                    self._alert("标的未通过官方分类/交易状态/传统资产排除检查", symbol)
                    continue
                self.instruments[symbol] = eligible[symbol]
                try:
                    rows = self.public.tiers(symbol)
                    self.tiers[symbol] = [LeverageTier(int(r["leverage"]), D(r["endUnit"]), int(r["level"]), D(r["startUnit"])) for r in rows]
                except (MarketError, KeyError, ValueError) as exc:
                    self._alert(f"缺少实时杠杆档位，拒绝该币开仓：{type(exc).__name__}", symbol)
                    continue
                self._progress({"symbol": symbol, "stage": "queued", "total": 28800, "downloaded": 0})
            self.feed_status = "官方100天历史自动下载中"
            with ThreadPoolExecutor(max_workers=6, thread_name_prefix="bitget-bootstrap") as pool:
                futures = {pool.submit(self._bootstrap_symbol, s): s for s in self.tiers}
                last_poll = 0.0
                while futures and not self._stop.is_set():
                    self.heartbeat_ms = self.clock_ms()
                    done, _ = wait(futures, timeout=1, return_when=FIRST_COMPLETED)
                    for future in done:
                        symbol = futures.pop(future)
                        try:
                            if not future.result() and self.bootstrap[symbol].get("stage") == "failed":
                                retry.add(symbol)
                        except Exception as exc:  # noqa: BLE001 - retain local state and expose worker/feed failure
                            self._alert(f"初始化失败：{type(exc).__name__}；缓存保留可续传", symbol)
                            retry.add(symbol)
                    if time.monotonic()-last_poll > 15:
                        self._poll_ready()
                        last_poll = time.monotonic()
                if self._stop.is_set():
                    return
            self.feed_status = "paper 官方行情监控"
            while not self._stop.is_set():
                self.heartbeat_ms = self.clock_ms()
                self._poll_ready()
                if self.clock_ms() - self.last_funding_refresh > 3_600_000:
                    self._refresh_funding(list(self.ready_symbols))
                    refreshed = self.public.contracts()
                    absent = self.ready_symbols - {r.get("symbol") for r in refreshed}
                    for symbol in absent:
                        self.tiers[symbol] = []
                        self._alert("标的已从交易所合约列表消失，开仓与加仓禁用", symbol)
                    for row in refreshed:
                        symbol = row.get("symbol")
                        if symbol not in self.ready_symbols:
                            continue
                        try:
                            self.instruments[symbol] = approved_instrument(row)
                            rows = self.public.tiers(symbol)
                            self.tiers[symbol] = [LeverageTier(int(r["leverage"]), D(r["endUnit"]), int(r["level"]), D(r["startUnit"])) for r in rows]
                        except MarketError:
                            self.tiers[symbol] = []
                            self._alert("交易状态/实时档位已变，禁止开仓和加仓，继续已有持仓退出管理", symbol)
                    self.clock_offset_ms = self.public.server_time() - self.clock_ms()
                    if abs(self.clock_offset_ms) > 1000:
                        self.halted = True
                for symbol in list(retry):
                    if self._stop.is_set():
                        break
                    try:
                        if self._bootstrap_symbol(symbol):
                            retry.remove(symbol)
                    except MarketError:
                        pass
                for _ in range(15):
                    if self._stop.wait(1):
                        break
                    self.heartbeat_ms = self.clock_ms()
        except Exception as exc:  # noqa: BLE001 - retain local state and expose worker/feed failure
            self._runtime_error = type(exc).__name__
            self.feed_status = "连接失败；本地状态已保留"
            self._alert(f"运行服务失败：{type(exc).__name__}：{exc}")

    def diagnostics(self) -> dict:
        """No private venue claims are made by the local simulator."""
        with self._lock:
            now = self.clock_ms()
            checks = {}
            def check(key, state, reason, checked=None):
                checks[key] = {"state": state, "reason": reason, "checked_at_ms": checked}
            check("environment", "passed", "本地 paper 模拟环境", now)
            for key in ("credentials", "authentication", "classic_account", "one_way_mode", "crossed_margin",
                        "private_stream", "account_balance", "positions", "working_orders", "fills",
                        "native_plans", "local_diff", "unknown_outcomes", "protection_coverage"):
                check(key, "simulated", "本地模拟状态；未探测真实私有账户", now)
            has_contracts = bool(self.instruments)
            check("contracts", "passed" if has_contracts else "pending",
                  f"已验证官方合约 {len(self.instruments)} 个" if has_contracts else "等待官方合约元数据", now if has_contracts else None)
            precision = has_contracts and all(min(i.price_step, i.quantity_step, i.min_quantity, i.min_notional) > 0
                                               for i in self.instruments.values())
            check("precision", "passed" if precision else "pending", "官方价格/数量/最低名义额精度", now if has_contracts else None)
            tier_ok = bool(self.ready_symbols) and all(symbol in self.instruments and self.tiers.get(symbol)
                for symbol in self.ready_symbols)
            check("tiers", "passed" if tier_ok else "pending", "已启用合约杠杆档位完整；未就绪合约单独隔离" if tier_ok else "等待已就绪合约的完整官方杠杆档位", now if self.tiers else None)
            check("rwa_filter", "passed" if has_contracts else "pending", "已通过官方加密永续/RWA分类排除" if has_contracts else "等待官方资产分类", now if has_contracts else None)
            mature = [symbol for symbol, state in self.indicators.items() if state.completed_hours >= 2327]
            history_ok = bool(self.ready_symbols) and self.ready_symbols.issubset(mature)
            check("history", "passed" if history_ok else "pending", f"连续完整小时≥2327：{len(mature)}/{len(self.instruments)}", now if self.indicators else None)
            clock_ok = self.clock_offset_ms is not None and abs(self.clock_offset_ms) <= 1000
            check("clock", "passed" if clock_ok else "pending" if self.clock_offset_ms is None else "failed",
                  "官方时钟偏差≤1000ms" if clock_ok else "尚未同步官方时钟或偏差超限", now if self.clock_offset_ms is not None else None)
            fresh = self.last_bar_ms is not None and 0 <= now + (self.clock_offset_ms or 0) - self.last_bar_ms <= 2 * BAR_MS
            check("public_stream", "passed" if fresh else "pending" if self.last_bar_ms is None else "failed",
                  "官方完整K线轮询新鲜" if fresh else "等待新鲜官方完整K线", self.last_bar_ms)
            check("market_freshness", checks["public_stream"]["state"], checks["public_stream"]["reason"], self.last_bar_ms)
            error = self._runtime_error
            alive = bool(self.thread and self.thread.is_alive())
            check("engine", "failed" if error else "passed" if alive or self._stop.is_set() else "pending",
                  "运行线程错误：" + error if error else "运行中" if alive else "已停止" if self._stop.is_set() else "等待启动", now)
            if fresh:
                self._last_sync_ms = self.last_bar_ms
            return {"mode": self.mode, "checks": checks, "last_sync_ms": self._last_sync_ms}

    def stop_safety(self) -> dict:
        """Read local state only; a blocked stop changes no orders or positions."""
        with self._lock:
            blockers = []
            if self.positions:
                blockers.append("positions")
            if self.pending:
                blockers.append("working_orders")
            if self._recovery_bars:
                blockers.append("recovery_in_progress")
            if self._runtime_error:
                blockers.append("engine_error")
            return {"safe": not blockers, "blockers": blockers}

    def safe_stop(self) -> dict:
        with self._lock:
            safety = self.stop_safety()
            if not safety["safe"]:
                raise ExecutionBlocked("安全停止被阻断：" + ", ".join(safety["blockers"]))
            self.halted = True
            self._stop.set()
            self._save("SAFE_STOP_REQUESTED")
        if self.thread and self.thread is not threading.current_thread():
            self.thread.join(timeout=25)
            if self.thread.is_alive():
                raise ExecutionBlocked("运行线程仍在结束；保留引擎并继续等待")
        return {"safe": True, "blockers": []}

    def start(self, paused: bool = False) -> None:
        if self.thread and self.thread.is_alive():
            return
        if paused:
            self.halted = True
        self._stop.clear()
        self.heartbeat_ms = self.clock_ms()
        self.thread = threading.Thread(target=self._run, daemon=True, name="bitget-market")
        self.thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self.thread:
            self.thread.join(timeout=25)
        with self._lock:
            self._save("STOPPED")
