"""Pure, Decimal strategy rules from V004精选与V005_完整执行策略.md.

No exchange requests or wallet mutations occur here. Timestamps are UTC epoch ms;
all Candle timestamps denote opens. Historical execution uses adverse dual paths.
"""
from __future__ import annotations

from collections import deque
from copy import deepcopy
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from typing import Callable, Iterable, Mapping, Any

D = Decimal
ZERO = D("0")
FEE_RATE = D("0.0004")
FIVE_MINUTES = 300_000
HOUR = 3_600_000
DAY = 86_400_000
COOLDOWN = 168 * HOUR
MAJORS = frozenset({"BTCUSDT", "ETHUSDT"})
EXCLUDED_SYMBOLS = frozenset("AAPLUSDT AMGNUSDT AMZNUSDT COINUSDT EWJUSDT EWYUSDT EWZSUSDT HOODUSDT HYUNDAIUSDT INTCUSDT MELIUSDT MSFTUSDT NVDAUSDT OXYUSDT PAXGUSDT PFEUSDT PLTRUSDT QQQUSDT SAMSUNGUSDT SKHYNIXUSDT SMRUSDT SPYUSDT TSLAUSDT TSMUSDT USDBRLUSDT XAGUSDT XAUTUSDT XAUUSDT".split())


def decimal(value: Any) -> Decimal:
    return value if isinstance(value, Decimal) else D(str(value))


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return {key: _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, deque)):
        return [_json_value(item) for item in value]
    return value


@dataclass(frozen=True)
class Candle:
    symbol: str
    open_time_ms: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    quote_volume: Decimal | None

    def __post_init__(self) -> None:
        for key in ("open", "high", "low", "close"):
            value = decimal(getattr(self, key))
            if not value.is_finite() or value <= 0:
                raise ValueError("OHLC prices must be finite and positive")
            object.__setattr__(self, key, value)
        if self.quote_volume is not None:
            object.__setattr__(self, "quote_volume", decimal(self.quote_volume))
        if self.high < max(self.open, self.close) or self.low > min(self.open, self.close) or self.low > self.high:
            raise ValueError("inconsistent OHLC candle")
        if self.open_time_ms % FIVE_MINUTES:
            raise ValueError("candle open must align to five minutes")

    @property
    def close_time_ms(self) -> int:
        return self.open_time_ms + FIVE_MINUTES


@dataclass(frozen=True)
class Signal:
    symbol: str
    side: int
    signal_time_ms: int
    price: Decimal
    mean_quote_volume: Decimal | None
    parkinson_rank: Decimal | None = None

    def __post_init__(self) -> None:
        if self.side not in (-1, 1):
            raise ValueError("side must be +1 or -1")
        object.__setattr__(self, "price", decimal(self.price))
        if self.mean_quote_volume is not None:
            object.__setattr__(self, "mean_quote_volume", decimal(self.mean_quote_volume))


@dataclass
class _Aggregate:
    open_time_ms: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    count: int = 1

    @classmethod
    def start(cls, candle: Candle) -> _Aggregate:
        return cls(candle.open_time_ms, candle.open, candle.high, candle.low, candle.close)

    def append(self, candle: Candle) -> None:
        self.high = max(self.high, candle.high)
        self.low = min(self.low, candle.low)
        self.close = candle.close
        self.count += 1

    def tr(self, previous_close: Decimal | None) -> Decimal:
        if previous_close is None:
            return self.high - self.low
        return max(self.high - self.low, abs(self.high - previous_close), abs(self.low - previous_close))


def parkinson_value(log_squares: Iterable[Decimal]) -> Decimal:
    values = list(log_squares)
    if len(values) != 168:
        raise ValueError("Parkinson requires exactly 168 hourly observations")
    return (sum(values, ZERO) / (D(168) * 4 * D(2).ln())).sqrt()


def parkinson_gate(rank: int, population: int = 2160) -> bool:
    """Integer comparison preserves the inclusive 20 / exclusive 80 boundaries."""
    if population != 2160 or not 0 <= rank <= population:
        raise ValueError("rank requires the 2160 completed-value population")
    return rank * 100 <= population * 20 or rank * 100 > population * 80


class IndicatorState:
    """Continuity-sensitive hourly and UTC-day ATR state; no future bar access."""

    def __init__(self, symbol: str):
        self.symbol = symbol
        self.last_open_ms: int | None = None
        self.quote_volumes: deque[Decimal | None] = deque(maxlen=288)
        self.gap_detected = False
        self._reset_indicators()

    def _reset_indicators(self) -> None:
        self.hour: _Aggregate | None = None
        self.day: _Aggregate | None = None
        self.completed_hours = 0
        self.hours: deque[_Aggregate] = deque(maxlen=168)
        self.log_squares: deque[Decimal] = deque(maxlen=168)
        self.parkinson: deque[Decimal] = deque(maxlen=2160)
        self.hour_atr: Decimal | None = None
        self.hour_seed: list[Decimal] = []
        self.daily_atr: Decimal | None = None
        self.day_seed: list[Decimal] = []
        self.previous_day_close: Decimal | None = None

    @property
    def mean_quote_volume(self) -> Decimal | None:
        if not self.quote_volumes or any(v is None or not v.is_finite() or v < 0 for v in self.quote_volumes):
            return None
        return sum(self.quote_volumes, ZERO) / len(self.quote_volumes)

    def update(self, candle: Candle) -> Signal | None:
        if candle.symbol != self.symbol:
            raise ValueError("indicator symbol mismatch")
        if self.last_open_ms is not None and candle.open_time_ms <= self.last_open_ms:
            raise ValueError("candles must be strictly increasing")
        self.gap_detected = self.last_open_ms is not None and candle.open_time_ms - self.last_open_ms != FIVE_MINUTES
        if self.gap_detected:
            self._reset_indicators()
        self.last_open_ms = candle.open_time_ms
        self.quote_volumes.append(candle.quote_volume)

        if candle.open_time_ms % DAY == 0:
            self.day = _Aggregate.start(candle)
        elif self.day is not None:
            self.day.append(candle)
        if candle.open_time_ms % HOUR == 0:
            self.hour = _Aggregate.start(candle)
        elif self.hour is not None:
            self.hour.append(candle)

        signal = self._signal(candle)
        # The just-finished hour must enter history AFTER this close's signal.
        if self.hour is not None and self.hour.count == 12:
            hour = self.hour
            previous = self.hours[-1].close if self.hours else None
            tr = hour.tr(previous)
            if self.hour_atr is None:
                self.hour_seed.append(tr)
                if len(self.hour_seed) == 14:
                    self.hour_atr = sum(self.hour_seed, ZERO) / 14
            else:
                self.hour_atr += (tr - self.hour_atr) / 14
            self.hours.append(hour)
            self.log_squares.append((hour.high / hour.low).ln() ** 2)
            self.completed_hours += 1
            if len(self.log_squares) == 168:
                self.parkinson.append(parkinson_value(self.log_squares))
            self.hour = None

        if self.day is not None and self.day.count == 288:
            tr = self.day.tr(self.previous_day_close)
            if self.daily_atr is None:
                # Section 10.2 explicitly uses the first complete UTC day's
                # high-low TR as the seed (unlike hourly ATR's 14-TR mean).
                self.day_seed = [tr]
                self.daily_atr = tr
            else:
                self.daily_atr += (tr - self.daily_atr) / 14
            self.previous_day_close = self.day.close
            self.day = None
        return signal

    def _signal(self, candle: Candle) -> Signal | None:
        hour = self.hour
        if self.symbol in EXCLUDED_SYMBOLS or hour is None or self.completed_hours < 2327 or self.hour_atr is None or len(self.parkinson) != 2160:
            return None
        if self.symbol in MAJORS and hour.count != 12:
            return None
        dh = max(item.high for item in self.hours)
        dl = min(item.low for item in self.hours)
        previous_close = self.hours[-1].close
        atr_now = self.hour_atr + (hour.tr(previous_close) - self.hour_atr) / 14
        pos = (candle.close - hour.low) / (hour.high - hour.low) if hour.high > hour.low else D("0.5")
        side = 0
        if candle.close > dh and previous_close <= dh and candle.close - hour.open >= atr_now and pos >= D("0.6"):
            side = 1
        elif candle.close < dl and previous_close >= dl and hour.open - candle.close >= atr_now and pos <= D("0.4"):
            side = -1
        if not side:
            return None
        current_park = parkinson_value([*list(self.log_squares)[-167:], (hour.high / hour.low).ln() ** 2])
        rank = sum(value <= current_park for value in self.parkinson)
        if not parkinson_gate(rank):
            return None
        return Signal(self.symbol, side, candle.close_time_ms, candle.close, self.mean_quote_volume, D(100) * rank / 2160)

    def dump_state(self) -> dict:
        data = dict(self.__dict__)
        for key in ("hour", "day"):
            data[key] = asdict(data[key]) if data[key] is not None else None
        data["hours"] = [asdict(item) for item in self.hours]
        return _json_value(data)

    to_dict = dump_state

    @classmethod
    def load_state(cls, data: Mapping[str, Any]) -> IndicatorState:
        obj = cls(str(data["symbol"]))
        obj.last_open_ms = data["last_open_ms"]
        obj.gap_detected = bool(data.get("gap_detected", False))
        def aggregate(item: Mapping[str, Any] | None) -> _Aggregate | None:
            if item is None:
                return None
            return _Aggregate(int(item["open_time_ms"]), *(decimal(item[key]) for key in ("open", "high", "low", "close")), int(item["count"]))
        obj.hour = aggregate(data["hour"])
        obj.day = aggregate(data["day"])
        obj.hours = deque((aggregate(item) for item in data["hours"]), maxlen=168)
        obj.completed_hours = int(data["completed_hours"])
        obj.quote_volumes = deque((decimal(v) if v is not None else None for v in data["quote_volumes"]), maxlen=288)
        obj.log_squares = deque(map(decimal, data["log_squares"]), maxlen=168)
        obj.parkinson = deque(map(decimal, data["parkinson"]), maxlen=2160)
        obj.hour_seed = list(map(decimal, data["hour_seed"]))
        obj.day_seed = list(map(decimal, data["day_seed"]))
        for key in ("hour_atr", "daily_atr", "previous_day_close"):
            setattr(obj, key, decimal(data[key]) if data[key] is not None else None)
        return obj

    from_dict = load_state


@dataclass(frozen=True)
class LeverageTier:
    initial_leverage: int
    notional_cap: Decimal
    bracket: int = 1
    notional_floor: Decimal = ZERO


@dataclass(frozen=True)
class Sizing:
    planned_margin: Decimal
    margin: Decimal
    leverage: int
    notional: Decimal
    quantity: Decimal
    fee: Decimal
    capped: bool
    volume_cap_ratio: Decimal


def choose_leverage(planned_margin: Decimal, tiers: Iterable[LeverageTier], symbol: str, leverage_cap: int | None = None) -> int | None:
    planned_margin = decimal(planned_margin)
    feasible = []
    for tier in sorted(tiers, key=lambda item: item.bracket):
        leverage = int(tier.initial_leverage)
        if leverage_cap is not None:
            leverage = min(leverage, leverage_cap)
        if symbol in MAJORS:
            leverage = min(leverage, 100)
        if leverage > 0 and planned_margin * leverage <= decimal(tier.notional_cap):
            feasible.append(leverage)
    return max(feasible) if feasible else None


def size_entry(signal: Signal, equity: Decimal, used_margin: Decimal, tiers: Iterable[LeverageTier], volume_cap_ratio: Decimal = ZERO,
               leverage_cap: int | None = None, *, fixed_margin: Decimal | None = None,
               wallet_balance: Decimal | None = None) -> Sizing | None:
    """Size the shared strategy; fixed_margin is solely for historical audit.

    The actual marked equity always constrains available margin, including
    fixed-100 audit runs. Production callers leave fixed_margin unset.
    """
    equity, used_margin, cap = decimal(equity), decimal(used_margin), decimal(volume_cap_ratio)
    if cap not in (ZERO, D("0.05")):
        raise ValueError("only V004 精选 (0) and V005 (0.05) are defined")
    if not equity.is_finite() or equity <= 0 or signal.price <= 0 or signal.symbol in EXCLUDED_SYMBOLS:
        return None
    capital = equity if wallet_balance is None else decimal(wallet_balance)
    planned = capital * D("0.01") if fixed_margin is None else decimal(fixed_margin)
    if not planned.is_finite() or planned <= 0:
        return None
    leverage = choose_leverage(planned, tiers, signal.symbol, leverage_cap)
    if leverage is None:
        return None
    nominal = planned * leverage
    margin = planned
    capped = False
    if cap:
        mv = signal.mean_quote_volume
        if mv is None or not mv.is_finite() or mv <= 0:
            return None
        if nominal > cap * mv:
            nominal = cap * mv
            margin = nominal / leverage
            capped = True
    fee = nominal * FEE_RATE
    if margin <= 0 or used_margin + margin + fee > equity:
        return None
    return Sizing(planned, margin, leverage, nominal, nominal / signal.price, fee, capped, cap)


def slippage_rate(notional: Decimal, quote_volume: Decimal | None) -> Decimal:
    if quote_volume is None:
        return D("0.02")
    volume = decimal(quote_volume)
    if not volume.is_finite() or volume <= 0:
        return D("0.02")
    return min(D("0.02"), D("0.0001") + D("0.05") * decimal(notional) / volume)


def slippage_cash(notional: Decimal, quote_volume: Decimal | None) -> Decimal:
    return decimal(notional) * slippage_rate(notional, quote_volume)


@dataclass(frozen=True)
class Layer:
    price: Decimal
    quantity: Decimal
    margin: Decimal
    opened_at_ms: int


@dataclass
class Position:
    symbol: str
    side: int
    layers: list[Layer]
    original_margin: Decimal
    leverage: int
    signal_time_ms: int
    fill_time_ms: int
    best: Decimal = ZERO
    stop: Decimal = D("-0.033")
    stop_reason: str = "hard_stop"
    rebound_active: bool = False
    reb_best: Decimal | None = None
    add_attempted: bool = False
    last_open_ms: int | None = None

    @classmethod
    def open(cls, signal: Signal, sizing: Sizing, fill_time_ms: int) -> Position:
        return cls(signal.symbol, signal.side, [Layer(signal.price, sizing.quantity, sizing.margin, fill_time_ms)], sizing.margin, sizing.leverage,
                   signal.signal_time_ms, fill_time_ms, stop=D("-0.04") if signal.symbol in MAJORS else D("-0.033"))

    @property
    def quantity(self) -> Decimal:
        return sum((layer.quantity for layer in self.layers), ZERO)

    @property
    def margin(self) -> Decimal:
        return sum((layer.margin for layer in self.layers), ZERO)

    @property
    def avg_price(self) -> Decimal:
        return sum((layer.price * layer.quantity for layer in self.layers), ZERO) / self.quantity

    @property
    def stop_price(self) -> Decimal:
        return self.avg_price * (1 + self.side * self.stop)

    @property
    def next_add_price(self) -> Decimal | None:
        if self.symbol in MAJORS or len(self.layers) >= 4 or self.add_attempted:
            return None
        threshold = D("0.05") if len(self.layers) == 1 else D("0.04")
        return self.layers[-1].price * (1 + self.side * threshold)

    def direction_return(self, price: Decimal) -> Decimal:
        return self.side * (price / self.avg_price - 1)

    def dump_state(self) -> dict:
        return _json_value(asdict(self))

    to_dict = dump_state

    @classmethod
    def load_state(cls, data: Mapping[str, Any]) -> Position:
        values = dict(data)
        values["layers"] = [Layer(*(decimal(layer[key]) for key in ("price", "quantity", "margin")), int(layer["opened_at_ms"])) for layer in data["layers"]]
        for key in ("original_margin", "best", "stop", "reb_best"):
            values[key] = decimal(data[key]) if data[key] is not None else None
        return cls(**values)

    from_dict = load_state


@dataclass(frozen=True)
class Addition:
    layer: Layer
    fee: Decimal
    slippage: Decimal


@dataclass(frozen=True)
class Exit:
    price: Decimal
    reason: str
    time_ms: int
    quantity: Decimal
    pnl: Decimal
    fee: Decimal
    slippage: Decimal


@dataclass
class BarResult:
    position: Position
    exit: Exit | None = None
    additions: list[Addition] = field(default_factory=list)
    path: str = "A"


def _tighten(position: Position, stop: Decimal, reason: str) -> None:
    if stop > position.stop:
        position.stop, position.stop_reason = stop, reason


def _update(position: Position, price: Decimal) -> None:
    x = position.direction_return(price)
    position.best = max(position.best, x)
    if position.symbol in MAJORS:
        if position.side == -1 and position.best >= D("0.08"):
            _tighten(position, D("0.7") * position.best, "major_short_trailing")
        return
    best = position.best
    if best >= D("0.03"):
        rate = D("0.7")
        reason = "trailing_3pct"
        for threshold, keep in (("0.08", "0.80"), ("0.12", "0.83"), ("0.16", "0.87"), ("0.22", "0.90")):
            if best >= D(threshold):
                rate, reason = D(keep), "trailing_banded"
        _tighten(position, rate * best, reason)
    elif position.rebound_active:
        position.reb_best = max(position.reb_best if position.reb_best is not None else x, x)
        _tighten(position, position.reb_best - D("0.003"), "rebound_stop")


def _exit(result: BarResult, price: Decimal, reason: str, candle: Candle) -> None:
    position = result.position
    nominal = position.quantity * price
    result.exit = Exit(price, reason, candle.close_time_ms, position.quantity,
                       position.side * sum((layer.quantity * (price - layer.price) for layer in position.layers), ZERO),
                       nominal * FEE_RATE, slippage_cash(nominal, candle.quote_volume))


def _at_stop(position: Position, price: Decimal) -> bool:
    # Compare prices directly: dividing a computed stop price by a weighted
    # average can round the exact equality one ulp above its return threshold.
    return position.side * (price - position.stop_price) <= 0


def _favorable(result: BarResult, price: Decimal, candle: Candle, add_allowed: Callable[[Position, Decimal], bool] | None,
               quantity_quantizer: Callable[[Decimal], Decimal] | None = None) -> None:
    position = result.position
    while position.next_add_price is not None and position.side * (price - position.next_add_price) >= 0:
        trigger = position.next_add_price
        _update(position, trigger)  # Preserve the old book's tightened stop price.
        old_stop = position.stop_price
        if add_allowed is not None and not add_allowed(position, trigger):
            position.add_attempted = True
            break
        nominal = position.original_margin * position.leverage
        quantity = nominal / trigger
        margin = position.original_margin
        if quantity_quantizer is not None:
            quantity = decimal(quantity_quantizer(quantity))
            if not quantity.is_finite() or quantity <= 0 or quantity > nominal / trigger:
                position.add_attempted = True
                break
            nominal = quantity * trigger
            margin = nominal / position.leverage
        layer = Layer(trigger, quantity, margin, candle.close_time_ms)
        position.layers.append(layer)
        position.stop = position.side * (old_stop / position.avg_price - 1)
        position.best = position.direction_return(trigger)
        # A reached +3% phase disabled rebound. The merged book starts fresh
        # if its explicitly reset best falls below +3%.
        position.rebound_active = False
        position.reb_best = None
        result.additions.append(Addition(layer, nominal * FEE_RATE, slippage_cash(nominal, candle.quote_volume)))
        _update(position, trigger)
    _update(position, price)


def _segment(result: BarResult, start: Decimal, end: Decimal, candle: Candle, add_allowed: Callable[[Position, Decimal], bool] | None,
             quantity_quantizer: Callable[[Decimal], Decimal] | None = None) -> None:
    position = result.position
    if position.side * (end - start) >= 0:
        _favorable(result, end, candle, add_allowed, quantity_quantizer)
        return
    # The adverse -3% crossing precedes the -3.3% hard stop.
    if position.symbol not in MAJORS and position.best < D("0.03") and not position.rebound_active and position.direction_return(end) <= D("-0.03"):
        position.rebound_active, position.reb_best = True, D("-0.03")
    if _at_stop(position, end):
        _exit(result, position.stop_price, position.stop_reason, candle)
    else:
        _update(position, end)


def evaluate_bar(position: Position, candle: Candle, daily_atr: Decimal | None = None,
                 add_allowed: Callable[[Position, Decimal], bool] | None = None,
                 gap: bool = False, entry_pending: bool = False,
                 quantity_quantizer: Callable[[Decimal], Decimal] | None = None) -> BarResult:
    """Return chosen independent branch; input position is never mutated.

    ``entry_pending`` is only for the fill bar: a branch starts managing after
    it first touches the entry limit. ``add_allowed`` must be a pure predicate;
    it sees the branch's accepted layers and must check current leverage/margin.
    Wallet effects must be applied from the *chosen* result only.
    ``quantity_quantizer`` optionally rounds additions down to an exchange step;
    it must be pure and never round upwards. Omit it for source backtest sizing.
    """
    if position.symbol != candle.symbol:
        raise ValueError("position symbol mismatch")
    state = deepcopy(position)
    state.last_open_ms = candle.open_time_ms
    common = BarResult(state, path="open")
    active_at_open = not entry_pending or state.side * (candle.open - state.layers[0].price) <= 0
    if active_at_open and _at_stop(state, candle.open):
        _exit(common, candle.open, state.stop_reason, candle)
        return common
    if gap:
        _exit(common, candle.open, "data_gap", candle)
        return common

    results = []
    for name, vertices in (("A", (candle.low, candle.high, candle.close)), ("B", (candle.high, candle.low, candle.close))):
        result = BarResult(deepcopy(state), path=name)
        active = active_at_open
        cursor = candle.open
        if active:
            if result.position.symbol not in MAJORS and result.position.best < D("0.03") and result.position.direction_return(cursor) <= D("-0.03"):
                result.position.rebound_active = True
                if result.position.reb_best is None:
                    result.position.reb_best = D("-0.03")
            _favorable(result, cursor, candle, add_allowed, quantity_quantizer)
        for endpoint in vertices:
            if not active:
                limit = result.position.layers[0].price
                if result.position.side * (endpoint - limit) <= 0:
                    active = True
                    cursor = limit
                else:
                    cursor = endpoint
                    continue
            _segment(result, cursor, endpoint, candle, add_allowed, quantity_quantizer)
            cursor = endpoint
            if result.exit is not None:
                break
        if not active:
            raise ValueError("entry_pending used for a candle without a limit touch")
        if result.exit is None:
            current = result.position
            if current.symbol in MAJORS and current.side == 1:
                if daily_atr is not None and decimal(daily_atr).is_finite() and candle.close < current.avg_price * (1 + current.best) - 4 * decimal(daily_atr):
                    _exit(result, candle.close, "chandelier", candle)
                elif candle.close_time_ms % HOUR == 0 and current.direction_return(candle.close) >= D("0.04"):
                    _tighten(current, ZERO, "hourly_breakeven")
            elif current.symbol not in MAJORS and candle.close_time_ms >= current.fill_time_ms + COOLDOWN:
                _exit(result, candle.close, "expiry_168h", candle)
        results.append(result)
    a, b = results
    if a.exit is not None and b.exit is not None:
        return min(results, key=lambda result: (result.position.direction_return(result.exit.price), result.path))
    if a.exit is not None:
        return a
    if b.exit is not None:
        return b
    return min(results, key=lambda result: (result.position.stop, result.position.best, result.path))
