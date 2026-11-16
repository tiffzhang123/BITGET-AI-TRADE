"""Real Nautilus bar-event replay; the runtime alone owns fills and accounting.

No Nautilus order is submitted and its OHLC matching is disabled. This is a
research event adapter, not a Bitget live execution adapter.
"""

from __future__ import annotations

from collections.abc import Iterable
from decimal import Decimal
from typing import Any

from .strategy import Candle


class NautilusUnavailable(RuntimeError):
    """The optional Nautilus wheel is missing or cannot be loaded."""


def replay(candles: Iterable[Candle], runtime: Any) -> int:
    """Replay completed 5-minute bars via BacktestEngine -> Strategy.on_bar.

    Events are sorted globally by close time and then symbol. Equal-time events
    are delivered as one runtime.on_batch when available, so shared-account
    marking, exits and signals can use the same cross-symbol decision boundary.
    Returns the number of runtime-delivered bars. Input duplicates are errors.
    """
    try:
        from nautilus_trader.backtest.engine import BacktestEngine
        from nautilus_trader.config import BacktestEngineConfig, LoggingConfig, StrategyConfig
        from nautilus_trader.model.data import Bar, BarType
        from nautilus_trader.model.enums import AccountType, OmsType
        from nautilus_trader.model.identifiers import InstrumentId, Symbol, Venue
        from nautilus_trader.model.instruments import CryptoPerpetual
        from nautilus_trader.model.objects import Currency, Money, Price, Quantity
        from nautilus_trader.trading.strategy import Strategy
    except (ImportError, OSError) as exc:
        raise NautilusUnavailable(
            'Nautilus 未安装或本机 wheel 无法加载；安装 pip install -e ".[nautilus]"。'
            "Windows 无匹配 wheel 时请使用 WSL2 或 Linux Docker，不能静默退回其他引擎。"
        ) from exc

    ordered = sorted(candles, key=lambda candle: (candle.close_time_ms, candle.symbol))
    if not ordered:
        return 0
    symbols = sorted({candle.symbol for candle in ordered})
    missing = set(symbols) - set(runtime.instruments)
    if missing:
        raise ValueError("Nautilus 缺少已验证合约元数据：" + ", ".join(sorted(missing)))

    # Quote turnover is NOT Bar.volume, which normally denotes base quantity.
    # The source Candle has no base-volume field, so Bar.volume is explicitly 0.
    quote_volumes: dict[tuple[str, int], Decimal | None] = {}
    open_times: dict[tuple[str, int], int] = {}
    bar_types = {symbol: BarType.from_str(f"{symbol}.BITGET-5-MINUTE-LAST-EXTERNAL") for symbol in symbols}
    bars = []
    for candle in ordered:
        if candle.open_time_ms < 0:
            raise ValueError("Nautilus 时间戳不能早于 Unix epoch")
        timestamp = candle.close_time_ms * 1_000_000
        key = (candle.symbol, timestamp)
        if key in open_times:
            raise ValueError(f"重复 K 线：{candle.symbol} {candle.open_time_ms}")
        if candle.quote_volume is not None and (
            not candle.quote_volume.is_finite() or candle.quote_volume < 0
        ):
            raise ValueError("quote volume 必须为非负有限值或 None")
        quote_volumes[key] = candle.quote_volume
        open_times[key] = candle.open_time_ms
        bars.append(
            Bar(
                bar_type=bar_types[candle.symbol],
                open=Price.from_str(format(candle.open, "f")),
                high=Price.from_str(format(candle.high, "f")),
                low=Price.from_str(format(candle.low, "f")),
                close=Price.from_str(format(candle.close, "f")),
                volume=Quantity.from_int(0),
                ts_event=timestamp,
                ts_init=timestamp,
            )
        )

    class RuntimeBarStrategy(Strategy):
        def __init__(self):
            super().__init__(
                StrategyConfig(strategy_id="BITGET-BRIDGE", log_events=False, log_commands=False)
            )
            self.delivered = 0
            self.failure: Exception | None = None
            self.pending: list[Candle] = []

        def on_start(self):
            for bar_type in bar_types.values():
                self.subscribe_bars(bar_type)

        def flush(self):
            if not self.pending or self.failure is not None:
                return
            group, self.pending = self.pending, []
            try:
                batch = getattr(runtime, "on_batch", None)
                if callable(batch):
                    batch(group)
                    self.delivered += len(group)
                else:
                    for candle in group:
                        runtime.on_candle(candle)
                        self.delivered += 1
            except Exception as exc:  # noqa: BLE001 -- preserve callback errors across engine shutdown
                self.failure = exc

        def on_bar(self, bar):
            if self.failure is not None:
                return
            symbol = bar.bar_type.instrument_id.symbol.value
            key = (symbol, bar.ts_event)
            candle = Candle(
                symbol,
                open_times[key],
                bar.open.as_decimal(),
                bar.high.as_decimal(),
                bar.low.as_decimal(),
                bar.close.as_decimal(),
                quote_volumes[key],
            )
            if self.pending and self.pending[0].close_time_ms != candle.close_time_ms:
                self.flush()
            if self.failure is None:
                self.pending.append(candle)

        def on_stop(self):
            self.flush()

    engine = BacktestEngine(
        config=BacktestEngineConfig(
            logging=LoggingConfig(bypass_logging=True),
            run_analysis=False,
        )
    )
    bridge = RuntimeBarStrategy()
    try:
        usdt = Currency.from_str("USDT")
        engine.add_venue(
            venue=Venue("BITGET"),
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            starting_balances=[Money(0, usdt)],
            base_currency=usdt,
            default_leverage=Decimal(1),
            bar_execution=False,
            trade_execution=False,
            frozen_account=True,
        )
        for symbol in symbols:
            meta = runtime.instruments[symbol]
            price_precision = max(0, -meta.price_step.normalize().as_tuple().exponent)
            size_precision = max(0, -meta.quantity_step.normalize().as_tuple().exponent)
            engine.add_instrument(
                CryptoPerpetual(
                    instrument_id=InstrumentId.from_str(f"{symbol}.BITGET"),
                    raw_symbol=Symbol(symbol),
                    base_currency=Currency.from_str(meta.base),
                    quote_currency=usdt,
                    settlement_currency=usdt,
                    is_inverse=False,
                    price_precision=price_precision,
                    size_precision=size_precision,
                    price_increment=Price(meta.price_step, price_precision),
                    size_increment=Quantity(meta.quantity_step, size_precision),
                    min_quantity=Quantity(meta.min_quantity, size_precision),
                    min_notional=Money(meta.min_notional, usdt),
                    ts_event=0,
                    ts_init=0,
                    info={"synthetic": True, "source": "runtime.instruments"},
                )
            )
        engine.add_strategy(bridge)
        engine.add_data(bars, sort=True)
        engine.run()
        if bridge.failure is not None:
            raise bridge.failure
        if bridge.delivered != len(ordered):
            raise RuntimeError(f"Nautilus 事件投递不完整：{bridge.delivered}/{len(ordered)}")
        return bridge.delivered
    finally:
        engine.dispose()
