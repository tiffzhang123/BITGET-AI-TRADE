"""Execute actual Nautilus engine events; never hit an exchange endpoint."""

import inspect
from decimal import Decimal as D

import pytest

from bitget_ai_trade.market import Instrument
from bitget_ai_trade.nautilus_bridge import NautilusUnavailable, replay
from bitget_ai_trade.strategy import Candle


@pytest.fixture
def recorder():
    pytest.importorskip("nautilus_trader")

    class Recorder:
        def __init__(self):
            self.instruments = {
                symbol: Instrument(symbol, symbol[:-4], D(".1"), D(".001"), D(".001"), D(5), 100)
                for symbol in ("BTCUSDT", "ETHUSDT")
            }
            self.received = []
            self.callbacks = []

        def on_candle(self, candle):
            self.received.append(candle)
            self.callbacks.append({frame.function for frame in inspect.stack()})

    return Recorder()


def candle(symbol="BTCUSDT", time=300_000, quote_volume=D("1234567.890123456789")):
    return Candle(symbol, time, D("100.1"), D("110.2"), D("90.3"), D("105.4"), quote_volume)


def test_real_engine_dispatches_global_order_and_keeps_quote_turnover(recorder, monkeypatch):
    import nautilus_trader.backtest.engine as module
    from nautilus_trader.model.enums import AccountType, OmsType

    actual_engine = module.BacktestEngine
    observed = {}

    class ObservedEngine:
        def __init__(self, *args, **kwargs):
            self.real = actual_engine(*args, **kwargs)

        def __getattr__(self, name):
            return getattr(self.real, name)

        def add_venue(self, **kwargs):
            observed["venue"] = kwargs
            self.real.add_venue(**kwargs)

        def add_data(self, bars, **kwargs):
            observed["bars"] = bars
            self.real.add_data(bars, **kwargs)

        def run(self):
            observed["run"] = True
            self.real.run()

        def dispose(self):
            observed["orders"] = self.real.cache.orders()
            observed["positions"] = self.real.cache.positions()
            self.real.dispose()

    monkeypatch.setattr(module, "BacktestEngine", ObservedEngine)
    source = [
        candle("ETHUSDT", 600_000),
        candle("BTCUSDT", 600_000, None),
        candle("ETHUSDT", 300_000, D("42.123456789012345678")),
        candle(),
    ]
    assert replay(source, recorder) == 4
    expected = sorted(source, key=lambda item: (item.close_time_ms, item.symbol))
    assert recorder.received == expected
    assert observed["run"]
    assert any("on_bar" in stack for stack in recorder.callbacks)
    assert "on_stop" in recorder.callbacks[-1]  # Last simultaneous group is flushed at engine stop.
    assert observed["venue"]["oms_type"] == OmsType.NETTING
    assert observed["venue"]["account_type"] == AccountType.MARGIN
    assert observed["venue"]["bar_execution"] is False
    assert observed["venue"]["trade_execution"] is False
    assert observed["orders"] == observed["positions"] == []
    for bar, original in zip(observed["bars"], expected, strict=True):
        assert bar.ts_event == bar.ts_init == original.close_time_ms * 1_000_000
        assert bar.volume.as_decimal() == 0  # Unknown base volume must not be filled with quote turnover.


def test_simultaneous_symbols_use_one_shared_account_batch(recorder):
    batches = []
    recorder.on_batch = lambda group: batches.append(group)
    source = [
        candle("ETHUSDT", 600_000),
        candle("BTCUSDT", 300_000),
        candle("ETHUSDT", 300_000),
        candle("BTCUSDT", 600_000),
    ]
    assert replay(source, recorder) == 4
    assert [[item.symbol for item in group] for group in batches] == [
        ["BTCUSDT", "ETHUSDT"],
        ["BTCUSDT", "ETHUSDT"],
    ]
    assert all(len({item.close_time_ms for item in group}) == 1 for group in batches)
    assert batches[0][0].close_time_ms < batches[1][0].close_time_ms
    assert recorder.received == []  # on_batch, rather than per-symbol future traversal, owns delivery.


def test_duplicate_or_missing_instrument_rejected_before_runtime_mutation(recorder):
    with pytest.raises(ValueError, match="重复"):
        replay([candle(), candle()], recorder)
    with pytest.raises(ValueError, match="元数据"):
        replay([candle("SOLUSDT")], recorder)
    assert recorder.received == []


@pytest.mark.parametrize("turnover", [D(-1), D("NaN"), D("Infinity")])
def test_invalid_turnover_does_not_reach_runtime(recorder, turnover):
    with pytest.raises(ValueError, match="quote volume"):
        replay([candle(quote_volume=turnover)], recorder)
    assert recorder.received == []


def test_runtime_callback_error_is_propagated_after_disposal(recorder):
    def fail(_):
        raise RuntimeError("runtime rejected bar")

    recorder.on_candle = fail
    with pytest.raises(RuntimeError, match="runtime rejected bar"):
        replay([candle()], recorder)


def test_no_events_does_not_change_runtime(recorder):
    assert replay([], recorder) == 0
    assert recorder.received == []


def test_missing_wheel_has_explicit_install_guidance(recorder, monkeypatch):
    import builtins

    original_import = builtins.__import__

    def blocked(name, *args, **kwargs):
        if name.startswith("nautilus_trader"):
            raise ImportError("simulated unavailable wheel")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", blocked)
    with pytest.raises(NautilusUnavailable, match="WSL2"):
        replay([candle()], recorder)
    assert recorder.received == []
