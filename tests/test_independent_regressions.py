"""Independent boundary checks for durable state and completed official candles."""

from decimal import Decimal as D

import pytest

from bitget_ai_trade.market import (
    BAR_MS,
    HOUR_MS,
    Bootstrapper,
    CandleCache,
    Instrument,
    MarketError,
    approved_instrument,
)
from bitget_ai_trade.runtime import Runtime
from bitget_ai_trade.store import SQLiteStore
from bitget_ai_trade.strategy import Candle, IndicatorState, LeverageTier, Position, Signal, size_entry


def raw(t, close="100", quote="1000000"):
    return [str(t), close, close, close, close, "99", quote]


def instrument(symbol):
    return Instrument(symbol, symbol[:-4], D(".01"), D(".001"), D(".001"), D(1), 10)


def test_checkpoint_and_journal_roll_back_together():
    store = SQLiteStore(":memory:")
    with pytest.raises(RuntimeError), store.transaction():
        store.checkpoint({"wallet": "999"}, "WOULD_COMMIT")
        raise RuntimeError("simulated failed bar")
    assert store.get_state("runtime") is None
    assert not any(x["kind"] == "WOULD_COMMIT" for x in store.events())


def test_durable_fill_idempotency_and_conflicting_payload():
    store = SQLiteStore(":memory:")
    fill = {"fill_id": "1", "client_oid": "entry", "symbol": "SOLUSDT", "quantity": "2", "ts_ms": 0}
    assert store.add_fill(fill)
    assert not store.add_fill(fill)
    with pytest.raises(ValueError, match="conflicting"):
        store.add_fill({**fill, "quantity": "3"})
    assert store.conn.execute("SELECT COUNT(*) FROM fills").fetchone()[0] == 1
    # Same exchange trade identifier can legitimately occur in another symbol.
    assert store.add_fill({**fill, "symbol": "BTCUSDT"})


def test_cache_accepts_quote_volume_and_only_completed_candles():
    cache = CandleCache(SQLiteStore(":memory:"))
    cache.put("SOLUSDT", [raw(0, quote="7"), raw(BAR_MS, quote="8")], BAR_MS + 1)
    assert cache.rows("SOLUSDT") == [[0, "100", "100", "100", "100", "7"]]
    cache.put("SOLUSDT", [raw(BAR_MS, quote="8")], 2 * BAR_MS)
    assert cache.rows("SOLUSDT")[-1][-1] == "8"


@pytest.mark.parametrize("row", [raw(1), raw(0, close="NaN"), raw(0, quote="-1"), raw(0)[:6]])
def test_cache_rejects_bad_official_candles(row):
    cache = CandleCache(SQLiteStore(":memory:"))
    with pytest.raises(MarketError):
        cache.put("SOLUSDT", [row], 2 * BAR_MS)
    assert cache.rows("SOLUSDT") == []


class CachedOnlyPublic:
    def __init__(self):
        self.calls = []

    def history(self, symbol, start, end, limit):
        self.calls.append((start, end))
        return []


def test_bootstrap_ready_requires_2327_contiguous_completed_hours():
    store = SQLiteStore(":memory:")
    cache = CandleCache(store)
    end = 2327 * HOUR_MS
    cache.put("SOLUSDT", [raw(t) for t in range(0, end, BAR_MS)], end)
    source = CachedOnlyPublic()
    result = Bootstrapper(source, cache).run("SOLUSDT", server_ms=end, days=97)
    assert result.ready and result.completed_hours == 2327
    assert all(right <= 0 for _, right in source.calls)  # only the prelisting hour may be fetched
    # A single internal hole invalidates the continuous suffix and readiness.
    with store.transaction():
        store.conn.execute("DELETE FROM candles WHERE symbol=? AND t=?", ("SOLUSDT", 100 * HOUR_MS))
    result = Bootstrapper(source, cache).run("SOLUSDT", server_ms=end, days=97)
    assert not result.ready
    assert result.completed_hours < 2327


def test_warmup_ignores_historical_signals(monkeypatch):
    store = SQLiteStore(":memory:")
    runtime = Runtime(store, replay=True)
    monkeypatch.setattr(
        IndicatorState,
        "_signal",
        lambda self, candle: Signal(self.symbol, 1, candle.close_time_ms, candle.close, D(1000000)),
    )
    runtime.warmup("SOLUSDT", [raw(t) for t in range(0, HOUR_MS, BAR_MS)])
    assert runtime.positions == {} and runtime.pending == {} and runtime.cooldown == {}
    assert runtime.wallet == D(10000)
    assert not any(e["kind"] == "PAPER_LIMIT_SUBMITTED" for e in store.events())


def test_shared_pending_reserves_margin_before_next_signal():
    store = SQLiteStore(":memory:")
    runtime = Runtime(store, replay=True)
    # Use the public contract converter, so test sizes also obey exchange precision.
    instrument = approved_instrument(
        {
            "symbol": "SOLUSDT",
            "baseCoin": "SOL",
            "quoteCoin": "USDT",
            "symbolType": "perpetual",
            "isRwa": "NO",
            "symbolStatus": "normal",
            "offTime": "-1",
            "supportMarginCoins": ["USDT"],
            "priceEndStep": "1",
            "pricePlace": "2",
            "sizeMultiplier": ".001",
            "minTradeNum": ".001",
            "minTradeUSDT": "1",
            "maxLever": "10",
        }
    )
    runtime.instruments["SOLUSDT"] = instrument
    runtime.tiers["SOLUSDT"] = [LeverageTier(10, D(100000))]
    assert runtime.submit_signal(Signal("SOLUSDT", 1, 0, D(100), D(1000000)))
    assert runtime.used_margin() == D("100.4")


def test_position_checkpoint_survives_restart(tmp_path):
    path = tmp_path / "paper.db"
    store = SQLiteStore(path)
    runtime = Runtime(store, replay=True)
    signal = Signal("SOLUSDT", 1, 0, D(100), D(1000000))
    sizing = size_entry(signal, D(10000), D(0), [LeverageTier(10, D(100000))])
    runtime.instruments["SOLUSDT"] = instrument("SOLUSDT")
    runtime.positions["SOLUSDT"] = Position.open(signal, sizing, 0)
    runtime.position_strategies["SOLUSDT"] = "V005"
    runtime.indicators["SOLUSDT"] = IndicatorState("SOLUSDT")
    runtime.on_candle(Candle("SOLUSDT", 0, D(100), D(100), D(100), D(100), D(1000000)), scan=False)
    runtime.halt()
    before = runtime.positions["SOLUSDT"].dump_state()
    store.close()
    reopened = SQLiteStore(path)
    recovered = Runtime(reopened, replay=True)
    assert recovered.halted
    assert recovered.positions["SOLUSDT"].dump_state() == before
    assert recovered.wallet == runtime.wallet
    recovered.instruments["SOLUSDT"] = instrument("SOLUSDT")
    recovered.warmup("SOLUSDT", [raw(0), raw(BAR_MS)])
    recovered.on_batch(recovered._recovery_bars, scan=False)
    assert recovered.positions["SOLUSDT"].last_open_ms == BAR_MS
    assert recovered.pending == {}


def test_batch_does_not_size_past_signal_with_future_symbol_pnl(monkeypatch):
    store = SQLiteStore(":memory:")
    runtime = Runtime(store, replay=True, strategy="V004精选")
    for symbol in ("BTCUSDT", "SOLUSDT"):
        runtime.instruments[symbol] = instrument(symbol)
        runtime.tiers[symbol] = [LeverageTier(10, D(100000))]
    initial = Signal("BTCUSDT", 1, 0, D(100), D(1000000))
    runtime.positions["BTCUSDT"] = Position.open(
        initial, size_entry(initial, D(10000), D(0), runtime.tiers["BTCUSDT"]), 0
    )
    runtime.position_strategies["BTCUSDT"] = "V004精选"
    monkeypatch.setattr(
        IndicatorState,
        "_signal",
        lambda self, c: (
            Signal(self.symbol, 1, c.close_time_ms, c.close, D(1000000)) if self.symbol == "SOLUSDT" else None
        ),
    )
    candles = [
        Candle("BTCUSDT", 0, D(100), D(110), D(100), D(110), D(1000000)),
        Candle("BTCUSDT", BAR_MS, D(110), D(120), D(110), D(120), D(1000000)),
        Candle("SOLUSDT", 0, D(100), D(100), D(100), D(100), D(1000000)),
        Candle("SOLUSDT", BAR_MS, D(100), D(100), D(100), D(100), D(1000000)),
    ]
    runtime.on_batch(candles)
    submitted = [e for e in store.events() if e["kind"] == "PAPER_LIMIT_SUBMITTED"]
    assert D(submitted[0]["payload"]["sizing"]["planned_margin"]) == D(101)
    assert [point["time"] for point in runtime.equity_curve] == [BAR_MS, 2 * BAR_MS]


def test_same_bar_funding_debit_precedes_add_margin_decision():
    store = SQLiteStore(":memory:")
    runtime = Runtime(store, replay=True, initial_wallet=D("200.4"))
    runtime.instruments["SOLUSDT"] = instrument("SOLUSDT")
    runtime.tiers["SOLUSDT"] = [LeverageTier(10, D(100000))]
    signal = Signal("SOLUSDT", 1, 0, D(100), D(1000000))
    sizing = size_entry(signal, D(10000), D(0), runtime.tiers["SOLUSDT"])
    runtime.positions["SOLUSDT"] = Position.open(signal, sizing, 0)
    runtime.position_strategies["SOLUSDT"] = "V005"
    runtime.funding_rates["SOLUSDT"] = [{"fundingTime": BAR_MS, "fundingRate": ".1"}]
    before_settlement = Candle("SOLUSDT", 0, D(100), D(100), D(100), D(100), D(1000000))
    runtime.on_batch([before_settlement], scan=False)
    assert runtime.wallet == D("200.4")  # t=300000 belongs to the next bar.
    candle = Candle("SOLUSDT", BAR_MS, D(105), D(105), D(105), D(105), D(1000000))
    runtime.on_batch([candle], scan=False)
    assert len(runtime.positions["SOLUSDT"].layers) == 1
    assert runtime.wallet == D("95.4")


def test_live_expiry_waits_for_five_minute_close(monkeypatch):
    from bitget_ai_trade.exchange import Credentials
    from bitget_ai_trade.live_runtime import LiveRuntime
    from bitget_ai_trade.strategy import COOLDOWN

    class FakeExchange:
        is_paper = False
        sandbox = True

    fill_time = 1000
    now = fill_time + COOLDOWN + 100
    runtime = LiveRuntime(
        SQLiteStore(":memory:"),
        credentials=Credentials("demo-key", "demo-secret", "demo-pass"),
        exchange=FakeExchange(),
        clock_ms=lambda: now,
    )
    signal = Signal("SOLUSDT", 1, fill_time, D(100), D(1000000))
    sizing = size_entry(signal, D(10000), D(0), [LeverageTier(10, D(100000))])
    runtime.positions["SOLUSDT"] = Position.open(signal, sizing, fill_time)
    runtime.position_strategies["SOLUSDT"] = "V005"
    exits = []
    monkeypatch.setattr(runtime, "_exit", lambda p, reason, timestamp: exits.append((reason, timestamp)))
    runtime.on_tick("SOLUSDT", D(100), now)
    assert exits == [], "168-hour expiry is a five-minute close rule"
    open_time = (now // BAR_MS) * BAR_MS
    runtime.on_candle(Candle("SOLUSDT", open_time, D(100), D(100), D(100), D(100), D(1000000)), scan=True)
    assert len(exits) == 1 and exits[0][0] == "expiry_168h"


def test_live_trailing_stop_is_amended_at_venue():
    from dataclasses import replace

    from bitget_ai_trade.exchange import Credentials
    from bitget_ai_trade.execution import StopConfirmation
    from bitget_ai_trade.live_runtime import LiveRuntime

    class FakeExchange:
        is_paper = False
        sandbox = True

        def __init__(self):
            self.stop = StopConfirmation("native-1", "SOLUSDT", "buy", D(10), D("96.7"), True)

        def query_stop(self, stop_id, symbol):
            return self.stop

        def amend_stop(self, stop_id, symbol, trigger_price, quantity):
            self.stop = replace(self.stop, trigger_price=trigger_price, quantity=quantity)
            return self.stop

    store = SQLiteStore(":memory:")
    exchange = FakeExchange()
    runtime = LiveRuntime(
        store,
        credentials=Credentials("demo-key", "demo-secret", "demo-pass"),
        exchange=exchange,
        clock_ms=lambda: 1000,
    )
    signal = Signal("SOLUSDT", 1, 0, D(100), D(1000000))
    sizing = size_entry(signal, D(10000), D(0), [LeverageTier(10, D(100000))])
    runtime.positions["SOLUSDT"] = Position.open(signal, sizing, 0)
    runtime.position_strategies["SOLUSDT"] = "V005"
    runtime.instruments["SOLUSDT"] = instrument("SOLUSDT")
    runtime.position_intents["SOLUSDT"] = ["entry-1"]
    store.save_intent(
        {
            "client_oid": "entry-1",
            "symbol": "SOLUSDT",
            "side": "buy",
            "quantity": "10",
            "stop_price": "96.7",
            "reference_price": "100",
            "status": "FILLED",
            "stop_id": "native-1",
        }
    )
    runtime.on_tick("SOLUSDT", D(103), 1000)
    assert runtime.positions["SOLUSDT"].stop_price == D("102.1")
    assert exchange.stop.trigger_price == D("102.1"), "trailing protection must survive a stopped process"


def test_batch_debits_all_symbols_funding_before_any_add():
    from bitget_ai_trade.strategy import Layer

    runtime = Runtime(SQLiteStore(":memory:"), replay=True, initial_wallet=D("201.4"))
    for symbol in ("ADAUSDT", "SOLUSDT"):
        runtime.instruments[symbol] = instrument(symbol)
        runtime.tiers[symbol] = [LeverageTier(10, D(100000))]
        signal = Signal(symbol, 1, 0, D(100), D(1000000))
        sizing = size_entry(signal, D(10000), D(0), runtime.tiers[symbol])
        runtime.positions[symbol] = Position.open(signal, sizing, 0)
        runtime.position_strategies[symbol] = "V005"
    runtime.positions["SOLUSDT"].layers = [Layer(D(100), D(".1"), D(1), 0)]
    runtime.positions["SOLUSDT"].original_margin = D(1)
    runtime.funding_rates["SOLUSDT"] = [{"fundingTime": BAR_MS, "fundingRate": "10"}]
    candles = [
        Candle(symbol, BAR_MS, price, price, price, price, D(1000000))
        for symbol, price in (("ADAUSDT", D(105)), ("SOLUSDT", D(100)))
    ]
    runtime.on_batch(candles, scan=False)
    assert len(runtime.positions["ADAUSDT"].layers) == 1
    assert runtime.wallet == D("101.4")


def test_published_late_funding_is_booked_or_reported_unknown():
    class DelayedFundingPublic:
        def get(self, path, params):
            return [{"fundingTime": BAR_MS, "fundingRate": ".001"}, {"fundingTime": 0, "fundingRate": ".001"}]

    runtime = Runtime(
        SQLiteStore(":memory:"), replay=True, public=DelayedFundingPublic(), clock_ms=lambda: 3 * BAR_MS
    )
    signal = Signal("SOLUSDT", 1, 0, D(100), D(1000000))
    sizing = size_entry(signal, D(10000), D(0), [LeverageTier(10, D(100000))])
    runtime.positions["SOLUSDT"] = Position.open(signal, sizing, 0)
    runtime.position_strategies["SOLUSDT"] = "V005"
    runtime.instruments["SOLUSDT"] = instrument("SOLUSDT")
    # Process the settlement bar before its history-rate record is published.
    runtime.on_batch(
        [Candle("SOLUSDT", t, D(100), D(100), D(100), D(100), D(1000000)) for t in (0, BAR_MS)], scan=False
    )
    runtime._refresh_funding(["SOLUSDT"])
    costs = runtime.snapshot().get("costs", {})
    assert runtime.wallet == D(9999) or costs.get("known") is False, (
        "late rate publication must not permanently report a missing funding payment as zero"
    )


def test_recovered_live_fill_uses_exchange_time_for_expiry_and_cooldown():
    from dataclasses import asdict

    from bitget_ai_trade.exchange import Credentials
    from bitget_ai_trade.execution import Fill, OrderSnapshot
    from bitget_ai_trade.live_runtime import LiveRuntime
    from bitget_ai_trade.store import clean
    from bitget_ai_trade.strategy import COOLDOWN

    class FakeExchange:
        is_paper = False
        sandbox = True

    runtime = LiveRuntime(
        SQLiteStore(":memory:"),
        credentials=Credentials("demo-key", "demo-secret", "demo-pass"),
        exchange=FakeExchange(),
        clock_ms=lambda: 3 * 86400000,
    )
    signal = Signal("SOLUSDT", 1, 10000, D(100), D(1000000))
    sizing = size_entry(signal, D(10000), D(0), [LeverageTier(10, D(100000))])
    runtime.pending["entry-1"] = {
        "signal": clean(asdict(signal)),
        "sizing": clean(asdict(sizing)),
        "strategy": "V005",
        "layer": 0,
    }
    fill_time = 12345
    fill = Fill("fill-1", "entry-1", "order-1", "SOLUSDT", "buy", D(10), D(100), ts_ms=fill_time)
    runtime._apply_snapshot(OrderSnapshot("entry-1", "order-1", "FILLED", D(10), (fill,)))
    assert runtime.positions["SOLUSDT"].fill_time_ms == fill_time
    assert runtime.positions["SOLUSDT"].layers[0].opened_at_ms == fill_time
    assert runtime.cooldown["SOLUSDT:1"] == fill_time + COOLDOWN
