"""Independent boundary checks for durable state and completed official candles."""
from decimal import Decimal as D

import pytest

from bitget_ai_trade.market import (
    BAR_MS, HOUR_MS, Bootstrapper, CandleCache, Instrument, MarketError, approved_instrument,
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
    with pytest.raises(RuntimeError):
        with store.transaction():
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
    monkeypatch.setattr(IndicatorState, "_signal", lambda self, candle: Signal(self.symbol, 1, candle.close_time_ms, candle.close, D("1000000")))
    runtime.warmup("SOLUSDT", [raw(t) for t in range(0, HOUR_MS, BAR_MS)])
    assert runtime.positions == {} and runtime.pending == {} and runtime.cooldown == {}
    assert runtime.wallet == D("10000")
    assert not any(e["kind"] == "PAPER_LIMIT_SUBMITTED" for e in store.events())


def test_shared_pending_reserves_margin_before_next_signal():
    store = SQLiteStore(":memory:")
    runtime = Runtime(store, replay=True)
    # Use the public contract converter, so test sizes also obey exchange precision.
    instrument = approved_instrument({"symbol": "SOLUSDT", "baseCoin": "SOL", "quoteCoin": "USDT",
        "symbolType": "perpetual", "isRwa": "NO", "symbolStatus": "normal", "offTime": "-1",
        "supportMarginCoins": ["USDT"], "priceEndStep": "1", "pricePlace": "2",
        "sizeMultiplier": ".001", "minTradeNum": ".001", "minTradeUSDT": "1", "maxLever": "10"})
    runtime.instruments["SOLUSDT"] = instrument
    runtime.tiers["SOLUSDT"] = [LeverageTier(10, D("100000"))]
    assert runtime.submit_signal(Signal("SOLUSDT", 1, 0, D(100), D("1000000")))
    assert runtime.used_margin() == D("100.4")


def test_position_checkpoint_survives_restart(tmp_path):
    path = tmp_path / "paper.db"
    store = SQLiteStore(path)
    runtime = Runtime(store, replay=True)
    signal = Signal("SOLUSDT", 1, 0, D(100), D("1000000"))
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
    runtime.positions["BTCUSDT"] = Position.open(initial, size_entry(initial, D(10000), D(0), runtime.tiers["BTCUSDT"]), 0)
    runtime.position_strategies["BTCUSDT"] = "V004精选"
    monkeypatch.setattr(IndicatorState, "_signal", lambda self, c: Signal(self.symbol, 1, c.close_time_ms, c.close, D(1000000)) if self.symbol == "SOLUSDT" else None)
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
    candle = Candle("SOLUSDT", 0, D(105), D(105), D(105), D(105), D(1000000))
    runtime.on_batch([candle], scan=False)
    assert len(runtime.positions["SOLUSDT"].layers) == 1
    assert runtime.wallet == D("95.4")
