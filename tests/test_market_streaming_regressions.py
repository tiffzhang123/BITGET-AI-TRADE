"""Completed market data remains durable and contradictions remain visible."""
from decimal import Decimal as D

import pytest

from bitget_ai_trade.market import BAR_MS, CandleCache, MarketError
from bitget_ai_trade.runtime import Runtime
from bitget_ai_trade.store import SQLiteStore
from bitget_ai_trade.strategy import IndicatorState


def row(t, close="100"):
    return [t, "100", "110", "90", close, "1", "1000"]


def test_closed_bar_conflict_is_audited_and_original_retained():
    store = SQLiteStore(":memory:")
    cache = CandleCache(store)
    cache.put("SOLUSDT", [row(0)], BAR_MS)
    cache.put("SOLUSDT", [[0, "100.0", "110.0", "90", "100.00", "4", "1000.0"]], BAR_MS)
    assert len(cache.rows("SOLUSDT")) == 1
    with pytest.raises(MarketError, match="内容冲突"):
        cache.put("SOLUSDT", [row(0, "101")], BAR_MS)
    assert D(cache.rows("SOLUSDT")[0][4]) == D(100)
    assert store.events()[0]["kind"] == "CANDLE_CONTENT_CONFLICT"


def test_unclosed_bar_is_ignored_and_same_page_conflict_is_rejected():
    store = SQLiteStore(":memory:")
    cache = CandleCache(store)
    cache.put("SOLUSDT", [row(0)], BAR_MS-1)
    assert cache.rows("SOLUSDT") == []
    with pytest.raises(MarketError, match="内容冲突"):
        cache.put("SOLUSDT", [row(0), row(0, "101")], BAR_MS)
    assert cache.rows("SOLUSDT") == []


def test_paper_backfills_internal_gap_not_only_first_missing_bar():
    class Public:
        calls = []

        def latest(self, symbol):
            return [row(BAR_MS), row(3*BAR_MS)]

        def history(self, symbol, start, end):
            self.calls.append((start, end))
            return [row(t) for t in range(start, end, BAR_MS)]

    public = Public()
    runtime = Runtime(SQLiteStore(":memory:"), public=public, clock_ms=lambda: 4*BAR_MS)
    state = IndicatorState("SOLUSDT")
    state.last_open_ms = 0
    runtime.indicators["SOLUSDT"] = state
    candles = runtime.collect_symbol("SOLUSDT")
    assert [c.open_time_ms for c in candles] == [BAR_MS, 2*BAR_MS, 3*BAR_MS]
    assert public.calls == [(BAR_MS, 4*BAR_MS)]


def test_paper_failed_symbol_tiers_do_not_block_other_ready_symbols():
    from bitget_ai_trade.market import Instrument
    from bitget_ai_trade.strategy import LeverageTier, Signal

    runtime = Runtime(SQLiteStore(":memory:"))
    for symbol in ("SOLUSDT", "ETHUSDT"):
        runtime.instruments[symbol] = Instrument(symbol, symbol.removesuffix("USDT"), D(".01"), D(".001"), D(".001"), D(5), 10)
    runtime.ready_symbols.add("SOLUSDT")
    runtime.tiers["SOLUSDT"] = [LeverageTier(10, D(1000000))]
    assert runtime.diagnostics()["checks"]["tiers"]["state"] == "passed"
    assert not runtime.submit_signal(Signal("ETHUSDT", 1, runtime.clock_ms(), D(100), D(1000000)))
