"""Paper lifecycle integration: version freeze, exact six-bar limits and recovery."""
from decimal import Decimal as D

from bitget_ai_trade.market import BAR_MS, Instrument
from bitget_ai_trade.runtime import Runtime
from bitget_ai_trade.store import SQLiteStore
from bitget_ai_trade.strategy import Candle, LeverageTier, Signal


def runtime(store=None):
    obj = Runtime(store or SQLiteStore(":memory:"), replay=True)
    obj.instruments["SOLUSDT"] = Instrument("SOLUSDT", "SOL", D(".01"), D(".001"), D(".001"), D(1), 10)
    obj.tiers["SOLUSDT"] = [LeverageTier(10,D(100000))]
    return obj


def candle(index, price):
    return Candle("SOLUSDT",index*BAR_MS,D(price),D(price),D(price),D(price),D(1000000))


def test_strategy_switch_freezes_pending_order_and_filled_position():
    app = runtime()
    assert app.submit_signal(Signal("SOLUSDT",1,BAR_MS,D(100),D(200)))
    original_qty = D(app.pending["SOLUSDT"]["sizing"]["quantity"])
    app.switch_strategy("V004精选")
    app.on_candle(candle(1,"100"))
    assert app.position_strategies["SOLUSDT"] == "V005"
    assert app.positions["SOLUSDT"].quantity == original_qty
    assert original_qty == D(".1")
    assert app.costs["fees"] == D(".004")


def test_sixth_bar_limit_touch_fills_and_seventh_is_too_late():
    app = runtime()
    assert app.submit_signal(Signal("SOLUSDT",1,0,D(100),D(1000000)))
    for index in range(5):
        app.on_candle(candle(index,"101"))
    assert app.pending and not app.cooldown
    app.on_candle(candle(5,"100"))
    assert app.positions["SOLUSDT"].fill_time_ms == 6*BAR_MS
    assert not app.pending and app.cooldown

    expired = runtime()
    expired.submit_signal(Signal("SOLUSDT",1,0,D(100),D(1000000)))
    for index in range(6):
        expired.on_candle(candle(index,"101"))
    expired.on_candle(candle(6,"100"))
    assert not expired.pending and not expired.positions and not expired.cooldown


def test_restart_recovers_wallet_position_and_frozen_version(tmp_path):
    db = tmp_path/"paper.db"
    app = runtime(SQLiteStore(db))
    app.submit_signal(Signal("SOLUSDT",1,0,D(100),D(1000000)))
    app.on_candle(candle(0,"100"))
    app.switch_strategy("V004精选")
    quantity, wallet = app.positions["SOLUSDT"].quantity, app.wallet
    app.store.close()
    resumed = runtime(SQLiteStore(db))
    assert resumed.positions["SOLUSDT"].quantity == quantity
    assert resumed.position_strategies["SOLUSDT"] == "V005"
    assert resumed.strategy == "V004精选" and resumed.wallet == wallet


def test_halt_cancels_pending_but_manages_existing_hard_stop():
    app = runtime()
    app.submit_signal(Signal("SOLUSDT",1,0,D(100),D(1000000)))
    app.on_candle(candle(0,"100"))
    app.halt()
    app.on_candle(candle(1,"96"))
    assert not app.positions
    assert any(e["kind"] == "PAPER_EXIT" for e in app.store.events())
    assert app.halted and app.costs["slippage"] > 0
