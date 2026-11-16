"""Rule-level examples; indicators consume only chronologically closed bars."""
import json
from copy import deepcopy
from decimal import Decimal as D

import pytest

from bitget_ai_trade.strategy import (
    Candle, COOLDOWN, DAY, EXCLUDED_SYMBOLS, FIVE_MINUTES, HOUR,
    IndicatorState, LeverageTier, Position, Signal, choose_leverage,
    evaluate_bar, parkinson_gate, size_entry, slippage_cash, slippage_rate,
)


def bar(t, o="100", h="100.1", low="99.9", c="100", symbol="SOLUSDT", volume="2000000"):
    return Candle(symbol, t, D(o), D(h), D(low), D(c), D(volume) if volume is not None else None)


def position(symbol="SOLUSDT", side=1, fill=0, cap="0"):
    signal = Signal(symbol, side, fill, D(100), D(100000))
    sizing = size_entry(signal, D(10000), D(0), [LeverageTier(10, D(100000))], D(cap))
    return Position.open(signal, sizing, fill)


@pytest.fixture(scope="module")
def warmed():
    state = IndicatorState("SOLUSDT")
    for t in range(0, 2327 * HOUR, FIVE_MINUTES):
        assert state.update(bar(t)) is None
    return state


def test_warmup_exact_2327_and_current_hour_not_in_donchian(warmed):
    state = deepcopy(warmed)
    assert state.completed_hours == 2327
    assert len(state.parkinson) == 2160
    signal = state.update(bar(2327 * HOUR, h="102.1", c="102"))
    assert signal.side == 1
    assert signal.signal_time_ms == 2327 * HOUR + FIVE_MINUTES
    assert signal.price == 102
    assert state.completed_hours == 2327
    # If the current hour were in Donchian, its high would prevent this breakout.
    assert max(hour.high for hour in state.hours) == D("100.1")


def test_insufficient_history_never_signals(warmed):
    state = deepcopy(warmed)
    state.completed_hours = 2326
    assert state.update(bar(2327 * HOUR, h="102.1", c="102")) is None


def test_failed_structure_does_not_consume_hour_breakout(warmed):
    state = deepcopy(warmed)
    assert state.update(bar(2327 * HOUR, h="100.11", c="100.01")) is None
    signal = state.update(bar(2327 * HOUR + FIVE_MINUTES, o="100.01", h="102.1", c="102"))
    assert signal is not None


def test_btc_eth_confirm_only_at_completed_hour(warmed):
    for symbol in ("BTCUSDT", "ETHUSDT"):
        state = deepcopy(warmed)
        state.symbol = symbol
        start = 2327 * HOUR
        for index in range(12):
            signal = state.update(bar(start + index * FIVE_MINUTES, o="100" if index == 0 else "102", h="102.1", c="102", symbol=symbol))
            assert (signal is not None) == (index == 11)
        assert signal.signal_time_ms == start + HOUR
        assert state.completed_hours == 2328


def test_short_breakout_and_btc_named_alt_are_not_major(warmed):
    state = deepcopy(warmed)
    signal = state.update(bar(2327 * HOUR, h="100.1", low="97.9", c="98"))
    assert signal.side == -1
    state = deepcopy(warmed)
    state.symbol = "BTCUSDC"
    signal = state.update(bar(2327 * HOUR, h="102.1", c="102", symbol="BTCUSDC"))
    assert signal.side == 1


def test_signal_has_no_future_dependency(warmed):
    state = deepcopy(warmed)
    emitted = state.update(bar(2327 * HOUR, h="102.1", c="102"))
    frozen = (emitted.price, emitted.signal_time_ms, emitted.mean_quote_volume, emitted.parkinson_rank)
    state.update(bar(2327 * HOUR + FIVE_MINUTES, o="102", h="200", low="50", c="100", volume="999999999"))
    assert (emitted.price, emitted.signal_time_ms, emitted.mean_quote_volume, emitted.parkinson_rank) == frozen


@pytest.mark.parametrize(("rank", "allowed"), [(0, True), (432, True), (433, False), (1728, False), (1729, True), (2160, True)])
def test_parkinson_exact_rank_boundaries(rank, allowed):
    assert parkinson_gate(rank) is allowed


def test_gap_resets_all_hourly_and_daily_seeds(warmed):
    state = deepcopy(warmed)
    assert state.daily_atr is not None
    assert state.update(bar(2327 * HOUR + FIVE_MINUTES)) is None
    assert state.gap_detected
    assert state.completed_hours == 0
    assert state.hour_atr is None and state.daily_atr is None
    assert state.hour_seed == [] and state.day_seed == []
    assert not state.hours and not state.parkinson
    assert state.hour is None and state.day is None
    for index in range(2, 13):
        state.update(bar(2327 * HOUR + index * FIVE_MINUTES))
    assert state.hour.count == 1
    assert state.completed_hours == 0


def test_daily_atr_uses_complete_utc_days_first_day_seed_and_wilder():
    state = IndicatorState("SOLUSDT")
    for t in range(0, DAY - FIVE_MINUTES, FIVE_MINUTES):
        state.update(bar(t, h="101", low="99"))
    assert state.daily_atr is None
    state.update(bar(DAY - FIVE_MINUTES, h="101", low="99"))
    assert state.daily_atr == 2
    # New partial UTC day does not affect completed-day ATR.
    state.update(bar(DAY, h="150", low="50"))
    assert state.daily_atr == 2
    for t in range(DAY + FIVE_MINUTES, 2 * DAY, FIVE_MINUTES):
        state.update(bar(t))
    assert state.daily_atr == D(2) + (D(100) - 2) / 14


def test_hour_atr_fourteen_completed_tr_mean_then_wilder():
    state = IndicatorState("SOLUSDT")
    for t in range(0, 14 * HOUR - FIVE_MINUTES, FIVE_MINUTES):
        state.update(bar(t, h="101", low="99"))
    assert state.hour_atr is None
    state.update(bar(14 * HOUR - FIVE_MINUTES, h="101", low="99"))
    assert state.hour_atr == 2
    state.update(bar(14 * HOUR, h="110", low="90"))
    assert state.hour_atr == 2
    for index in range(1, 12):
        state.update(bar(14 * HOUR + index * FIVE_MINUTES))
    assert state.hour_atr == D(2) + (D(20) - 2) / 14


def test_state_roundtrip_replays_identically(warmed):
    state = deepcopy(warmed)
    state.update(bar(2327 * HOUR, h="102.1", c="102"))
    recovered = IndicatorState.load_state(json.loads(json.dumps(state.dump_state())))
    next_bar = bar(2327 * HOUR + FIVE_MINUTES, o="102", h="103", c="102.8")
    assert state.update(next_bar) == recovered.update(next_bar)
    assert state.dump_state() == recovered.dump_state()
    p = position()
    assert Position.load_state(json.loads(json.dumps(p.dump_state()))) == p


def test_quote_volume_mean_includes_signal_and_last_288_only():
    state = IndicatorState("SOLUSDT")
    for index in range(289):
        state.update(bar(index * FIVE_MINUTES, volume=str(index)))
    assert state.mean_quote_volume == D("144.5")
    state.update(bar(289 * FIVE_MINUTES, volume=None))
    assert state.mean_quote_volume is None


def test_sizing_only_difference_is_cap_and_leverage_is_chosen_before_cap():
    signal = Signal("LTCUSDT", 1, 0, D("44.14"), D("90145.6"))
    tiers = [LeverageTier(75, D(10000))]
    v4 = size_entry(signal, D("10103.26"), D(0), tiers, D(0))
    v5 = size_entry(signal, D("10103.26"), D(0), tiers, D("0.05"))
    assert v4.margin == D("101.0326")
    assert v4.notional == D("7577.4450")
    assert v5.notional == D("4507.280")
    assert v5.margin == v5.notional / 75
    assert v4.leverage == v5.leverage == 75
    assert not v4.capped and v5.capped
    # A cap cannot rescue an unavailable original-margin leverage tier.
    assert size_entry(signal, D(1000000), D(0), tiers, D("0.05")) is None


def test_leverage_no_fallback_and_precise_major_names():
    tiers = [LeverageTier(75, D(10000), 1), LeverageTier(50, D(100000), 2)]
    assert choose_leverage(D(100), tiers, "SOLUSDT") == 75
    assert choose_leverage(D(200), tiers, "SOLUSDT") == 50
    assert choose_leverage(D(100), [], "SOLUSDT") is None
    assert choose_leverage(D(100000), tiers, "SOLUSDT") is None
    assert choose_leverage(D(100), [LeverageTier(125, D(100000))], "BTCUSDT") == 100
    assert choose_leverage(D(100), [LeverageTier(125, D(100000))], "BTCUSDC") == 125


def test_margin_fee_boundary_and_zero_cap_rejection():
    signal = Signal("SOLUSDT", 1, 0, D(100), D(0))
    tiers = [LeverageTier(10, D(100000))]
    assert size_entry(signal, D(10000), D("9899.6"), tiers) is not None
    assert size_entry(signal, D(10000), D("9899.60001"), tiers) is None
    assert size_entry(signal, D(10000), D(0), tiers, D("0.05")) is None
    with pytest.raises(ValueError):
        size_entry(signal, D(10000), D(0), tiers, D("0.1"))


def test_fixed_100_audit_sizes_independently_but_uses_actual_equity():
    signal = Signal("SOLUSDT", 1, 0, D(100), D(1000000))
    tiers = [LeverageTier(10, D(100000))]
    compounded = size_entry(signal, D(20000), D(0), tiers)
    fixed = size_entry(signal, D(20000), D(0), tiers, fixed_margin=D(100))
    assert compounded.margin == 200
    assert fixed.planned_margin == fixed.margin == 100
    assert fixed.notional == 1000
    assert size_entry(signal, D(99), D(0), tiers, fixed_margin=D(100)) is None
    assert size_entry(signal, D(20000), D("19899.61"), tiers, fixed_margin=D(100)) is None
    assert size_entry(signal, D(20000), D("19899.6"), tiers, fixed_margin=D(100)) is not None


def test_fixed_100_audit_still_applies_v005_cap():
    signal = Signal("SOLUSDT", -1, 0, D(100), D(10000))
    fixed = size_entry(signal, D(20000), D(0), [LeverageTier(10, D(100000))], D("0.05"), fixed_margin=D(100))
    assert fixed.planned_margin == 100
    assert fixed.notional == 500
    assert fixed.margin == 50
    assert fixed.capped


@pytest.mark.parametrize("volume", [None, D(0), D("NaN"), D("Infinity"), D(-1)])
def test_invalid_execution_volume_has_two_percent_slippage(volume):
    assert slippage_rate(D(7500), volume) == D("0.02")


def test_slippage_document_example():
    assert slippage_rate(D(7500), D(2000000)) == D("0.0002875")
    assert slippage_cash(D(7500), D(2000000)) == D("2.1562500")


def test_hard_stop_and_open_gap_price_preserve_reason():
    p = position()
    result = evaluate_bar(p, bar(0, h="100", low="95", c="98"), add_allowed=lambda *_: False)
    assert result.exit.price == D("96.7")
    assert result.exit.reason == "hard_stop"
    assert p.stop == D("-0.033") and p.best == 0  # Caller state unchanged.
    result = evaluate_bar(p, bar(HOUR, o="95", h="99", low="94", c="98"), gap=True)
    assert result.exit.price == 95 and result.exit.reason == "hard_stop"
    result = evaluate_bar(p, bar(HOUR), gap=True)
    assert result.exit.price == 100 and result.exit.reason == "data_gap"


def test_rebound_minus_three_then_rebound_tightens_stop():
    p = position()
    p = evaluate_bar(p, bar(0, o="97", h="97", low="97", c="97"), add_allowed=lambda *_: False).position
    assert p.rebound_active
    p = evaluate_bar(p, bar(FIVE_MINUTES, o="98.8", h="98.8", low="98.8", c="98.8"), add_allowed=lambda *_: False).position
    assert p.stop == D("-0.015")
    result = evaluate_bar(p, bar(2 * FIVE_MINUTES, o="98.8", h="98.8", low="98", c="98.2"), add_allowed=lambda *_: False)
    assert result.exit.reason == "rebound_stop"
    assert result.exit.price == D("98.5")


@pytest.mark.parametrize(("high", "stop"), [("103", "0.021"), ("108", "0.064"), ("112", "0.0996"), ("116", "0.1392"), ("122", "0.198")])
def test_alt_trailing_thresholds_exact(high, stop):
    p = position()
    result = evaluate_bar(p, bar(0, o=high, h=high, low=high, c=high), add_allowed=lambda *_: False)
    assert result.exit is None
    assert result.position.stop == D(stop)


def test_first_add_preserves_tightened_stop_price_and_original_margin():
    p = position()
    result = evaluate_bar(p, bar(0, o="105", h="105", low="105", c="105"))
    assert result.exit is None
    assert len(result.additions) == 1
    assert result.position.layers[1].price == 105
    assert result.position.layers[1].margin == p.original_margin
    assert result.position.stop_price == pytest.approx(D("103.5"))
    assert result.position.avg_price == D(2000) / (D(10) + D(1000) / 105)
    assert result.position.best == pytest.approx(D("0.025"))
    assert result.additions[0].fee == D("0.4")
    assert result.additions[0].slippage > 0


def test_optional_exchange_quantity_step_rounds_down_before_average_and_costs():
    result = evaluate_bar(position(), bar(0, o="105", h="105", low="105", c="105"),
                          quantity_quantizer=lambda quantity: quantity.quantize(D("0.01"), rounding="ROUND_DOWN"))
    layer = result.position.layers[1]
    assert layer.quantity == D("9.52")
    assert layer.margin == D("99.96")
    assert result.additions[0].fee == D("999.60") * D("0.0004")
    assert result.position.stop_price == pytest.approx(D("103.5"))


def test_four_layers_exact_and_single_shared_exit():
    p = position()
    result = evaluate_bar(p, bar(0, o="114", h="114", low="114", c="114"))
    assert result.exit is None
    assert [layer.price for layer in result.position.layers] == [D(100), D(105), D("109.2"), D("113.568")]
    assert len(result.additions) == 3
    assert result.position.next_add_price is None
    next_bar = bar(FIVE_MINUTES, o="114", h="114", low="100", c="101")
    exited = evaluate_bar(result.position, next_bar)
    assert exited.exit.quantity == result.position.quantity
    assert exited.exit.price == result.position.stop_price


def test_rejected_add_is_not_retried_and_does_not_flatten():
    p = position()
    result = evaluate_bar(p, bar(0, o="105", h="105", low="105", c="105"), add_allowed=lambda *_: False)
    assert len(result.position.layers) == 1
    assert result.position.add_attempted
    assert result.exit is None
    later = evaluate_bar(result.position, bar(FIVE_MINUTES, o="105", h="106", low="105", c="106"))
    assert len(later.position.layers) == 1


def test_short_adds_use_95_then_96_percent():
    p = position(side=-1)
    result = evaluate_bar(p, bar(0, o="87", h="87", low="87", c="87"))
    assert result.exit is None
    assert [layer.price for layer in result.position.layers] == [D(100), D(95), D("91.2"), D("87.552")]


def test_expiry_anchors_actual_fill_close_and_excludes_majors():
    p = position(fill=6 * FIVE_MINUTES)
    before = bar(p.fill_time_ms + COOLDOWN - 2 * FIVE_MINUTES)
    assert evaluate_bar(p, before).exit is None
    at = bar(p.fill_time_ms + COOLDOWN - FIVE_MINUTES)
    assert evaluate_bar(p, at).exit.reason == "expiry_168h"
    major = position("BTCUSDT", fill=p.fill_time_ms)
    assert evaluate_bar(major, bar(at.open_time_ms, symbol="BTCUSDT")).exit is None


def test_major_long_no_alt_trailing_or_add_and_breakeven_only_on_hour_close():
    p = position("BTCUSDT")
    result = evaluate_bar(p, bar(0, h="105", low="100", c="104", symbol="BTCUSDT"))
    assert result.position.stop == D("-0.04")
    assert len(result.position.layers) == 1
    result = evaluate_bar(result.position, bar(HOUR - FIVE_MINUTES, o="104", h="105", low="104", c="104", symbol="BTCUSDT"))
    assert result.position.stop == 0 and result.exit is None
    result = evaluate_bar(result.position, bar(HOUR, o="104", h="104", low="99", c="101", symbol="BTCUSDT"))
    assert result.exit.price == 100 and result.exit.reason == "hourly_breakeven"


def test_chandelier_long_only_strict_close_condition():
    p = position("BTCUSDT")
    equality = evaluate_bar(p, bar(0, h="110", low="100", c="106", symbol="BTCUSDT"), daily_atr=D(1))
    assert equality.exit is None
    below = evaluate_bar(p, bar(0, h="110", low="100", c="105.9", symbol="BTCUSDT"), daily_atr=D(1))
    assert below.exit.reason == "chandelier" and below.exit.price == D("105.9")
    short = position("BTCUSDT", side=-1)
    result = evaluate_bar(short, bar(0, h="101", low="95", c="100", symbol="BTCUSDT"), daily_atr=D("0.001"))
    assert result.exit is None and result.position.stop == D("-0.04")


def test_major_short_only_trails_at_eight_percent():
    p = position("ETHUSDT", side=-1)
    result = evaluate_bar(p, bar(0, h="100", low="92", c="92", symbol="ETHUSDT"))
    assert result.position.stop == D("0.056")
    assert len(result.position.layers) == 1
    result = evaluate_bar(result.position, bar(FIVE_MINUTES, o="92", h="96", low="92", c="95", symbol="ETHUSDT"))
    assert result.exit.price == D("94.4")


def test_dual_path_chooses_one_exit_and_never_leaks_other_branch_adds():
    p = position()
    # A stops at 96.7 before seeing the high; B adds at 105 then exits higher.
    result = evaluate_bar(p, bar(0, h="106", low="96", c="101"))
    assert result.path == "A"
    assert result.exit.price == D("96.7")
    assert result.additions == []
    assert len(result.position.layers) == len(p.layers) == 1


def test_dual_path_exact_tie_prefers_a_and_is_repeatable():
    p = position("BTCUSDT")
    candle = bar(0, symbol="BTCUSDT")
    a = evaluate_bar(p, candle)
    b = evaluate_bar(p, candle)
    assert a.path == "A"
    assert a == b


def test_fill_bar_excludes_prices_visited_before_limit_touch():
    p = position()
    # Opening > limit: B visits 105 before entry; entry occurs on descent.
    # A enters at 100 then visits 105 and adds; B's early 105 cannot add.
    result = evaluate_bar(p, bar(0, o="102", h="105", low="99", c="104"), entry_pending=True)
    assert result.path == "A"
    assert result.exit is None
    assert len(result.additions) == 1
    # No branch may add at the 105 visited before it entered: B has no layers.
    # An early historical low below a later SELL limit must also be ignored.
    short = position(side=-1)
    result = evaluate_bar(short, bar(0, o="98", h="101", low="95", c="96"), entry_pending=True)
    assert len(result.position.layers) <= 2


def test_excluded_universe_and_bad_bar_inputs():
    assert len(EXCLUDED_SYMBOLS) == 28
    with pytest.raises(ValueError):
        bar(1)
    with pytest.raises(ValueError):
        bar(0, h="90")
    state = IndicatorState("SOLUSDT")
    state.update(bar(0))
    with pytest.raises(ValueError):
        state.update(bar(0))
