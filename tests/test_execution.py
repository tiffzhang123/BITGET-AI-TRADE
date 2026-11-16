import base64
import hashlib
import hmac
from dataclasses import replace
from decimal import Decimal as D

import pytest

from bitget_ai_trade.exchange import (
    BitgetRestExchange,
    Credentials,
    HttpResponse,
    PaperExchange,
    sign_request,
)
from bitget_ai_trade.execution import (
    ExecutionBlocked,
    ExecutionCoordinator,
    HealthSnapshot,
    LiveReadiness,
    OrderIntent,
    RateLimited,
    UnknownOutcome,
    assert_live_ready,
)
from bitget_ai_trade.store import SQLiteStore


@pytest.fixture
def store(tmp_path):
    result = SQLiteStore(tmp_path / "test.db")
    yield result
    result.close()


def intent(**changes):
    return replace(OrderIntent("entry_1", "BTCUSDT", "buy", D(1), D(95), D(100)), **changes)


def healthy():
    return HealthSnapshot(0, 0, True)


def setup_paper(store, **kwargs):
    venue = PaperExchange(store, **kwargs)
    venue.set_price("BTCUSDT", D(100))
    return venue, ExecutionCoordinator(store, venue)


def fill_count(store):
    return store.conn.execute("SELECT count(*) FROM fills").fetchone()[0]


def test_paper_fills_are_real_state_changes_with_fees_and_protection(store):
    venue, coordinator = setup_paper(store)
    result = coordinator.submit_entry(intent(), healthy())
    assert result.status == "FILLED"
    assert venue.positions["BTCUSDT"] == D(1)
    assert venue.fees == D("0.0600")  # limit fills cannot slip beyond the limit
    state = store.get_intent("entry_1")
    assert state["status"] == "FILLED"
    assert state["protection_status"] == "PROTECTED"
    assert fill_count(store) == 1


def test_idempotency_and_fill_dedupe_survive_restart(store):
    _venue, coordinator = setup_paper(store)
    coordinator.submit_entry(intent(), healthy())
    recovered = PaperExchange(store)
    next_coordinator = ExecutionCoordinator(store, recovered)
    next_coordinator.submit_entry(intent(), healthy())
    assert recovered.positions["BTCUSDT"] == 1
    assert fill_count(store) == 1


def test_partial_fill_protected_and_residual_kept_until_six_bar_deadline(store):
    now = [1_000_000]
    venue = PaperExchange(store, fill_fraction=D("0.4"), clock_ms=lambda: now[0])
    venue.set_price("BTCUSDT", D(100))
    coordinator = ExecutionCoordinator(store, venue, clock_ms=lambda: now[0])
    result = coordinator.submit_entry(intent(), healthy())
    assert result.status == "PARTIALLY_FILLED"
    assert store.get_intent("entry_1")["protected_quantity"] == "0.4"
    assert store.get_intent("entry_1")["deadline_ms"] == 2_800_000
    now[0] = 2_799_999
    assert coordinator.reconcile("entry_1").status == "PARTIALLY_FILLED"
    now[0] += 1
    assert coordinator.reconcile("entry_1").status == "CANCELED"
    assert venue.positions["BTCUSDT"] == D("0.4")


def test_pending_limit_is_not_a_fill_and_fills_only_after_touch(store):
    venue, coordinator = setup_paper(store)
    venue.set_price("BTCUSDT", D(101))
    assert coordinator.submit_entry(intent(), healthy()).status == "NEW"
    assert fill_count(store) == 0
    venue.on_price("BTCUSDT", D(99))
    assert coordinator.reconcile("entry_1").status == "FILLED"
    assert fill_count(store) == 1


def test_timeout_after_acceptance_queries_without_resending_and_sticky_halts(store):
    class AcceptedThenTimeout(PaperExchange):
        calls = 0
        def place_entry(self, order):
            self.calls += 1
            super().place_entry(order)
            raise UnknownOutcome("socket lost after acceptance")
    venue = AcceptedThenTimeout(store)
    venue.set_price("BTCUSDT", D(100))
    coordinator = ExecutionCoordinator(store, venue)
    assert coordinator.submit_entry(intent(), healthy()).status == "FILLED"
    assert venue.calls == 1
    assert store.get_state("execution_halt")
    with pytest.raises(ExecutionBlocked):
        coordinator.submit_entry(intent(client_oid="entry_2"), healthy())
    assert venue.calls == 1


def test_not_found_after_timeout_never_authorizes_a_resend(store):
    class Lost(PaperExchange):
        calls = 0
        def place_entry(self, order):
            self.calls += 1
            raise TimeoutError()
    venue = Lost(store)
    coordinator = ExecutionCoordinator(store, venue)
    assert coordinator.submit_entry(intent(), healthy()) is None
    assert store.get_intent("entry_1")["status"] == "UNKNOWN"
    restarted = ExecutionCoordinator(store, venue)
    restarted.reconcile("entry_1")
    assert venue.calls == 1


def test_missing_native_stop_cancels_partial_then_reduce_only_flattens(store):
    class Unprotected(PaperExchange):
        def query_stop(self, stop_id, symbol):
            return None
    venue = Unprotected(store, fill_fraction=D("0.4"))
    venue.set_price("BTCUSDT", D(100))
    coordinator = ExecutionCoordinator(store, venue)
    with pytest.raises(ExecutionBlocked, match="native stop unconfirmed"):
        coordinator.submit_entry(intent(), healthy())
    assert venue.orders["entry_1"].status == "CANCELED"
    assert venue.positions["BTCUSDT"] == 0
    assert store.get_state("execution_halt")
    assert fill_count(store) == 2


def test_stop_gap_executes_at_market_with_adverse_slippage_and_no_reverse(store):
    venue, coordinator = setup_paper(store)
    coordinator.submit_entry(intent(), healthy())
    exits = venue.on_price("BTCUSDT", D(90))
    assert len(exits) == 1
    assert exits[0].fills[0].price == D("89.9820")
    coordinator.ingest_exit(exits[0])
    coordinator.ingest_exit(exits[0])
    assert fill_count(store) == 2
    assert venue.positions["BTCUSDT"] == 0
    coordinator.reconcile("entry_1")
    assert store.get_intent("entry_1")["position_status"] == "CLOSED"
    result = coordinator.exit_position("manual_exit", "BTCUSDT", "buy", D(10))
    assert result.filled_quantity == 0
    assert venue.positions["BTCUSDT"] == 0


def test_repeated_exit_reconciles_and_ingests_lost_ack_fill(store):
    class LostExit(PaperExchange):
        calls = 0
        def place_reduce_only_exit(self, *args):
            self.calls += 1
            super().place_reduce_only_exit(*args)
            raise UnknownOutcome("lost ack")
    venue = LostExit(store)
    venue.set_price("BTCUSDT", D(100))
    coordinator = ExecutionCoordinator(store, venue)
    coordinator.submit_entry(intent(), healthy())
    assert coordinator.exit_position("close_1", "BTCUSDT", "buy", D(1)) is None
    assert fill_count(store) == 1
    assert coordinator.exit_position("close_1", "BTCUSDT", "buy", D(1)).status == "FILLED"
    assert venue.calls == 1 and fill_count(store) == 2


@pytest.mark.parametrize("health", [HealthSnapshot(3001, 0, True), HealthSnapshot(-1, 0, True),
    HealthSnapshot(0, 1001, True), HealthSnapshot(0, 0, False), HealthSnapshot(0, 0, True, True),
    HealthSnapshot(0, 0, True, False, False)])
def test_bad_health_blocks_before_intent_or_venue_mutation(store, health):
    venue, coordinator = setup_paper(store)
    with pytest.raises(ExecutionBlocked):
        coordinator.submit_entry(intent(), health)
    assert store.get_intent("entry_1") is None and not venue.orders


def test_floats_and_nonfinite_values_rejected():
    with pytest.raises(ValueError):
        intent(quantity=0.1)
    with pytest.raises(ValueError):
        intent(quantity=D("NaN"))


def test_live_gate_requires_all_runtime_checks_and_acceptance_evidence(store):
    report = LiveReadiness(True, True, True, True, True, True, True, True, "")
    with pytest.raises(ExecutionBlocked, match="venue_acceptance_evidence"):
        assert_live_ready(report)
    assert_live_ready(report, environment="demo")
    assert_live_ready(replace(report, venue_acceptance_evidence="actual-session-probes"))
    with pytest.raises(ExecutionBlocked):
        ExecutionCoordinator(store, PaperExchange(), mode="live")
    with pytest.raises(ExecutionBlocked):
        ExecutionCoordinator(store, BitgetRestExchange())


def test_rest_hmac_matches_wire_query_and_credentials_not_repr():
    seen = []
    def transport(method, path, headers, body, timeout):
        seen.append((method, path, headers, body))
        if path == "/api/v2/public/time":
            return HttpResponse(200, {"code": "00000", "data": {"serverTime": "1000000"}})
        return HttpResponse(200, {"code": "00000", "data": []})
    creds = Credentials("key-value", "secret-value", "pass-value")
    assert "secret-value" not in repr(creds)
    rest = BitgetRestExchange(creds, transport=transport, clock_ms=lambda: 1_000_000)
    rest.sync_clock()
    rest.positions()
    method, path, headers, body = seen[-1]
    expected = base64.b64encode(hmac.new(b"secret-value", ("1000000" + method + path + body).encode(), hashlib.sha256).digest()).decode()
    assert headers["ACCESS-SIGN"] == expected
    assert sign_request("secret-value", "1000000", method, path, body) == expected


def test_rest_post_gate_prevents_transport_call():
    def forbidden(*args):
        raise AssertionError("live request sent")
    rest = BitgetRestExchange(transport=forbidden)
    with pytest.raises(ExecutionBlocked):
        rest.place_entry(intent())


def test_rest_429_circuit_blocks_followups_without_retry():
    calls = []
    def transport(*args):
        calls.append(args)
        return HttpResponse(429, {})
    rest = BitgetRestExchange(transport=transport, clock_ms=lambda: 1_000_000)
    with pytest.raises(RateLimited):
        rest.sync_clock()
    with pytest.raises(RateLimited):
        rest.sync_clock()
    assert len(calls) == 1


def test_rest_rejects_stale_clock_before_private_read():
    rest = BitgetRestExchange(Credentials("k", "s", "p"), transport=lambda *a: pytest.fail("network called"))
    with pytest.raises(ExecutionBlocked, match="clock"):
        rest.positions()


def test_cumulative_fill_regression_does_not_overwrite_durable_quantity(store):
    _venue, coordinator = setup_paper(store)
    snapshot = coordinator.submit_entry(intent(), healthy())
    with pytest.raises(UnknownOutcome, match="regressed"):
        coordinator._process(intent(), replace(snapshot, filled_quantity=D(0), fills=()))
    assert store.get_intent("entry_1")["filled_quantity"] == "1"
    assert fill_count(store) == 1 and store.get_state("execution_halt")


def test_growth_keeps_tighter_native_stop_and_dedupes_cumulative_snapshots(store):
    venue, coordinator = setup_paper(store, fill_fraction=D("0.4"))
    coordinator.submit_entry(intent(), healthy())
    stop_id = store.get_intent("entry_1")["stop_id"]
    venue.amend_stop(stop_id, "BTCUSDT", D(98), D("0.4"))
    venue.on_price("BTCUSDT", D(100))
    coordinator.reconcile("entry_1")
    coordinator.reconcile("entry_1")
    assert venue.query_stop(stop_id, "BTCUSDT").quantity == D("0.8")
    assert venue.query_stop(stop_id, "BTCUSDT").trigger_price == D(98)
    assert fill_count(store) == 2


def test_recovery_cannot_accept_weaker_stop_than_managed_trailing_level(store):
    venue, coordinator = setup_paper(store)
    coordinator.submit_entry(intent(), healthy())
    store.update_intent("entry_1", "FILLED", managed_stop_price="98")
    with pytest.raises(ExecutionBlocked, match="native stop unconfirmed"):
        coordinator.reconcile("entry_1")
    assert venue.positions["BTCUSDT"] == 0
    assert store.get_state("execution_halt")


def test_expired_intent_is_not_sent(store):
    venue, coordinator = setup_paper(store)
    with pytest.raises(ExecutionBlocked, match="expired"):
        coordinator.submit_entry(intent(deadline_ms=1), healthy())
    assert store.get_intent("entry_1") is None and not venue.orders


def test_exit_id_cannot_be_reused_for_another_quantity(store):
    _venue, coordinator = setup_paper(store)
    coordinator.submit_entry(intent(), healthy())
    coordinator.exit_position("exit", "BTCUSDT", "buy", D(1))
    with pytest.raises(ExecutionBlocked, match="different request"):
        coordinator.exit_position("exit", "BTCUSDT", "buy", D(2))
    assert fill_count(store) == 2


def test_demo_header_is_only_added_to_private_sandbox_requests():
    requests = []
    def transport(method, path, headers, body, timeout):
        requests.append((path, headers))
        return HttpResponse(200, {"code": "00000", "data": {"serverTime": "1000000"} if path.endswith("/time") else []})
    rest = BitgetRestExchange(Credentials("key", "secret", "pass"), sandbox=True, transport=transport, clock_ms=lambda: 1_000_000)
    rest.sync_clock()
    rest.accounts()
    assert "paptrading" not in requests[0][1]
    assert requests[1][1]["paptrading"] == "1"


def test_reduce_only_exit_bypasses_entry_readiness_but_not_session_authorization():
    calls = []
    def transport(method, path, headers, body, timeout):
        calls.append(path)
        if path.endswith("/place-order"):
            assert '"reduceOnly":"YES"' in body
        return HttpResponse(200, {"code": "00000", "data": None})
    rest = BitgetRestExchange(Credentials("k", "s", "p"), sandbox=True, trading_enabled=True, transport=transport, clock_ms=lambda: 1000)
    rest.clock_checked_ms = 1000
    rest.clock_offset_ms = 0
    with pytest.raises(UnknownOutcome):
        rest.place_reduce_only_exit("exit", "BTCUSDT", "sell", D(1))
    assert calls[0].endswith("place-order")
    with pytest.raises(ExecutionBlocked, match="LIVE_NOT_READY"):
        rest.place_entry(intent())


def test_native_stop_normalizes_long_and_requires_mark_market_loss_plan():
    row = {"orderId": "s", "symbol": "BTCUSDT", "holdSide": "long", "size": "1", "triggerPrice": "95", "planType": "loss_plan", "planStatus": "live", "triggerType": "mark_price", "executePrice": "0"}
    def transport(*args):
        return HttpResponse(200, {"code": "00000", "data": {"entrustedList": [row]}})
    rest = BitgetRestExchange(Credentials("k", "s", "p"), transport=transport, clock_ms=lambda: 1000)
    rest.clock_checked_ms = 1000
    rest.clock_offset_ms = 0
    assert rest.query_stop("s", "BTCUSDT").side == "buy"
    assert rest.query_stop("s", "BTCUSDT").active
    row["planStatus"] = "not_trigger"
    assert rest.query_stop("s", "BTCUSDT").active
    row["executePrice"] = "94"
    assert not rest.query_stop("s", "BTCUSDT").active


@pytest.mark.parametrize("details,known", [(None, False), ([], False),
    ([{"feeCoin": "BGB", "totalFee": "-0.1"}], False),
    ([{"feeCoin": "USDT", "totalFee": "0"}], True),
    ([{"feeCoin": "USDT", "totalFee": "-0.03"}], True)])
def test_unknown_fill_fees_are_explicit_without_losing_fill_for_protection(details, known):
    row = {"tradeId": "t", "orderId": "o", "symbol": "BTCUSDT", "side": "buy", "baseVolume": "1", "price": "100"}
    if details is not None:
        row["feeDetail"] = details
    rest = BitgetRestExchange(Credentials("k", "s", "p"), clock_ms=lambda: 1000,
        transport=lambda *a: HttpResponse(200, {"code": "00000", "data": {"fillList": [row]}}))
    rest.clock_checked_ms, rest.clock_offset_ms = 1000, 0
    fill, = rest.order_fills("c", "o", "BTCUSDT")
    assert fill.quantity == 1 and fill.fee_known is known
    assert fill.fee_details == tuple(details or [])
