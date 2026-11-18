"""Exchange-runtime failure tests. No test sends a request to Bitget."""
import base64
import hashlib
import hmac
import json
from collections import deque
from decimal import Decimal as D
from decimal import InvalidOperation

import pytest

from bitget_ai_trade.exchange import BitgetRestExchange, Credentials, HttpResponse, PaperExchange
from bitget_ai_trade.execution import ExecutionBlocked, UnknownOutcome, assert_live_ready
from bitget_ai_trade.live_runtime import BitgetWebSocket, LiveRuntime, websocket_login
from bitget_ai_trade.market import Instrument
from bitget_ai_trade.store import SQLiteStore
from bitget_ai_trade.strategy import Candle, IndicatorState, LeverageTier, Signal

CREDS = Credentials("test-key", "test-secret", "test-pass")


class Clock:
    def __init__(self):
        self.now = 100 * 86_400_000

    def __call__(self):
        return self.now


class MockVenue:
    """Same coordinator/native-stop API as signed REST, simulated venue only."""
    is_paper = False
    sandbox = True

    def __init__(self, clock, store):
        self.clock_ms = clock
        self.clock_checked_ms = clock()
        self.clock_offset_ms = 0
        self.blocked_until_ms = 0
        self.venue = PaperExchange(fee_rate=D(0), slippage_bps=D(0), clock_ms=clock)
        self.venue.set_price("SOLUSDT", D(100))
        self.readiness_provider = None
        self.place_count = 0
        self.unknown_after_accept = False
        self.account_mode = "crossed"
        self.external_orders = []
        self.external_stops = []

    def validate_readiness(self):
        assert_live_ready(self.readiness_provider(), environment="demo")

    def sync_clock(self):
        self.clock_checked_ms = self.clock_ms()
        return 0

    def accounts(self):
        return [{"marginCoin": "USDT", "accountEquity": "10000", "unrealizedPL": "0", "available": "10000"}]

    def account(self, symbol):
        return {"posMode": "one_way_mode", "marginMode": self.account_mode,
                "crossedMarginLeverage": "10"}

    def set_leverage(self, symbol, leverage):
        if self.account_mode != "crossed":
            raise ExecutionBlocked("wrong margin mode")
        return self.account(symbol)

    def _request(self, *args, **kwargs):
        return {"entrustedList": self.pending_stops()}

    def positions(self):
        return [{"symbol": s, "total": str(abs(q)), "holdSide": "long" if q > 0 else "short",
                 "posMode": "one_way_mode", "marginMode": self.account_mode}
                for s, q in self.venue.positions.items() if q]

    def open_orders(self):
        return self.external_orders + [{"clientOid": oid} for oid, s in self.venue.orders.items()
                                      if s.status in {"NEW", "PARTIALLY_FILLED"}]

    def pending_stops(self, symbol=None):
        return self.external_stops + [{"orderId": s.stop_id, "symbol": s.symbol,
                    "clientOid": s.stop_id.removeprefix("paper-stop-").removesuffix("_sl"),
                    "planType": "loss_plan"} for s in self.venue.stops.values()
                    if s.active and (symbol is None or s.symbol == symbol)]

    def cancel_stop(self, stop_id, symbol):
        self.venue.cancel_stop(stop_id, symbol)

    def place_entry(self, intent):
        self.place_count += 1
        result = self.venue.place_entry(intent)
        if self.unknown_after_accept:
            self.unknown_after_accept = False
            raise UnknownOutcome("injected lost accepted response")
        return result

    def query_order(self, *args):
        return self.venue.query_order(*args)

    def cancel_order(self, *args):
        return self.venue.cancel_order(*args)

    def position_quantity(self, *args):
        return self.venue.position_quantity(*args)

    def protect_position(self, *args):
        return self.venue.protect_position(*args)

    def amend_stop(self, stop_id, symbol, trigger_price, quantity):
        from dataclasses import replace
        previous = self.venue.query_stop(stop_id, symbol)
        updated = replace(previous, trigger_price=trigger_price, quantity=quantity)
        self.venue.stops[stop_id] = updated
        return updated

    def query_stop(self, *args):
        return self.venue.query_stop(*args)

    def place_reduce_only_exit(self, *args):
        return self.venue.place_reduce_only_exit(*args)


@pytest.fixture
def env():
    clock = Clock()
    store = SQLiteStore(":memory:")
    exchange = MockVenue(clock, store)
    runtime = LiveRuntime(store, mode="demo", credentials=CREDS, exchange=exchange,
                          clock_ms=clock, symbols=["SOLUSDT"])
    runtime.instruments["SOLUSDT"] = Instrument("SOLUSDT", "SOL", D(".01"), D(".001"), D(".001"), D(5), 10)
    runtime.tiers["SOLUSDT"] = [LeverageTier(10, D(1000000))]
    runtime.indicators["SOLUSDT"] = IndicatorState("SOLUSDT")
    runtime.indicators["SOLUSDT"].quote_volumes = deque([D(100000000)], maxlen=288)
    runtime.ready_symbols.add("SOLUSDT")
    runtime._metadata_ms = clock()
    runtime.clock_offset_ms = 0
    runtime._public_current = runtime._private_current = True
    runtime._account_verified = runtime._stop_probe_ok = runtime._rest_reconciled = True
    runtime._last_reconcile_ms = clock()
    runtime.account = exchange.accounts()[0]
    runtime.tick_times["SOLUSDT"] = clock() - 1
    runtime.halted = False
    return runtime, exchange, clock, store


def signal(clock, price="100"):
    return Signal("SOLUSDT", 1, clock(), D(price), D(100000000))


def tick(runtime, exchange, clock, price):
    clock.now += 1
    exchange.venue.set_price("SOLUSDT", D(price))
    runtime.on_tick("SOLUSDT", D(price), clock())


def test_ws_login_uses_seconds_and_verify_path():
    msg = websocket_login(CREDS, 1700000000)
    expected = base64.b64encode(hmac.new(b"test-secret", b"1700000000GET/user/verify", hashlib.sha256).digest()).decode()
    assert msg["args"][0]["sign"] == expected
    assert msg["args"][0]["timestamp"] == "1700000000"
    assert "test-secret" not in json.dumps(msg)


def test_demo_signed_read_is_real_paptrading_profile():
    requests = []
    def transport(method, path, headers, body, timeout):
        requests.append((method, path, headers, body))
        data = {"serverTime": "1000"} if path == "/api/v2/public/time" else []
        return HttpResponse(200, {"code": "00000", "data": data})
    exchange = BitgetRestExchange(CREDS, transport=transport, sandbox=True, clock_ms=lambda: 1000)
    exchange.sync_clock()
    exchange.accounts()
    headers = requests[-1][2]
    assert headers["paptrading"] == "1"
    assert headers["ACCESS-KEY"] == "test-key"
    assert headers["ACCESS-SIGN"]


def test_explicit_live_and_separate_database_required():
    store = SQLiteStore(":memory:")
    with pytest.raises(ExecutionBlocked, match="enable-live"):
        LiveRuntime(store, mode="live", credentials=CREDS)
    with pytest.raises(ExecutionBlocked, match="credentials"):
        LiveRuntime(store)
    store.set_state("runtime", {"mode": "paper", "wallet": "10000"})
    with pytest.raises(ExecutionBlocked, match="separate database"):
        LiveRuntime(store, credentials=CREDS)


def test_account_probe_rejects_isolated_in_shared_margin_strategy(env):
    runtime, exchange, _, _ = env
    exchange.account_mode = "isolated"
    with pytest.raises(ExecutionBlocked, match="crossed"):
        runtime._probe_account()


def test_demo_entry_real_fill_tick_exit_never_invents_stop_fill_price(env):
    runtime, exchange, clock, store = env
    assert runtime.submit_signal(signal(clock))
    assert runtime.positions["SOLUSDT"].avg_price == D(100)
    tick(runtime, exchange, clock, "104")
    stop = runtime.positions["SOLUSDT"].stop_price
    assert stop == D("102.800")
    tick(runtime, exchange, clock, "102")
    assert "SOLUSDT" not in runtime.positions
    exits = [o for oid, o in exchange.venue.orders.items() if oid not in {i["client_oid"] for i in store.intents()}]
    assert exits[0].fills[0].price == D(102)
    assert not any(s.active for s in exchange.venue.stops.values())
    assert store.get_state("paper_venue") is None


def test_ohlc_high_low_do_not_trigger_live_stop_or_add(env):
    runtime, exchange, clock, _ = env
    runtime.submit_signal(signal(clock))
    candle = Candle("SOLUSDT", clock() // 300_000 * 300_000, D(100), D(200), D(1), D(100), D(1000000))
    runtime.on_candle(candle)
    assert len(runtime.positions["SOLUSDT"].layers) == 1
    assert runtime.positions["SOLUSDT"].best == 0
    assert exchange.place_count == 1


def test_additions_use_actual_tick_and_freeze_original_strategy(env):
    runtime, exchange, clock, _ = env
    runtime.submit_signal(signal(clock))
    runtime.switch_strategy("V004精选")
    tick(runtime, exchange, clock, "106")
    p = runtime.positions["SOLUSDT"]
    assert len(p.layers) == 2
    assert p.layers[-1].price == D(106)  # not historical +5% trigger price 105
    assert runtime.position_strategies["SOLUSDT"] == "V005"
    assert p.layers[-1].margin <= p.original_margin


def test_rest_duplicates_do_not_duplicate_fill_layers_or_fees(env):
    runtime, _, clock, store = env
    runtime.submit_signal(signal(clock))
    initial = runtime.positions["SOLUSDT"].dump_state()
    runtime.reconcile()
    runtime.reconcile()
    assert runtime.positions["SOLUSDT"].dump_state() == initial
    assert store.conn.execute("SELECT COUNT(*) FROM fills").fetchone()[0] == 1


def test_unknown_accepted_submission_is_queried_never_resent(env):
    runtime, exchange, clock, store = env
    exchange.unknown_after_accept = True
    assert runtime.submit_signal(signal(clock))
    assert exchange.place_count == 1
    assert store.get_state("execution_halt")
    runtime.reconcile()
    assert exchange.place_count == 1
    assert "SOLUSDT" in runtime.positions
    with pytest.raises(ExecutionBlocked, match="sticky"):
        runtime.resume()


def test_unfilled_limit_canceled_exactly_at_six_bar_deadline(env):
    runtime, exchange, clock, store = env
    exchange.venue.set_price("SOLUSDT", D(101))
    runtime.submit_signal(signal(clock))
    oid = next(iter(runtime.pending))
    assert store.get_intent(oid)["status"] == "NEW"
    clock.now += 6 * 300_000
    runtime.reconcile()
    assert store.get_intent(oid)["status"] == "CANCELED"
    assert not runtime.pending and not runtime.positions


@pytest.mark.parametrize("failure", ["position", "order", "stop"])
def test_reconcile_refuses_unowned_external_exposure(env, failure):
    runtime, exchange, _, _ = env
    if failure == "position":
        exchange.venue.positions["ETHUSDT"] = D(1)
    elif failure == "order":
        exchange.external_orders = [{"clientOid": "outside"}]
    else:
        exchange.external_stops = [{"orderId": "outside", "symbol": "SOLUSDT"}]
    with pytest.raises(ExecutionBlocked, match="unowned"):
        runtime.reconcile()
    assert not runtime._rest_reconciled


def test_stale_or_disordered_tick_cannot_rewind_trailing(env):
    runtime, exchange, clock, _ = env
    runtime.submit_signal(signal(clock))
    tick(runtime, exchange, clock, "104")
    state = runtime.positions["SOLUSDT"].dump_state()
    runtime.on_tick("SOLUSDT", D(90), clock() - 1)
    assert runtime.positions["SOLUSDT"].dump_state() == state
    runtime.on_tick("SOLUSDT", D(90), clock() + 10_000)
    assert runtime.positions["SOLUSDT"].dump_state() == state
    assert not runtime._rest_reconciled


def test_restart_reconciles_existing_fill_without_resend(env):
    runtime, exchange, clock, store = env
    runtime.submit_signal(signal(clock))
    runtime.halt()
    recovered = LiveRuntime(store, credentials=CREDS, exchange=exchange, clock_ms=clock)
    recovered.instruments = runtime.instruments
    recovered.reconcile()
    assert recovered.positions["SOLUSDT"].quantity == runtime.positions["SOLUSDT"].quantity
    assert recovered._user_halted
    assert exchange.place_count == 1
    assert store.conn.execute("SELECT COUNT(*) FROM fills").fetchone()[0] == 1


def test_credentials_cannot_be_swapped_on_existing_account_database(env):
    _, exchange, clock, store = env
    with pytest.raises(ExecutionBlocked, match="different API account"):
        LiveRuntime(store, credentials=Credentials("different-key", "x", "y"), exchange=exchange, clock_ms=clock)


def test_private_disconnect_blocks_new_exposure_without_post(env):
    runtime, exchange, clock, _ = env
    runtime._stream_health(True, False)
    with pytest.raises(ExecutionBlocked):
        runtime.submit_signal(signal(clock))
    assert exchange.place_count == 0


def test_websocket_requires_login_and_all_subscription_ack():
    health, data = [], []
    subscription = {"instType": "USDT-FUTURES", "channel": "orders", "instId": "default"}
    stream = BitgetWebSocket(private=True, sandbox=True, credentials=CREDS,
        subscriptions=[subscription], on_message=data.append, on_health=health.append,
        clock_ms=lambda: 1000)
    class Socket:
        def __init__(self):
            self.sent = []
        def send(self, raw):
            self.sent.append(raw)
        def recv(self, timeout):
            response = responses.pop(0)
            if not responses:
                stream._stop.set()
            return json.dumps(response)
    responses = [{"event": "login", "code": "0"},
        {"event": "subscribe", "arg": subscription}, {"arg": subscription, "data": []}]
    socket = Socket()
    stream._session(socket)
    assert health == [False, True]
    assert json.loads(socket.sent[0])["op"] == "login"
    assert json.loads(socket.sent[1])["op"] == "subscribe"
    assert len(data) == 1
    assert stream.url == "wss://wspap.bitget.com/v2/ws/private"


def test_websocket_reconnect_clears_health_and_resubscribes(monkeypatch):
    attempts, health = [], []
    class Connection:
        def __enter__(self):
            attempts.append(1)
            if len(attempts) == 1:
                raise OSError("injected disconnect")
            return self
        def __exit__(self, *args):
            pass
    stream = BitgetWebSocket(private=False, sandbox=True, credentials=CREDS,
        subscriptions=[], on_message=lambda _: None, on_health=health.append,
        connector=lambda *args, **kwargs: Connection())
    monkeypatch.setattr(stream._stop, "wait", lambda _: False)
    def session(socket):
        stream._health(True)
        stream._stop.set()
    monkeypatch.setattr(stream, "_session", session)
    stream.run()
    assert len(attempts) == 2
    assert health == [False, True, False]


def test_native_stop_tracks_trailing_and_reconcile_keeps_tighter_stop(env):
    runtime, exchange, clock, store = env
    runtime.submit_signal(signal(clock))
    tick(runtime, exchange, clock, "104")
    raw = store.intents()[0]
    assert raw["managed_stop_price"] == "102.80"
    assert exchange.query_stop(raw["stop_id"], "SOLUSDT").trigger_price == D("102.8")
    runtime.reconcile()
    assert not store.get_state("execution_halt")
    assert exchange.query_stop(raw["stop_id"], "SOLUSDT").trigger_price == D("102.8")


def test_native_amend_unknown_flattens_and_sticky_halts(env, monkeypatch):
    runtime, exchange, clock, store = env
    runtime.submit_signal(signal(clock))
    def lost(*args):
        raise UnknownOutcome("injected lost amendment response")
    monkeypatch.setattr(exchange, "amend_stop", lost)
    with pytest.raises(ExecutionBlocked, match="flatten"):
        tick(runtime, exchange, clock, "104")
    assert exchange.venue.positions["SOLUSDT"] == 0
    assert not runtime.positions
    assert store.get_state("execution_halt")


def test_unchanged_ticks_do_not_poll_native_stop(env, monkeypatch):
    runtime, exchange, clock, _ = env
    runtime.submit_signal(signal(clock))
    def unexpected(*args):
        raise AssertionError("unchanged tick must not call REST stop readback")
    monkeypatch.setattr(exchange, "query_stop", unexpected)
    tick(runtime, exchange, clock, "100")
    tick(runtime, exchange, clock, "101")
    assert "SOLUSDT" in runtime.positions


def test_actual_funding_bills_are_idempotent_without_redebiting_account(env, monkeypatch):
    runtime, exchange, clock, store = env
    runtime.submit_signal(signal(clock))
    bill = {"billId": "settlement-1", "symbol": "SOLUSDT", "coin": "USDT",
            "businessType": "contract_settle_fee", "amount": "-2.5", "cTime": str(clock())}
    requests = []
    def request(method, path, params):
        requests.append(params)
        return {"bills": [bill], "endId": "settlement-1"}
    monkeypatch.setattr(exchange, "_request", request)
    equity = runtime.equity()
    runtime.refresh_funding()
    runtime.refresh_funding()
    assert store.conn.execute("SELECT COUNT(*) FROM funding").fetchone()[0] == 1
    assert runtime.costs()["funding"] == "-2.5"
    assert runtime.equity() == equity
    assert requests[0]["businessType"] == "contract_settle_fee"


def test_unavailable_funding_and_nonusdt_fee_remain_unknown(env, monkeypatch):
    runtime, exchange, _clock, store = env
    assert runtime.costs()["funding"] is None
    store.add_fill({"fill_id": "nonusdt", "client_oid": "owned", "symbol": "SOLUSDT", "fee": "0",
                    "fee_known": False, "fee_details": [{"feeCoin": "BGB", "totalFee": "-1"}]})
    assert runtime.costs()["fees"] is None
    assert runtime.costs()["known"] is False
    def failed(*args):
        raise UnknownOutcome("unavailable bills")
    monkeypatch.setattr(exchange, "_request", failed)
    with pytest.raises(UnknownOutcome):
        runtime.refresh_funding()
    assert runtime.costs()["funding"] is None


def test_websocket_subscription_frames_stay_under_4096_bytes():
    subscriptions = [{"instType": "USDT-FUTURES", "channel": "ticker", "instId": f"COIN{i}USDT"}
                     for i in range(885)]
    stream = BitgetWebSocket(private=False, sandbox=True, credentials=CREDS,
        subscriptions=subscriptions, on_message=lambda _: None, on_health=lambda _: None)
    class Socket:
        def __init__(self):
            self.frames = []
        def send(self, frame):
            self.frames.append(frame)
    socket = Socket()
    stream._send_subscriptions(socket)
    assert len(socket.frames) > 1
    assert all(len(frame.encode()) < 4096 for frame in socket.frames)
    assert sum(len(json.loads(frame)["args"]) for frame in socket.frames) == 885


def test_diagnostics_never_infers_private_pass_from_readiness_flags(env):
    runtime, _, _clock, _ = env
    checks = runtime.diagnostics()["checks"]
    assert checks["credentials"]["state"] == "passed"
    for key in ("authentication", "classic_account", "account_balance", "positions", "working_orders",
                "fills", "native_plans", "local_diff", "protection_coverage"):
        assert checks[key] == {"state": "pending", "reason": "等待实际探测", "checked_at_ms": None}
    assert runtime.diagnostics()["last_sync_ms"] is None


def test_diagnostics_real_audit_and_expiration_have_individual_timestamps(env):
    runtime, _, clock, _ = env
    result = runtime.stop_safety()
    assert result == {"safe": True, "blockers": []}
    diagnostics = runtime.diagnostics()
    for key in ("authentication", "positions", "working_orders", "fills", "native_plans", "local_diff", "protection_coverage"):
        assert diagnostics["checks"][key]["state"] == "passed"
        assert diagnostics["checks"][key]["checked_at_ms"] == clock()
    assert diagnostics["last_sync_ms"] == clock()
    clock.now += 15_001
    expired = runtime.diagnostics()
    assert expired["checks"]["positions"]["state"] == "pending"
    assert expired["checks"]["positions"]["checked_at_ms"] == diagnostics["last_sync_ms"]


def test_safe_stop_blocked_position_does_not_flatten_or_close_websocket(env):
    runtime, exchange, clock, _store = env
    runtime.submit_signal(signal(clock))
    stop_ids = {k for k, value in exchange.venue.stops.items() if value.active}
    with pytest.raises(ExecutionBlocked, match="positions"):
        runtime.safe_stop()
    assert not runtime._stop.is_set()
    assert not runtime.halted
    assert exchange.venue.positions["SOLUSDT"] > 0
    assert stop_ids == {k for k, value in exchange.venue.stops.items() if value.active}
    assert runtime.diagnostics()["checks"]["protection_coverage"]["state"] == "passed"


def test_stop_check_does_not_cancel_an_expired_working_order(env):
    runtime, exchange, clock, store = env
    exchange.venue.set_price("SOLUSDT", D(101))
    runtime.submit_signal(signal(clock))
    oid = next(iter(runtime.pending))
    # A real REST read returns a working order without executing its deadline.
    from bitget_ai_trade.execution import OrderSnapshot
    snapshot = OrderSnapshot(oid, "real-1", "NEW", D(0), ())
    exchange.venue.orders[oid] = snapshot
    store.update_intent(oid, "NEW", order_id="real-1", filled_quantity="0")
    exchange.query_order = lambda *_: snapshot
    exchange.open_orders = lambda: [{"clientOid": oid, "orderId": "real-1", "symbol": "SOLUSDT"}]
    clock.now += 6 * 300_000
    before = list(runtime.pending)
    assert not runtime.stop_safety()["safe"]
    assert runtime.pending and list(runtime.pending) == before
    assert store.get_intent(oid)["status"] == "NEW"
    assert exchange.venue.orders[oid].status == "NEW"
    assert not runtime._stop.is_set()


def test_unknown_exit_and_unowned_native_plan_block_empty_stop(env):
    runtime, exchange, _, store = env
    store.set_state("exit:uncertain", {"status": "UNKNOWN", "symbol": "SOLUSDT", "quantity": "1"})
    result = runtime.stop_safety()
    assert result["safe"] is False
    assert "unknown_outcomes" in result["blockers"]
    assert runtime.diagnostics()["checks"]["unknown_outcomes"]["state"] == "failed"
    assert not runtime._stop.is_set()
    store.set_state("exit:uncertain", {"status": "FILLED", "symbol": "SOLUSDT", "quantity": "1"})
    exchange.external_stops = [{"orderId": "not-ours", "symbol": "SOLUSDT"}]
    result = runtime.stop_safety()
    assert not result["safe"] and "native_plans" in result["blockers"]
    assert exchange.external_stops


def test_failed_private_rest_probe_cannot_authorize_safe_stop(env, monkeypatch):
    runtime, exchange, _, _ = env
    runtime.stop_safety()
    def unavailable():
        raise UnknownOutcome("secret must never appear in diagnostics")
    monkeypatch.setattr(exchange, "positions", unavailable)
    with pytest.raises(ExecutionBlocked, match="unreconciled"):
        runtime.safe_stop()
    diagnostics = runtime.diagnostics()
    assert diagnostics["checks"]["positions"]["state"] == "failed"
    assert "secret" not in json.dumps(diagnostics)
    assert not runtime._stop.is_set()


def test_safe_stop_flat_requires_two_real_reads_and_sets_gate_under_lock(env, monkeypatch):
    runtime, exchange, _, _ = env
    calls = []
    monkeypatch.setattr(exchange, "positions", lambda: calls.append("positions") or [])
    assert runtime.safe_stop() == {"safe": True, "blockers": []}
    assert calls == ["positions", "positions"]
    assert runtime._stop.is_set() and runtime.halted and runtime._user_halted


def test_pause_consumes_crossed_add_threshold_without_new_fill(env):
    runtime, exchange, clock, _ = env
    runtime.submit_signal(signal(clock))
    runtime.halt()
    tick(runtime, exchange, clock, "106")
    assert runtime.positions["SOLUSDT"].add_attempted
    runtime.halted = False
    tick(runtime, exchange, clock, "107")
    assert exchange.place_count == 1


def test_start_paused_sets_gate_before_starting_worker(env, monkeypatch):
    runtime, _, _, _ = env
    observed = []
    class Thread:
        def __init__(self, **kwargs):
            pass
        def start(self):
            observed.append((runtime.halted, runtime._user_halted))
        def is_alive(self):
            return False
    monkeypatch.setattr("bitget_ai_trade.live_runtime.threading.Thread", Thread)
    runtime.start(paused=True)
    assert observed == [(True, True)]


def test_stop_audit_checks_fill_identity_without_persisting_forged_fill(env, monkeypatch):
    from dataclasses import replace
    runtime, exchange, clock, store = env
    runtime.submit_signal(signal(clock))
    oid = store.intents()[0]["client_oid"]
    snapshot = exchange.query_order(oid, "SOLUSDT")
    forged = replace(snapshot, fills=(replace(snapshot.fills[0], order_id="different-order"),))
    monkeypatch.setattr(exchange, "query_order", lambda *_: forged)
    count = store.conn.execute("SELECT COUNT(*) FROM fills").fetchone()[0]
    safety = runtime.stop_safety()
    assert not safety["safe"] and "fills" in safety["blockers"]
    assert runtime.diagnostics()["checks"]["fills"]["state"] == "failed"
    assert store.conn.execute("SELECT COUNT(*) FROM fills").fetchone()[0] == count
    assert not runtime._stop.is_set()


def test_stop_audit_checks_current_stop_coverage_without_repair_mutations(env):
    runtime, exchange, clock, store = env
    runtime.submit_signal(signal(clock))
    # Local strategy progressed, but native amendment has not been confirmed.
    runtime.positions["SOLUSDT"].stop = D(".021")
    raw = store.intents()[0]
    before = exchange.query_stop(raw["stop_id"], "SOLUSDT")
    safety = runtime.stop_safety()
    assert not safety["safe"] and "protection_coverage" in safety["blockers"]
    assert runtime.diagnostics()["checks"]["protection_coverage"]["state"] == "failed"
    assert exchange.query_stop(raw["stop_id"], "SOLUSDT") == before
    assert exchange.venue.positions["SOLUSDT"] > 0


def test_reconcile_failure_invalidates_previous_diagnostic_green(env, monkeypatch):
    runtime, exchange, _, _ = env
    runtime.reconcile()
    assert runtime.diagnostics()["checks"]["local_diff"]["state"] == "passed"
    monkeypatch.setattr(exchange, "positions", lambda: [{"total": "not-a-number"}])
    with pytest.raises(InvalidOperation):
        runtime.reconcile()
    diagnostics = runtime.diagnostics()
    assert diagnostics["checks"]["local_diff"]["state"] == "failed"
    assert diagnostics["checks"]["positions"]["state"] != "passed"


def test_equal_millisecond_ticks_preserve_new_high_and_coalesce_native_updates(env):
    runtime, exchange, clock, store = env
    runtime.submit_signal(signal(clock))
    runtime.on_tick("SOLUSDT", D("104"), clock())
    oid = runtime.position_intents["SOLUSDT"][0]
    first = store.get_intent(oid)
    assert first["confirmed_stop_price"] == "102.80"
    runtime.on_tick("SOLUSDT", D("104.2"), clock())
    pending = store.get_intent(oid)
    assert runtime.positions["SOLUSDT"].best == D(".042")
    assert D(pending["target_stop_price"]) > D(pending["confirmed_stop_price"])
    assert pending["stop_confirmed_version"] < pending["stop_target_version"]
    assert "SOLUSDT" in runtime._native_dirty
    clock.now += 1000
    runtime._sync_native_stops(runtime.positions["SOLUSDT"])
    confirmed = store.get_intent(oid)
    assert confirmed["confirmed_stop_price"] == confirmed["target_stop_price"]
    assert confirmed["stop_confirmed_version"] == confirmed["stop_target_version"]


def test_received_high_survives_processing_delay_without_stale_add(env):
    runtime, exchange, clock, _ = env
    runtime.submit_signal(signal(clock))
    exchange_ms = clock()
    clock.now += 4000
    runtime.on_tick("SOLUSDT", D("108"), exchange_ms, received_ms=exchange_ms+1)
    assert runtime.positions["SOLUSDT"].best == D(".08")
    assert len(runtime.positions["SOLUSDT"].layers) == 1
    assert not runtime._rest_reconciled
    metrics = runtime.snapshot()["feed"]["tick_metrics"]
    assert metrics["processing_lag_ms"] == 3999 and metrics["receive_lag_ms"] == 1


def test_late_native_ack_cannot_confirm_newer_target_version(env, monkeypatch):
    runtime, exchange, clock, store = env
    runtime.submit_signal(signal(clock))
    oid = runtime.position_intents["SOLUSDT"][0]
    original = exchange.amend_stop

    def late_ack(*args):
        result = original(*args)
        raw = store.get_intent(oid)
        store.update_intent(oid, raw["status"], stop_target_version=raw["stop_target_version"]+1)
        return result

    monkeypatch.setattr(exchange, "amend_stop", late_ack)
    with pytest.raises(ExecutionBlocked, match="readback failed"):
        tick(runtime, exchange, clock, "104")
    raw = store.get_intent(oid)
    assert raw.get("stop_confirmed_version", 0) < raw["stop_target_version"]
    assert store.get_state("execution_halt")


def test_stop_identity_cannot_move_to_another_lifecycle(env):
    runtime, exchange, clock, store = env
    runtime.submit_signal(signal(clock))
    oid = runtime.position_intents["SOLUSDT"][0]
    raw = store.get_intent(oid)
    identity = {**raw["protection_identity"], "lifecycle_ms": raw["protection_identity"]["lifecycle_ms"]-1}
    store.update_intent(oid, raw["status"], protection_identity=identity)
    with pytest.raises(ExecutionBlocked, match="readback failed"):
        tick(runtime, exchange, clock, "104")
    assert store.get_state("execution_halt")


def test_reconcile_request_uses_existing_writer_event_and_gap_is_explicit(env):
    runtime, _, clock, _ = env
    runtime.request_reconcile()
    assert runtime._dirty.is_set()
    runtime._stream_health(False, False)
    runtime._stream_health(False, True)
    status = runtime.snapshot()["feed"]
    assert status["tick_path_complete"] is False
    assert status["heartbeat_ms"] == clock()
    assert status["tick_queue_depth"] == 0


def test_external_control_inhibit_survives_engine_resume(env):
    runtime, _, _, _ = env
    runtime._control_inhibit = True
    runtime.resume()
    assert runtime.halted is True
    assert runtime._halted is False
    runtime._control_inhibit = False
    assert runtime.halted is False


def test_unknown_timing_survives_repeat_and_is_visible_to_watchdog(env):
    runtime, exchange, clock, store = env
    runtime.submit_signal(signal(clock, "99"))
    oid = next(iter(runtime.pending))
    runtime.coordinator._unknown(oid)
    first_ms = store.get_intent(oid)["unknown_since_ms"]
    clock.now += 31000
    runtime.coordinator._unknown(oid)
    status = runtime.snapshot()
    order = status["orders"][0]
    assert order["unknown_since_ms"] == first_ms
    assert order["created_ms"] is not None and order["updated_ms"] is not None
    assert status["unknown_age_ms"] == 31000
    assert status["feed"]["tick_age_ms"] >= 31000


def test_native_amendment_uses_classic_tpsl_payload_and_readback_identity(monkeypatch):
    from bitget_ai_trade.execution import StopConfirmation
    exchange = BitgetRestExchange(CREDS, sandbox=True)
    previous = StopConfirmation("stop-1", "SOLUSDT", "buy", D(1), D(95), True)
    confirmed = StopConfirmation("stop-1", "SOLUSDT", "buy", D(1), D(96), True)
    results = iter([previous, confirmed])
    monkeypatch.setattr(exchange, "query_stop", lambda *_: next(results))
    requests = []
    monkeypatch.setattr(exchange, "_request", lambda *args: requests.append(args) or {})
    assert exchange.amend_stop("stop-1", "SOLUSDT", D(96), D(1)) == confirmed
    assert requests == [("POST", "/api/v2/mix/order/modify-tpsl-order", {
        "marginCoin": "USDT", "productType": "USDT-FUTURES", "symbol": "SOLUSDT", "orderId": "stop-1",
        "triggerPrice": "96", "triggerType": "mark_price", "executePrice": "0", "size": "1"})]


def test_out_of_order_observed_high_is_retained_without_rewinding_current_mark(env):
    runtime, exchange, clock, _ = env
    runtime.submit_signal(signal(clock))
    entry_ms = clock()
    clock.now += 1000
    runtime.on_tick("SOLUSDT", D("101"), clock())
    runtime.on_tick("SOLUSDT", D("104"), entry_ms+1)
    assert runtime.positions["SOLUSDT"].best == D(".04")
    assert runtime.marks["SOLUSDT"] == D("101")
    assert runtime.tick_times["SOLUSDT"] == clock()
    assert runtime.snapshot()["feed"]["tick_metrics"]["out_of_order_count"] == 1


def bootstrap_contract(symbol="SOLUSDT"):
    return {"symbol": symbol, "baseCoin": symbol.removesuffix("USDT"), "quoteCoin": "USDT",
        "symbolType": "perpetual", "isRwa": "NO", "symbolStatus": "normal", "offTime": "-1",
        "supportMarginCoins": ["USDT"], "priceEndStep": "1", "pricePlace": "2",
        "sizeMultiplier": ".001", "minTradeNum": ".001", "minTradeUSDT": "5", "maxLever": "10"}


def test_recovered_position_exits_while_single_history_worker_is_blocked(env, monkeypatch):
    import threading
    from bitget_ai_trade.market import BootstrapResult

    runtime, exchange, clock, _ = env
    runtime.submit_signal(signal(clock))
    started, release, exited = threading.Event(), threading.Event(), threading.Event()
    sockets = []

    class Public:
        def contracts(self):
            return [bootstrap_contract(), bootstrap_contract("ETHUSDT")]

    runtime.public = Public()
    runtime.requested_symbols = ["all"]

    def socket_start():
        sockets.append("started")
        runtime._public_current = runtime._private_current = True
        runtime._streams_started_ms = clock()

    def download(symbol):
        assert symbol == "SOLUSDT", "recovering exposure must be prioritized before unrelated history"
        started.set()
        assert release.wait(5)
        return [LeverageTier(10, D(1000000))], BootstrapResult(symbol, False, [], 0, "insufficient")

    original_exit = runtime._exit

    def exit_and_signal(*args):
        original_exit(*args)
        exited.set()

    monkeypatch.setattr(runtime, "_socket_start", socket_start)
    monkeypatch.setattr(runtime, "_download_history", download)
    monkeypatch.setattr(runtime, "_exit", exit_and_signal)
    writer = threading.Thread(target=runtime._run, daemon=True)
    runtime.thread = writer
    writer.start()
    try:
        assert started.wait(3)
        assert runtime._rest_reconciled and sockets == ["started"]
        assert runtime.halted and not runtime._bootstrap_complete
        assert runtime.snapshot()["feed"]["history_worker_count"] == 1
        clock.now += 1
        exchange.venue.set_price("SOLUSDT", D(95))
        runtime._public_message({"arg": {"channel": "ticker", "instId": "SOLUSDT"},
            "data": [{"ts": str(clock()), "lastPr": "95", "markPrice": "95"}]})
        assert exited.wait(3), "the trading writer must manage exits while public history I/O is blocked"
        assert "SOLUSDT" not in runtime.positions and not release.is_set()
        assert sockets == ["started"]
    finally:
        runtime._stop.set()
        release.set()
        writer.join(3)
    assert not writer.is_alive() and runtime._bootstrap_pool is None


def test_unowned_recovery_fails_before_launching_history_or_touching_native(env, monkeypatch):
    runtime, exchange, _, _ = env
    runtime.public = type("Public", (), {"contracts": lambda self: [bootstrap_contract()]})()
    sockets = []
    monkeypatch.setattr(runtime, "_socket_start", lambda: sockets.append("started"))
    monkeypatch.setattr(exchange, "positions", lambda: [{"symbol": "SOLUSDT", "total": "1",
        "holdSide": "long", "posMode": "one_way_mode", "marginMode": "crossed"}])
    unchanged = dict(exchange.venue.stops)
    with pytest.raises(ExecutionBlocked, match="unowned"):
        runtime.bootstrap_market()
    assert sockets == ["started"]
    assert runtime._bootstrap_pool is None and not runtime._bootstrap_complete
    assert exchange.venue.stops == unchanged
    assert runtime.halted


def test_incomplete_symbol_cannot_add_after_other_symbols_bootstrapped(env):
    runtime, exchange, clock, _ = env
    runtime.submit_signal(signal(clock))
    runtime.ready_symbols.discard("SOLUSDT")
    tick(runtime, exchange, clock, "106")
    assert len(runtime.positions["SOLUSDT"].layers) == 1
    assert runtime.positions["SOLUSDT"].add_attempted


@pytest.mark.parametrize("pnl", ["2000", "-2000"])
def test_first_entry_margin_excludes_unrealized_pnl(env, pnl):
    runtime, _, clock, _ = env
    runtime.account.update(accountEquity=str(D(10000) + D(pnl)), unrealizedPL=pnl, available="7000")
    assert runtime.submit_signal(signal(clock))
    assert runtime.positions["SOLUSDT"].layers[0].margin == D(100)
