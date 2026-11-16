"""Exchange-runtime failure tests. No test sends a request to Bitget."""
import base64
import hashlib
import hmac
import json
from collections import deque
from decimal import Decimal as D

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
        return [{"marginCoin": "USDT", "accountEquity": "10000", "available": "10000"}]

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
