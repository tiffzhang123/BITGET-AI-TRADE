"""Independent lifecycle and credential-boundary tests; never contact Bitget."""

from __future__ import annotations

import json
import threading
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from bitget_ai_trade.store import SQLiteStore
from bitget_ai_trade.web import create_app

KEY = "qa-private-key-8f3b9a0c"
SECRET = "qa-private-secret-c87a12b4"
PASSPHRASE = "qa-private-passphrase-451ea9c2"
AUTH = {"X-Dashboard-Token": "qa-dashboard-control"}


class FakeThread:
    def __init__(self):
        self.alive = False

    def is_alive(self):
        return self.alive


class FakeEngine:
    def __init__(self, config, store, clock):
        self.mode, self.strategy = config.mode, config.strategy
        self.store, self.clock = store, clock
        self.thread = FakeThread()
        self.halted = False
        self.positions, self.pending = {}, {}
        self.unknown = False
        self.reconciled = True
        self.start_calls = self.safe_stop_calls = self.halt_calls = self.exit_calls = 0
        self.halted_at_start = None
        self.start_error = None

    @property
    def halted(self):
        # Match the engine's independent supervisor gate: a delayed internal
        # resume cannot override a newer pause/stop request.
        return self._halted or getattr(self, "_control_inhibit", False)

    @halted.setter
    def halted(self, value):
        self._halted = bool(value)

    def start(self, paused=False):
        self.start_calls += 1
        if paused:
            self.halted = True
        self.halted_at_start = self.halted
        if self.start_error:
            raise RuntimeError(self.start_error)
        self.thread.alive = True

    def halt(self):
        self.halt_calls += 1
        self.halted = True

    def resume(self):
        self.halted = False

    def switch_strategy(self, name):
        self.strategy = name

    def stop_safety(self):
        blockers = []
        if self.positions:
            blockers.append("open_positions")
        if self.pending:
            blockers.append("working_orders")
        if self.unknown:
            blockers.append("unknown_outcome")
        if not self.reconciled:
            blockers.append("rest_not_reconciled")
        return {"safe": not blockers, "blockers": blockers}

    def safe_stop(self):
        if not self.stop_safety()["safe"]:
            raise RuntimeError("unsafe stop")
        self.safe_stop_calls += 1
        self.thread.alive = False

    def stop(self):
        raise AssertionError("web stop must use the checked safe_stop path")

    def diagnostics(self):
        return {
            "checks": {
                "rest_reconciliation": {
                    "state": "pass" if self.reconciled else "fail",
                    "reason": "对账完成" if self.reconciled else "对账未完成",
                    "checked_at_ms": self.clock(),
                },
                "native_protection": {"state": "pass", "reason": "已核验", "checked_at_ms": self.clock()},
            },
            "last_sync_ms": self.clock() if self.reconciled else None,
        }

    def snapshot(self):
        return {
            "mode": self.mode,
            "strategy": self.strategy,
            "halted": self.halted,
            "live_ready": self.reconciled,
            "positions": [{"symbol": s, "strategy": self.strategy} for s in self.positions],
            "orders": [
                {"client_oid": oid, "status": "UNKNOWN" if self.unknown else "NEW"} for oid in self.pending
            ],
            "events": self.store.events(100),
            "feed": {"private_ws": True, "public_ws": True, "rest_reconciled": self.reconciled},
            "readiness": {"rest_reconciled": self.reconciled, "native_stop_readback_verified": True},
        }


@pytest.fixture
def environment(tmp_path):
    from bitget_ai_trade.supervisor import Supervisor

    store = SQLiteStore(tmp_path / "control.db")
    engines, configs = [], []
    now = [1000000]

    def factory(config, engine_store):
        configs.append(config)
        engine = FakeEngine(config, engine_store, lambda: now[0])
        engines.append(engine)
        return engine

    def make():
        return Supervisor(
            store,
            mode=store.get_state("ui.connection", {}).get("mode", "paper"),
            engine_factory=factory,
            engine_db_dir=tmp_path / "engines",
            clock_ms=lambda: now[0],
            auto_monitor=False,
        )

    supervisor = make()
    return supervisor, store, engines, configs, now, make, tmp_path


def details(supervisor):
    return supervisor.snapshot()["supervisor"]


def start_paper(env):
    supervisor, _, engines, *_ = env
    supervisor.configure_connection(mode="paper", symbols=["SOLUSDT"])
    supervisor.start()
    supervisor.tick()
    return engines[-1]


def test_idle_creates_no_engine_or_orders(environment):
    supervisor, store, engines, *_ = environment
    assert details(supervisor)["phase"] == "idle"
    assert engines == []
    assert supervisor.snapshot().get("positions", []) == []
    assert store.intents() == []


def test_configure_keeps_credentials_out_of_state_events_and_snapshot(environment):
    supervisor, store, engines, _, _, _, root = environment
    supervisor.configure_connection(
        mode="demo", symbols=["SOLUSDT"], api_key=KEY, api_secret=SECRET, passphrase=PASSPHRASE
    )
    assert engines == []
    supervisor.start()
    supervisor.tick()
    exported = json.dumps(supervisor.snapshot(), ensure_ascii=False)
    exported += json.dumps(store.events(), ensure_ascii=False)
    for path in Path(root).rglob("*.db"):
        other = SQLiteStore(path)
        exported += "".join(str(tuple(row)) for row in other.conn.execute("SELECT * FROM state"))
        exported += json.dumps(other.events(), ensure_ascii=False)
        other.close()
    assert not any(value in exported for value in (KEY, SECRET, PASSPHRASE))


def test_double_start_is_idempotent(environment):
    supervisor, _, engines, *_ = environment
    start_paper(environment)
    supervisor.start()
    supervisor.start()
    supervisor.tick()
    assert len(engines) == 1
    assert engines[0].start_calls == 1


def test_strategy_selected_while_idle_survives_supervisor_restart(environment):
    supervisor, _, engines, configs, _, make, _ = environment
    supervisor.switch_strategy("V004精选")
    assert engines == []
    restarted = make()
    assert details(restarted)["selected_strategy"] == "V004精选"
    restarted.configure_connection(mode="paper", symbols=["SOLUSDT"])
    restarted.start()
    assert configs[-1].strategy == "V004精选"


@pytest.mark.parametrize("blocker", ["positions", "pending", "unknown", "reconciled"])
def test_safe_stop_drains_until_all_exposure_and_unknowns_clear(environment, blocker):
    supervisor, *_ = environment
    engine = start_paper(environment)
    if blocker in {"positions", "pending"}:
        setattr(engine, blocker, {"SOLUSDT": object()})
    else:
        setattr(engine, blocker, blocker == "unknown")
    supervisor.stop_engine()
    supervisor.tick()
    assert details(supervisor)["phase"] == "draining"
    assert engine.halted and engine.thread.is_alive()
    assert engine.safe_stop_calls == 0 and engine.exit_calls == 0
    engine.positions.clear()
    engine.pending.clear()
    engine.unknown = False
    engine.reconciled = True
    supervisor.tick()
    assert details(supervisor)["phase"] == "stopped"
    assert engine.safe_stop_calls == 1


def test_pause_keeps_exit_manager_alive(environment):
    supervisor, *_ = environment
    engine = start_paper(environment)
    engine.positions["BTCUSDT"] = object()
    supervisor.halt()
    supervisor.tick()
    assert engine.halted
    assert engine.thread.is_alive() and engine.safe_stop_calls == 0
    supervisor.resume()
    assert not engine.halted


def test_repeated_status_poll_does_not_repeat_transition_logs(environment):
    supervisor, store, *_ = environment
    engine = start_paper(environment)
    first = len(store.events(1000))
    for _ in range(10):
        environment[4][0] += 1000
        supervisor.tick()
        supervisor.snapshot()
    assert len(store.events(1000)) == first
    engine.reconciled = False
    supervisor.tick()
    changed = len(store.events(1000))
    assert changed > first
    for _ in range(10):
        environment[4][0] += 1000
        supervisor.tick()
    assert len(store.events(1000)) == changed
    snapshot = supervisor.snapshot()
    assert snapshot["readiness"]["rest_reconciled"] is False
    assert snapshot["feed"]["rest_reconciled"] is False
    assert snapshot["live_ready"] is False


def test_web_stop_leaves_status_and_dashboard_available(environment, monkeypatch):
    monkeypatch.setenv("BITGET_DASHBOARD_TOKEN", "qa-dashboard-control")
    supervisor, *_ = environment
    start_paper(environment)
    client = TestClient(create_app(supervisor), base_url="http://127.0.0.1")
    assert client.post("/api/stop", headers=AUTH).status_code == 200
    supervisor.tick()
    assert client.get("/api/status").status_code == 200
    assert client.get("/").status_code == 200


@pytest.mark.parametrize("invalid", [{"mode": "invalid"}, {"extra": SECRET}, {"api_key": KEY * 100}])
def test_invalid_connection_requests_do_not_echo_any_credentials(environment, monkeypatch, invalid):
    monkeypatch.setenv("BITGET_DASHBOARD_TOKEN", "qa-dashboard-control")
    supervisor, *_ = environment
    client = TestClient(create_app(supervisor), base_url="http://127.0.0.1")
    body = {
        "mode": "demo",
        "symbols": ["SOLUSDT"],
        "api_key": KEY,
        "api_secret": SECRET,
        "passphrase": PASSPHRASE,
        **invalid,
    }
    result = client.post("/api/connection", json=body, headers=AUTH)
    assert result.status_code == 422
    assert not any(value in result.text for value in (KEY, SECRET, PASSPHRASE))


def test_page_does_not_persist_trading_credentials_in_browser_storage(environment, monkeypatch):
    monkeypatch.setenv("BITGET_DASHBOARD_TOKEN", "qa-dashboard-control")
    supervisor, *_ = environment
    html = TestClient(create_app(supervisor), base_url="http://127.0.0.1").get("/").text
    assert "localStorage" not in html and "sessionStorage" not in html
    assert "history.replaceState" in html
    assert not any(value in html for value in (KEY, SECRET, PASSPHRASE))


def test_draining_restart_never_briefly_starts_scanning(environment):
    supervisor, _, _, _, _, make, _ = environment
    engine = start_paper(environment)
    engine.positions["BTCUSDT"] = object()
    supervisor.stop_engine()
    supervisor.tick()
    assert details(supervisor)["phase"] == "draining"
    # Simulate OS releasing the writer lock when the old process terminates.
    # A second live manager must never be allowed to share this database.
    supervisor._engine_lock.release()
    restarted = make()
    restarted.start()
    current = environment[2][-1]
    assert current.halted_at_start is True, (
        "a draining restart must suppress new risk before starting the engine"
    )


def test_same_database_cannot_have_two_live_managers(environment):
    from bitget_ai_trade.process_lock import InstanceRunningError
    start_paper(environment)
    restarted = environment[5]()
    with pytest.raises(InstanceRunningError):
        restarted.start()


def test_watchdog_remains_active_when_diagnostic_probe_is_stuck(environment):
    supervisor, _, _, _, now, *_ = environment
    engine = start_paper(environment)
    supervisor._probe_started_ms = now[0]
    now[0] += 15001
    supervisor._watchdog_tick()
    assert engine.halted
    assert "diagnostic_stale" in supervisor.snapshot()["monitoring"]["faults"]
    assert engine.thread.is_alive()


def test_real_supervisor_connection_route_accepts_keyword_arguments(environment, monkeypatch):
    monkeypatch.setenv("BITGET_DASHBOARD_TOKEN", "qa-dashboard-control")
    supervisor = environment[0]
    client = TestClient(create_app(supervisor), base_url="http://127.0.0.1")
    response = client.post("/api/connection", json={"mode": "paper"}, headers=AUTH)
    assert response.status_code == 200
    assert supervisor.symbols == ["all"]


def test_constructor_failure_is_sanitized_and_start_can_retry(tmp_path):
    from bitget_ai_trade.supervisor import Supervisor

    attempts = []
    store = SQLiteStore(tmp_path / "control.db")

    def factory(config, engine_store):
        attempts.append(config.mode)
        if len(attempts) == 1:
            raise RuntimeError(f"bad credential {KEY} {SECRET} {PASSPHRASE}")
        return FakeEngine(config, engine_store, lambda: 1000000)

    supervisor = Supervisor(
        store,
        engine_factory=factory,
        engine_db_dir=tmp_path / "engines",
        clock_ms=lambda: 1000000,
        auto_monitor=False,
    )
    supervisor.configure_connection(mode="paper", symbols=["SOLUSDT"])
    try:
        supervisor.start()
    except RuntimeError:
        pass
    supervisor.tick()
    exported = json.dumps(supervisor.snapshot()) + json.dumps(store.events(1000))
    assert not any(value in exported for value in (KEY, SECRET, PASSPHRASE))
    supervisor.start()
    supervisor.tick()
    assert len(attempts) == 2
    assert details(supervisor)["running"] is True


def test_diagnostic_failure_actually_halts_new_risk(environment):
    supervisor, *_ = environment
    engine = start_paper(environment)
    assert not engine.halted

    def unavailable():
        raise RuntimeError(f"transport unavailable {SECRET}")

    engine.diagnostics = unavailable
    supervisor.tick()
    assert engine.halted, "a failed control-plane probe must stop new exposure, not only change its UI label"
    snapshot = supervisor.snapshot()
    assert snapshot["halted"] is True
    assert SECRET not in json.dumps(snapshot)


def test_recovered_checks_do_not_hide_actual_engine_pause(environment):
    supervisor, *_ = environment
    engine = start_paper(environment)
    engine.reconciled = False
    supervisor.tick()
    assert engine.halted
    engine.reconciled = True
    supervisor.tick()
    snapshot = supervisor.snapshot()
    assert snapshot["halted"] is engine.halted
    if details(supervisor)["phase"] == "running":
        assert not engine.halted, "running may only be reported after the actual engine resumes"


def test_same_check_state_with_new_failure_reason_is_logged(environment):
    supervisor, store, *_ = environment
    engine = start_paper(environment)
    engine.reconciled = False
    supervisor.tick()
    before = len(store.events(1000))
    original = engine.diagnostics

    def different_failure():
        result = original()
        result["checks"]["rest_reconciliation"]["reason"] = "发现账户存在外部仓位，等待人工核对"
        return result

    engine.diagnostics = different_failure
    supervisor.tick()
    assert len(store.events(1000)) > before
    after = len(store.events(1000))
    supervisor.tick()
    assert len(store.events(1000)) == after


def test_idle_credentials_configuration_does_not_claim_authentication(environment):
    supervisor, _, engines, *_ = environment
    supervisor.configure_connection(
        mode="demo", symbols=["SOLUSDT"], api_key=KEY, api_secret=SECRET, passphrase=PASSPHRASE
    )
    snapshot = supervisor.snapshot()
    checks = {check["id"]: check for check in details(supervisor)["checks"]}
    assert checks["credentials"]["state"] in {"passed", "pass"}
    assert checks["authentication"]["state"] == "pending"
    assert checks["account_balance"]["state"] == "pending"
    assert snapshot["live_ready"] is False and details(supervisor)["last_sync_ms"] is None
    assert engines == []



def test_stop_closes_risk_gate_immediately_while_real_diagnostic_call_is_blocked(environment):
    supervisor, *_ = environment
    engine = start_paper(environment)
    engine.positions["BTCUSDT"] = object()
    entered, release = threading.Event(), threading.Event()
    original = engine.diagnostics

    def blocked_diagnostics():
        entered.set()
        if not release.wait(timeout=3):
            raise RuntimeError("test failed to release diagnostic probe")
        return original()

    engine.diagnostics = blocked_diagnostics
    worker = threading.Thread(target=supervisor.tick)
    worker.start()
    try:
        assert entered.wait(timeout=1)
        result = supervisor.stop_engine()
        assert result["phase"] == "draining"
        assert engine.halted, "busy diagnostics cannot postpone the safe-stop risk gate"
        assert engine.thread.is_alive() and engine.safe_stop_calls == 0
        assert worker.is_alive(), "the risk gate must close before the blocked diagnostic finishes"
    finally:
        release.set()
        worker.join(timeout=3)
        engine.diagnostics = original
    assert not worker.is_alive()
    engine.positions.clear()
    supervisor.tick()
    assert details(supervisor)["phase"] == "stopped"


@pytest.mark.parametrize("initial", [False, True], ids=["manual-resume", "startup-resume"])
def test_safe_stop_wins_over_a_delayed_resume_without_a_risk_window(environment, initial):
    from bitget_ai_trade.supervisor import ControlError

    supervisor, _, engines, *_ = environment
    if initial:
        supervisor.start()
        engine = engines[-1]
    else:
        engine = start_paper(environment)
        supervisor.halt()
    engine.positions["BTCUSDT"] = object()
    entered, release = threading.Event(), threading.Event()
    observed_gates, errors = [], []

    def delayed_resume():
        entered.set()
        if not release.wait(timeout=3):
            raise RuntimeError("test failed to release resume")
        engine.halted = False
        observed_gates.append(engine.halted)

    engine.resume = delayed_resume

    def attempt_resume():
        try:
            supervisor.tick() if initial else supervisor.resume()
        except ControlError as exc:
            errors.append(exc)

    worker = threading.Thread(target=attempt_resume)
    worker.start()
    try:
        assert entered.wait(timeout=1)
        supervisor.stop_engine()
        assert details(supervisor)["phase"] == "draining"
        assert engine.halted and engine.thread.is_alive()
    finally:
        release.set()
        worker.join(timeout=3)
    assert not worker.is_alive()
    assert observed_gates == [True], "a delayed engine resume must never open the independent control gate"
    assert bool(errors) is (not initial)
    assert engine.halted
    assert details(supervisor)["phase"] == "draining"
    assert supervisor._drain_requested
    assert engine.exit_calls == 0
    engine.positions.clear()
    supervisor.tick()
    assert details(supervisor)["phase"] == "stopped"


@pytest.mark.parametrize("failure_stage", ["factory", "start"])
def test_draining_start_failure_preserves_request_across_another_restart(environment, failure_stage):
    from bitget_ai_trade.supervisor import ControlError

    _, store, engines, _, _, make, _ = environment
    store.set_state("ui.lifecycle", {"phase": "draining", "drain_requested": True, "mode": "paper"})
    draining = make()
    original_factory = draining._factory

    def failing_factory(config, engine_store):
        if failure_stage == "factory":
            raise RuntimeError(f"constructor unavailable {SECRET}")
        engine = original_factory(config, engine_store)
        engine.start_error = f"start unavailable {SECRET}"
        return engine

    draining._factory = failing_factory
    with pytest.raises(ControlError):
        draining.start()
    assert details(draining)["phase"] == "draining"
    assert SECRET not in json.dumps(store.events(1000))
    restarted = make()
    assert details(restarted)["phase"] == "draining"
    with pytest.raises(ControlError):
        restarted.resume()
    restarted.start()
    assert engines[-1].halted_at_start is True
    assert details(restarted)["phase"] == "draining"
    restarted.tick()
    assert details(restarted)["phase"] == "stopped"


def test_blocked_strategy_change_keeps_status_and_independent_watchdog_available(environment):
    supervisor, _, _, _, now, *_ = environment
    engine = start_paper(environment)
    entered, release = threading.Event(), threading.Event()
    status_done, watchdog_done = threading.Event(), threading.Event()
    failures = []

    def blocked_switch(name):
        entered.set()
        if not release.wait(timeout=3):
            raise RuntimeError("test failed to release strategy switch")
        engine.strategy = name

    engine.switch_strategy = blocked_switch

    def switch():
        try:
            supervisor.switch_strategy("V004精选")
        except Exception as exc:
            failures.append(exc)

    strategy_worker = threading.Thread(target=switch)
    strategy_worker.start()
    status_worker = watchdog_worker = None
    try:
        assert entered.wait(timeout=1)
        supervisor._probe_started_ms = now[0]
        now[0] += 15001

        def status():
            supervisor.snapshot()
            status_done.set()

        def watchdog():
            supervisor._watchdog_tick()
            watchdog_done.set()

        status_worker = threading.Thread(target=status)
        watchdog_worker = threading.Thread(target=watchdog)
        status_worker.start()
        watchdog_worker.start()
        assert status_done.wait(timeout=1), "status cannot wait for the engine's strategy lock"
        assert watchdog_done.wait(timeout=1), "watchdog cannot wait for the engine's strategy lock"
        assert engine.halted
        assert strategy_worker.is_alive()
        assert "diagnostic_stale" in supervisor.snapshot()["monitoring"]["faults"]
    finally:
        release.set()
        for worker in (strategy_worker, status_worker, watchdog_worker):
            if worker is not None:
                worker.join(timeout=3)
        supervisor._probe_started_ms = None
    assert not failures
    supervisor.stop_engine()


def test_engine_order_position_and_alert_events_are_forwarded_once_without_raw_payload(environment):
    supervisor, *_ = environment
    engine = start_paper(environment)

    class RecordingNotifier:
        def __init__(self):
            self.events = []

        def enqueue(self, event):
            self.events.append(event)
            return True

        def snapshot(self):
            return {"enabled": True, "configured": True}

    notifier = RecordingNotifier()
    supervisor._notifier = notifier
    kinds = ("ORDER_STATE", "VENUE_POSITION_CLOSED", "EXCHANGE_ALERT")
    ids = [engine.store.event(kind, {"reason": SECRET, "api_secret": SECRET}, environment[4][0]) for kind in kinds]
    supervisor.tick()
    forwarded = [event for event in notifier.events if event["id"].startswith("engine:")]
    assert [event["kind"] for event in forwarded] == list(kinds)
    assert [event["category"] for event in forwarded] == ["orders", "positions", "alerts"]
    assert SECRET not in json.dumps(forwarded)
    assert all(any(event["id"].endswith(f":{identity}") for event in forwarded) for identity in ids)
    visible = [event for event in supervisor.snapshot()["events"] if event.get("source") == "engine"]
    assert {event["kind"] for event in visible}.issuperset(kinds)
    supervisor.tick()
    assert len([event for event in notifier.events if event["id"].startswith("engine:")]) == len(kinds)


def test_ai_state_version_tracks_exposure_and_confirmed_protection_but_not_price_noise(environment):
    supervisor, *_ = environment
    engine = start_paper(environment)
    original = engine.snapshot
    position = {"symbol": "BTCUSDT", "side": "多", "quantity": "1", "strategy": "V005",
                "stop_price": "90", "target_stop_price": "90", "confirmed_stop_price": "90",
                "protection_confirmed": True, "mark_price": "100"}

    def with_position():
        snapshot = original()
        snapshot["positions"] = [dict(position)]
        return snapshot

    previous = supervisor.snapshot()["state_version"]
    engine.snapshot = with_position
    supervisor.tick()
    exposure_version = supervisor.snapshot()["state_version"]
    assert exposure_version > previous
    position["mark_price"] = "101"
    supervisor.tick()
    assert supervisor.snapshot()["state_version"] == exposure_version
    position["quantity"] = "2"
    supervisor.tick()
    size_version = supervisor.snapshot()["state_version"]
    assert size_version > exposure_version
    position["confirmed_stop_price"] = "92"
    supervisor.tick()
    protection_version = supervisor.snapshot()["state_version"]
    assert protection_version > size_version
    engine.pending["order-1"] = object()
    supervisor.tick()
    order_version = supervisor.snapshot()["state_version"]
    assert order_version > protection_version
    engine.unknown = True
    supervisor.tick()
    assert supervisor.snapshot()["state_version"] > order_version


@pytest.mark.parametrize("kind", ["PAPER_LIMIT_SUBMITTED", "PAPER_LIMIT_CANCELLED", "PAPER_LIMIT_EXPIRED"])
def test_paper_limit_lifecycle_events_reach_orders_notification_category(environment, kind):
    supervisor, *_ = environment
    engine = start_paper(environment)
    forwarded = []

    class OrdersNotifier:
        def enqueue(self, event):
            forwarded.append(event)
            return True

        def snapshot(self):
            return {"enabled": True, "configured": True}

    supervisor._notifier = OrdersNotifier()
    identity = engine.store.event(kind, {"symbol": "SOLUSDT"}, environment[4][0])
    supervisor.tick()
    matched = [event for event in forwarded if event["id"] == f"engine:paper:{identity}"]
    assert len(matched) == 1, "placed, canceled and expired paper orders must honor the orders notification selection"
    assert matched[0]["category"] == "orders"


def test_engine_event_bursts_page_without_skipping_older_records(environment):
    supervisor = environment[0]
    start_paper(environment)
    recorded = []
    class Notifier:
        def enqueue(self,event):
            recorded.append(event)
        def snapshot(self):
            return {}
    supervisor._notifier = Notifier()
    for index in range(450):
        supervisor._engine_store.event("ORDER_STATE",{"index":index})
    for _ in range(3):
        supervisor.tick()
    forwarded = [e for e in recorded if e.get("kind")=="ORDER_STATE"]
    assert len(forwarded) == 450
    assert len({e["id"] for e in forwarded}) == 450


def test_idle_ui_can_close_without_erasing_persisted_draining(environment):
    supervisor, store, *_ = environment
    store.set_state("ui.lifecycle",{"phase":"draining","drain_requested":True})
    restored = environment[5]()
    restored.close()
    assert store.get_state("ui.lifecycle")["drain_requested"] is True


@pytest.mark.parametrize("legacy_draining", [False, True])
def test_default_live_and_legacy_drain_environment(tmp_path, legacy_draining):
    from bitget_ai_trade.supervisor import Supervisor, ControlError
    store = SQLiteStore(tmp_path / "ui.db")
    if legacy_draining:
        store.set_state("ui.connection", {"mode": "paper"})
        store.set_state("ui.lifecycle", {"phase": "draining", "drain_requested": True})
    supervisor = Supervisor(store, auto_monitor=False)
    try:
        assert supervisor.mode == ("paper" if legacy_draining else "live")
        if not legacy_draining:
            with pytest.raises(ControlError, match="凭证"):
                supervisor.start()
            assert supervisor._engine is None
    finally:
        store.close()
