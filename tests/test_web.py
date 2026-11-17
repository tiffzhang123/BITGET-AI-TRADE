"""Control boundaries and safe dashboard rendering, with no exchange access."""

import json

import pytest
from fastapi import Request
from fastapi.testclient import TestClient

from bitget_ai_trade.web import create_app


class FakeRuntime:
    mode = "paper"

    def __init__(self):
        self.strategy = "V004精选"
        self.halted = False
        self.calls = []

    def snapshot(self):
        return {
            "mode": self.mode,
            "strategy": self.strategy,
            "halted": self.halted,
            "account": {"equity": 123.4},
            "positions": [{"symbol": "BTCUSDT", "strategy": "V004精选"}],
            "api_key": "do-not-expose",
            "config": {"apiSecret": "hidden", "passphrase": "hidden"},
        }

    def switch_strategy(self, name):
        self.calls.append(("strategy", name))
        self.strategy = name

    def halt(self):
        self.calls.append(("halt",))
        self.halted = True


@pytest.fixture
def runtime():
    return FakeRuntime()


@pytest.fixture
def client(runtime, monkeypatch):
    monkeypatch.setenv("BITGET_DASHBOARD_TOKEN", "local-control")
    return TestClient(create_app(runtime), base_url="http://127.0.0.1:8787")


AUTH = {"X-Dashboard-Token": "local-control"}


class FakeSupervisor(FakeRuntime):
    def configure_connection(self, mode, symbols, api_key, api_secret, passphrase):
        self.calls.append(("configure", mode, symbols))
        self.private_values = (api_key, api_secret, passphrase)

    def start(self):
        self.calls.append(("start",))

    def stop_engine(self):
        self.calls.append(("stop_engine",))
        return {"private_value": "must-not-echo-supervisor-return"}

    def resume(self):
        self.calls.append(("resume",))

    def configure_notifications(self, **body):
        self.calls.append(("notifications", body["enabled"], body["event_types"]))
        self.notification_private = (body["url"], body["secret"])

    def test_notification(self):
        self.calls.append(("test_notification",))


@pytest.fixture
def managed(monkeypatch):
    monkeypatch.setenv("BITGET_DASHBOARD_TOKEN", "local-control")
    supervisor = FakeSupervisor()
    return supervisor, TestClient(create_app(supervisor), base_url="http://127.0.0.1:8787")


def test_status_and_html_do_not_expose_secrets(client):
    status = client.get("/api/status")
    assert status.status_code == 200
    assert status.json()["account"]["equity"] == 123.4
    assert "do-not-expose" not in status.text and "hidden" not in status.text
    assert "no-store" in status.headers["cache-control"]
    html = client.get("/")
    assert html.status_code == 200
    assert "策略观察台" in html.text
    assert "__NONCE__" not in html.text
    assert "script-src 'nonce-" in html.headers["content-security-policy"]
    assert "https://" not in html.text and "http://" not in html.text
    assert "local-control" not in html.text


@pytest.mark.parametrize("path,body", [("/api/strategy", {"strategy": "V005"}), ("/api/halt", None)])
def test_mutations_require_auth(client, runtime, path, body):
    assert client.post(path, json=body).status_code == 401
    assert client.post(path, json=body, headers={"X-Dashboard-Token": "wrong"}).status_code == 401
    assert runtime.calls == []


@pytest.mark.parametrize(
    "path",
    [
        "/api/connection",
        "/api/start",
        "/api/stop",
        "/api/resume",
        "/api/notifications",
        "/api/notifications/test",
    ],
)
def test_management_routes_require_auth_and_same_origin(managed, path):
    supervisor, client = managed
    body = (
        {"mode": "paper"}
        if path.endswith("connection")
        else {"enabled": False}
        if path.endswith("notifications")
        else None
    )
    assert client.post(path, json=body).status_code == 401
    assert client.post(path, json=body, headers={**AUTH, "Origin": "https://evil.example"}).status_code == 403
    assert supervisor.calls == []


def test_connection_secrets_only_reach_backend_memory(managed):
    supervisor, client = managed
    body = {
        "mode": "demo",
        "symbols": ["BTCUSDT", "ETHUSDT"],
        "api_key": "key-private-sentinel",
        "api_secret": "secret-private-sentinel",
        "passphrase": "pass-private-sentinel",
    }
    response = client.post("/api/connection", json=body, headers=AUTH)
    assert response.status_code == 200
    assert supervisor.calls == [("configure", "demo", ["BTCUSDT", "ETHUSDT"])]
    assert supervisor.private_values == tuple(
        body[field] for field in ("api_key", "api_secret", "passphrase")
    )
    for value in supervisor.private_values:
        assert value not in response.text
        assert value not in client.get("/api/status").text


@pytest.mark.parametrize(
    "body",
    [
        {"mode": "unexpected-secret-sentinel", "api_secret": "validation-secret-sentinel"},
        {"mode": "live", "api_secret": {"nested": "validation-secret-sentinel"}},
        {"mode": "live", "symbols": ["validation-secret-sentinel"], "passphrase": "hidden"},
        {"mode": "paper", "unexpected": "validation-secret-sentinel"},
    ],
)
def test_invalid_connection_never_echoes_credentials_or_validation_input(managed, body):
    supervisor, client = managed
    response = client.post("/api/connection", json=body, headers=AUTH)
    assert response.status_code == 422
    assert response.json() == {"detail": "请求格式无效，请检查模式、合约和表单字段"}
    assert "sentinel" not in response.text and "input" not in response.text and "ctx" not in response.text
    assert supervisor.calls == []


def test_management_lifecycle_and_safe_draining_acceptance(managed):
    supervisor, client = managed
    for path in ("start", "stop", "resume"):
        response = client.post("/api/" + path, headers=AUTH)
        assert response.status_code == 200
        assert "must-not-echo" not in response.text
    assert supervisor.calls == [("start",), ("stop_engine",), ("resume",)]


def test_supervisor_exception_never_echoes_untrusted_secret(managed):
    supervisor, client = managed

    def fail():
        raise RuntimeError("untrusted-api-secret-must-remain-private")

    supervisor.start = fail
    response = client.post("/api/start", headers=AUTH)
    assert response.status_code == 409
    assert "untrusted-api-secret" not in response.text


def test_management_page_has_permanent_status_and_no_credential_storage(client):
    html = client.get("/").text
    assert "position:sticky" in html
    for text in ("已保存 · 新信号策略", "自检 · 通过 / 失败", "现有仓位所属策略", "安全停止（等待退出）"):
        assert text in html
    assert "history.replaceState" in html
    assert "localStorage" not in html and "sessionStorage" not in html and "document.cookie" not in html
    assert 'id="api-key" type="password"' in html
    assert 'id="api-secret" type="password"' in html
    assert 'id="api-passphrase" type="password"' in html
    assert "clearCredentials();action('/api/connection',body)" in html


def test_notification_config_does_not_send_test_or_echo_secrets(managed):
    supervisor, client = managed
    url = "https://oapi.dingtalk.com/robot/send?access_token=private-ding-sentinel"
    body = {
        "enabled": True,
        "url": url,
        "secret": "private-signature-sentinel",
        "event_types": ["orders", "alerts"],
    }
    response = client.post("/api/notifications", json=body, headers=AUTH)
    assert response.status_code == 200
    assert supervisor.calls == [("notifications", True, ["orders", "alerts"])]
    assert supervisor.notification_private == (url, body["secret"])
    assert "sentinel" not in response.text
    assert client.post("/api/notifications/test", headers=AUTH).status_code == 200
    assert supervisor.calls[-1] == ("test_notification",)


@pytest.mark.parametrize(
    "url",
    [
        "http://oapi.dingtalk.com/robot/send?access_token=private-sentinel",
        "https://evil.example/robot/send?access_token=private-sentinel",
        "https://oapi.dingtalk.com.evil.example/robot/send?access_token=private-sentinel",
        "https://oapi.dingtalk.com/other?access_token=private-sentinel",
        "https://oapi.dingtalk.com/robot/send",
        "https://oapi.dingtalk.com:444/robot/send?access_token=private-sentinel",
    ],
)
def test_notification_destination_validation_does_not_echo_url(managed, url):
    supervisor, client = managed
    response = client.post(
        "/api/notifications", headers=AUTH, json={"enabled": True, "url": url, "secret": "private-signature"}
    )
    assert response.status_code == 422
    assert "private" not in response.text and "input" not in response.text
    assert supervisor.calls == []


def test_notification_fields_mask_and_redact_from_state(client, runtime):
    original = runtime.snapshot
    runtime.snapshot = lambda: {
        **original(),
        "notifications": {
            "enabled": True,
            "url": "private-url-sentinel",
            "secret": "private-secret-sentinel",
        },
    }
    assert "sentinel" not in client.get("/api/status").text
    html = client.get("/").text
    assert 'id="notification-url" type="password"' in html
    assert 'id="notification-secret" type="password"' in html
    assert "clearNotificationCredentials();notificationAction('/api/notifications',body)" in html


def test_missing_token_disables_mutations(client, runtime, monkeypatch):
    monkeypatch.delenv("BITGET_DASHBOARD_TOKEN")
    assert client.post("/api/halt", headers=AUTH).status_code == 503
    assert runtime.calls == []


@pytest.mark.parametrize(
    "origin", ["https://evil.example", "null", "http://127.0.0.1:9999", "http://[invalid"]
)
def test_cross_origin_rejected_even_with_token(client, runtime, origin):
    response = client.post("/api/halt", headers={**AUTH, "Origin": origin})
    assert response.status_code == 403
    assert runtime.calls == []


def test_same_site_fetch_rejected(client, runtime):
    response = client.post("/api/halt", headers={**AUTH, "Sec-Fetch-Site": "same-site"})
    assert response.status_code == 403
    assert runtime.calls == []


def test_strategy_switch_and_halt_are_only_controls(client, runtime):
    response = client.post(
        "/api/strategy", json={"strategy": "V005"}, headers={**AUTH, "Origin": "http://127.0.0.1:8787"}
    )
    assert response.status_code == 200
    assert response.json()["applies_to"] == "new_signals_only"
    assert runtime.calls == [("strategy", "V005")]
    assert client.get("/api/status").json()["positions"][0]["strategy"] == "V004精选"
    assert client.post("/api/halt", headers={"Authorization": "Bearer local-control"}).status_code == 200
    assert runtime.halted
    assert client.post("/api/order", headers=AUTH).status_code == 404


def test_invalid_strategy_never_calls_runtime(client, runtime):
    assert client.post("/api/strategy", json={"strategy": "other"}, headers=AUTH).status_code == 422
    assert (
        client.post(
            "/api/strategy", json={"strategy": "V005", "close_positions": True}, headers=AUTH
        ).status_code
        == 422
    )
    assert runtime.calls == []


def test_offline_does_not_invent_balance(monkeypatch):
    monkeypatch.setenv("BITGET_DASHBOARD_TOKEN", "local-control")
    client = TestClient(create_app(), base_url="http://127.0.0.1")
    state = client.get("/api/status").json()
    assert state["mode"] == "offline"
    assert all(value is None for value in state["account"].values())
    assert state["positions"] == state["orders"] == state["equity_curve"] == []
    assert client.post("/api/halt", headers=AUTH).status_code == 503


def test_snapshot_failure_has_safe_error(runtime):
    def failed():
        raise RuntimeError("API secret must remain private")

    runtime.snapshot = failed
    response = TestClient(create_app(runtime), base_url="http://127.0.0.1").get("/api/status")
    assert response.status_code == 503
    assert "API secret" not in response.text


def test_foreign_host_is_rejected(client):
    assert client.get("/api/status", headers={"Host": "evil.example"}).status_code == 400


def test_costs_preserve_accounting_provenance_without_fabricating_zero(client, runtime):
    original = runtime.snapshot
    costs = {
        "fees": "12.34",
        "funding": "-2.50",
        "slippage": None,
        "source": "Bitget真实成交/账户账单",
        "known": False,
    }
    runtime.snapshot = lambda: {**original(), "costs": costs}
    assert client.get("/api/status").json()["costs"] == costs
    html = client.get("/").text
    assert "已产生手续费" in html and "资金费" in html and "滑点" in html
    assert "待对账" in html
    offline = TestClient(create_app(), base_url="http://127.0.0.1").get("/api/status").json()["costs"]
    assert offline["known"] is False
    assert offline["fees"] is offline["funding"] is offline["slippage"] is None


def test_sse_contains_sanitized_live_status(client, monkeypatch):
    checks = iter([False, True])

    async def disconnected(self):
        return next(checks, True)

    monkeypatch.setattr(Request, "is_disconnected", disconnected)
    response = client.get("/api/events")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    event, data = response.text.strip().split("\n")
    assert event == "event: status"
    assert json.loads(data.removeprefix("data: "))["strategy"] == "V004精选"
    assert "do-not-expose" not in response.text


def test_external_monitor_uses_separate_read_only_token(client, monkeypatch):
    monkeypatch.setenv("BITGET_MONITOR_READ_TOKEN", "separate-observer")
    assert client.get("/api/monitoring/observation").status_code == 401
    response = client.get("/api/monitoring/observation", headers={"X-Monitor-Read-Token":"separate-observer"})
    assert response.status_code == 200
    assert response.json()["mode"] == "paper"
    assert "separate-observer" not in response.text and "do-not-expose" not in response.text
    assert "positions" not in response.json() and "position_count" in response.json()
    assert client.post("/api/halt",headers={"X-Dashboard-Token":"separate-observer"}).status_code == 401


def test_external_monitor_disabled_without_read_configuration(client, monkeypatch):
    monkeypatch.delenv("BITGET_MONITOR_READ_TOKEN",raising=False)
    assert client.get("/api/monitoring/observation").status_code == 503
