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
