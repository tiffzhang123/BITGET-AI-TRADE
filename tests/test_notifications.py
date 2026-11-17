"""Outbound robot tests use only injected transports, never real HTTP."""
import base64
import hashlib
import hmac
import json
import threading
from urllib.parse import parse_qs

import httpx
import pytest

from bitget_ai_trade.notifications import DingTalkNotifier

URL = "https://oapi.dingtalk.com/robot/send?access_token=test-private-token-4532"
SECRET = "test-private-signing-secret-6721"


def environment(**options):
    now = [100.0]
    requests = []
    responses = []
    statuses = []

    def handler(request):
        requests.append(request)
        result = responses.pop(0) if responses else httpx.Response(200, json={"errcode": 0})
        if isinstance(result, Exception):
            raise result
        return result

    notifier = DingTalkNotifier(transport=httpx.MockTransport(handler), auto_worker=False,
                               clock_ms=lambda: 123456789, monotonic=lambda: now[0],
                               on_status=statuses.append, **options)
    return notifier, now, requests, responses, statuses


def configure(notifier, **options):
    return notifier.configure(enabled=True, url=URL, secret=SECRET, **options)


def event(number=1, **options):
    return {"id": f"event:{number}", "kind": "CONTROL_STATE_CHANGED", "category": "selfcheck",
            "field": "check.public_stream", "before": "passed", "after": "failed", "reason": "连接已断开",
            **options}


def test_configuration_and_disabled_events_make_no_requests():
    notifier, _, requests, *_ = environment()
    assert not notifier.enqueue(event())
    configure(notifier)
    assert not requests
    assert not notifier.process_once()
    notifier.configure(enabled=False)
    assert not notifier.enqueue(event())
    with pytest.raises(RuntimeError):
        notifier.test()
    assert not requests


def test_signed_request_and_status_never_echo_secret():
    notifier, _, requests, _, statuses = environment()
    configure(notifier)
    assert notifier.enqueue(event(reason=f"{URL} {SECRET} access_token=test-private-token-4532"))
    assert notifier.process_once()
    assert len(requests) == 1
    request = requests[0]
    query = parse_qs(request.url.query.decode())
    expected = base64.b64encode(hmac.new(SECRET.encode(), f"123456789\n{SECRET}".encode(), hashlib.sha256).digest()).decode()
    assert query["timestamp"] == ["123456789"] and query["sign"] == [expected]
    assert query["access_token"] == ["test-private-token-4532"]
    exported = json.dumps(statuses) + json.dumps(notifier.snapshot()) + request.content.decode()
    for private in (URL, SECRET, "test-private-token-4532"):
        assert private not in exported
    assert notifier.snapshot()["sent"] == 1
    assert request.url.host == "oapi.dingtalk.com"


@pytest.mark.parametrize("url", [
    "http://oapi.dingtalk.com/robot/send?access_token=x", "https://evil.example/robot/send?access_token=x",
    "https://oapi.dingtalk.com.evil.example/robot/send?access_token=x",
    "https://user:pass@oapi.dingtalk.com/robot/send?access_token=x",
    "https://oapi.dingtalk.com:444/robot/send?access_token=x",
    "https://oapi.dingtalk.com/robot/send?access_token=x#fragment",
    "https://oapi.dingtalk.com/robot/send?access_token=x&access_token=y",
    "https://oapi.dingtalk.com/robot/send?access_token=x&redirect=evil", "https://oapi.dingtalk.com/robot/send",
])
def test_destination_is_strict_allowlist(url):
    notifier, _, requests, *_ = environment()
    with pytest.raises(ValueError):
        notifier.configure(enabled=True, url=url, secret=SECRET)
    assert not requests
    assert not notifier.snapshot()["configured"]


def test_bounded_queue_and_duplicate_ids_do_not_send_twice():
    notifier, _, requests, *_ = environment(max_queue=2, min_interval=0)
    configure(notifier)
    assert notifier.enqueue(event(1))
    assert not notifier.enqueue(event(1))
    assert notifier.enqueue(event(2))
    assert not notifier.enqueue(event(3))
    assert notifier.snapshot()["queued"] == 2
    assert notifier.snapshot()["dropped"] == 1
    assert notifier.process_once() and notifier.process_once()
    assert not notifier.enqueue(event(1))
    assert len(requests) == 2


def test_minimum_interval_and_retry_after_backoff():
    notifier, now, requests, responses, statuses = environment(min_interval=3)
    configure(notifier)
    responses.append(httpx.Response(429, headers={"Retry-After": "10"}, text=SECRET))
    notifier.enqueue(event(1))
    notifier.enqueue(event(2))
    assert notifier.process_once()
    assert len(requests) == 1 and statuses[0]["retrying"]
    now[0] += 9
    assert not notifier.process_once()
    now[0] += 1
    assert notifier.process_once()
    assert len(requests) == 2
    assert not notifier.process_once()
    now[0] += 3
    assert notifier.process_once()
    assert len(requests) == 3
    assert SECRET not in json.dumps(statuses)


def test_transport_fault_has_bounded_retries_and_sanitized_status():
    notifier, now, requests, responses, statuses = environment(max_attempts=3, min_interval=0)
    configure(notifier)
    responses.extend([RuntimeError(f"failed {URL} {SECRET}") for _ in range(3)])
    notifier.enqueue(event())
    for delay in (0, 2, 4):
        now[0] += delay
        assert notifier.process_once()
    assert len(requests) == 3
    assert not notifier.process_once()
    assert notifier.snapshot()["queued"] == 0
    assert notifier.snapshot()["dropped"] == 1
    assert not statuses[-1]["retrying"]
    assert URL not in json.dumps(statuses) and SECRET not in json.dumps(statuses)


@pytest.mark.parametrize("response,code", [
    (httpx.Response(302, headers={"Location": "https://evil.example"}), "http_rejected"),
    (httpx.Response(401, text=SECRET), "http_rejected"),
    (httpx.Response(200, text="not-json"), "invalid_response"),
    (httpx.Response(200, text="x" * 65537), "invalid_response"),
    (httpx.Response(200, json={"errcode": 310000, "errmsg": SECRET}), "robot_rejected"),
    (httpx.Response(200, json={"errcode": False}), "robot_rejected"),
])
def test_redirect_rejection_and_malformed_robot_responses(response, code):
    notifier, _, requests, responses, statuses = environment()
    configure(notifier)
    responses.append(response)
    notifier.enqueue(event())
    assert notifier.process_once()
    assert len(requests) == 1
    assert notifier.snapshot()["last_error"] == code
    assert notifier.snapshot()["queued"] == 0
    assert SECRET not in json.dumps(statuses)


def test_reconfiguration_discards_old_queue_and_categories_apply():
    notifier, _, requests, *_ = environment()
    configure(notifier)
    notifier.enqueue(event())
    configure(notifier, event_types=["orders", "risk"])
    assert notifier.snapshot()["queued"] == 0
    assert not notifier.enqueue(event(2))
    assert notifier.enqueue(event(3, category="trading"))
    assert notifier.process_once()
    assert len(requests) == 1


def test_test_button_bypasses_selected_categories_but_requires_enabled():
    notifier, _, requests, *_ = environment()
    configure(notifier, event_types=[])
    assert notifier.test().startswith("test:")
    assert notifier.process_once()
    assert len(requests) == 1
    assert "NOTIFICATION_TEST" in requests[0].content.decode()


def test_stop_clears_sensitive_configuration_and_queue():
    notifier, _, requests, *_ = environment()
    configure(notifier)
    notifier.enqueue(event())
    notifier.stop()
    assert not notifier.process_once()
    assert not notifier.snapshot()["configured"]
    assert not notifier.snapshot()["enabled"]
    assert notifier.snapshot()["queued"] == 0
    assert not requests
    with pytest.raises(RuntimeError):
        configure(notifier)


def test_worker_is_single_independent_thread_and_callback_fault_isolated():
    delivered = threading.Event()
    thread_names = []

    def handler(request):
        thread_names.append(threading.current_thread().name)
        delivered.set()
        return httpx.Response(200, json={"errcode": 0})

    def failing_callback(status):
        raise RuntimeError("local callback unavailable")

    notifier = DingTalkNotifier(transport=httpx.MockTransport(handler), min_interval=0, on_status=failing_callback)
    configure(notifier)
    worker = notifier._worker
    configure(notifier)
    assert notifier._worker is worker
    notifier.enqueue(event())
    assert delivered.wait(timeout=2)
    notifier.stop()
    assert not worker.is_alive()
    assert thread_names == ["dingtalk-outbound"]


def test_malformed_local_event_and_selection_are_rejected_without_transport():
    notifier, _, requests, *_ = environment()
    with pytest.raises(ValueError):
        configure(notifier, event_types=[["orders"]])
    configure(notifier)
    assert not notifier.enqueue(event(category=["orders"]))
    assert not notifier.enqueue(event(id={"secret": SECRET}))
    assert not requests


def test_ui_category_aliases_match_monitoring_categories_in_both_directions():
    notifier, _, requests, *_ = environment(min_interval=0)
    configure(notifier, event_types=["trading", "risk"])
    assert notifier.enqueue(event(1, category="orders"))
    assert notifier.enqueue(event(2, category="positions"))
    assert notifier.enqueue(event(3, category="alerts"))
    assert notifier.process_once() and notifier.process_once() and notifier.process_once()
    assert len(requests) == 3
