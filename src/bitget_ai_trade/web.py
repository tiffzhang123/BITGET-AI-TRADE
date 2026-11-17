"""Local dashboard. Trading authority remains exclusively in the runtime."""

from __future__ import annotations

import asyncio
import hmac
import inspect
import json
import os
import secrets
from pathlib import Path
from typing import Annotated, Any, Literal
from urllib.parse import parse_qs, urlsplit

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, SecretStr, model_validator
from starlette.concurrency import run_in_threadpool
from starlette.middleware.trustedhost import TrustedHostMiddleware

STRATEGIES = ("V004精选", "V005")
TOKEN_ENV = "BITGET_DASHBOARD_TOKEN"
DEFAULT_HOST = "127.0.0.1"
_SECRET_KEYS = (
    "secret",
    "token",
    "password",
    "passphrase",
    "apikey",
    "accesskey",
    "privatekey",
    "credential",
    "authorization",
)


def _sanitize(value: Any) -> Any:
    """Defense in depth: runtime status must never serialize credential fields."""
    if isinstance(value, dict):
        return {
            str(key): _sanitize(item)
            for key, item in value.items()
            if str(key).lower().replace("_", "").replace("-", "") not in {"url", "webhook", "webhookurl"}
            if not any(part in str(key).lower().replace("_", "").replace("-", "") for part in _SECRET_KEYS)
        }
    if isinstance(value, (tuple, list)):
        return [_sanitize(item) for item in value]
    return value


async def _resolve(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


class StrategyRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    strategy: str


class ConnectionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["paper", "demo", "live"]
    symbols: list[Annotated[str, Field(pattern=r"^[A-Z0-9]{2,40}USDT$")]] = Field(
        default_factory=list, max_length=1000
    )
    api_key: SecretStr = Field(default=SecretStr(""), max_length=512, repr=False)
    api_secret: SecretStr = Field(default=SecretStr(""), max_length=512, repr=False)
    passphrase: SecretStr = Field(default=SecretStr(""), max_length=512, repr=False)


class NotificationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool = Field(strict=True)
    url: SecretStr = Field(default=SecretStr(""), max_length=2048, repr=False)
    secret: SecretStr = Field(default=SecretStr(""), max_length=512, repr=False)
    event_types: list[Literal["orders", "positions", "selfcheck", "disconnect", "alerts"]] = Field(
        default_factory=lambda: ["orders", "positions", "selfcheck", "disconnect", "alerts"], max_length=5
    )

    @model_validator(mode="after")
    def allowed_destination(self):
        url = self.url.get_secret_value()
        if not url and not self.enabled:
            return self
        try:
            parsed = urlsplit(url)
            valid = (
                parsed.scheme == "https"
                and parsed.hostname == "oapi.dingtalk.com"
                and parsed.port in (None, 443)
                and parsed.path == "/robot/send"
                and not parsed.username
                and not parsed.password
                and not parsed.fragment
                and bool(parse_qs(parsed.query).get("access_token", [""])[0].strip())
            )
        except ValueError:
            valid = False
        if not valid:
            raise ValueError("钉钉地址必须为带 token 的官方 HTTPS 机器人地址")
        return self


class AIRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool = Field(strict=True)
    base_url: SecretStr = Field(default=SecretStr(""), max_length=2048, repr=False)
    model: str = Field(default="", max_length=128)
    api_key: SecretStr = Field(default=SecretStr(""), max_length=512, repr=False)
    mode: Literal["read_only", "bounded_control"] = "read_only"


def create_app(runtime: Any = None) -> FastAPI:
    """Build a loopback UI; callers should bind uvicorn to DEFAULT_HOST.

    ``runtime`` supplies snapshot(), switch_strategy(name), halt(), and mode.
    An unconfigured token disables every mutation, including emergency halt.
    """
    app = FastAPI(title="Bitget 策略观察台", docs_url=None, redoc_url=None, openapi_url=None)
    # Reject DNS rebinding through attacker-controlled hostnames on the loopback listener.
    app.add_middleware(
        TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost", "::1"], www_redirect=False
    )

    @app.exception_handler(RequestValidationError)
    async def invalid_request(_request: Request, _exc: RequestValidationError):
        # FastAPI's default 422 includes input/ctx, which can echo submitted credentials.
        return JSONResponse(status_code=422, content={"detail": "请求格式无效，请检查模式、合约和表单字段"})

    async def invoke(method, *args, **kwargs):
        if inspect.iscoroutinefunction(method):
            return await method(*args, **kwargs)
        return await _resolve(await run_in_threadpool(method, *args, **kwargs))

    @app.middleware("http")
    async def security_headers(request: Request, call_next):
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["X-Frame-Options"] = "DENY"
        return response

    async def snapshot() -> dict[str, Any]:
        if runtime is None:
            return {
                "mode": "offline",
                "strategy": None,
                "live_ready": False,
                "halted": False,
                "account": {"wallet": None, "equity": None, "used_margin": None, "free_margin": None},
                "costs": {"fees": None, "funding": None, "slippage": None, "source": None, "known": False},
                "positions": [],
                "orders": [],
                "alerts": [],
                "events": [],
                "feed": {"status": "disconnected"},
                "equity_curve": [],
                "maturity": {"adapter": "未连接", "nautilus": "未连接"},
                "supervisor": {
                    "phase": "unconfigured",
                    "running": False,
                    "selected_strategy": None,
                    "selected_mode": "paper",
                    "last_sync_ms": None,
                    "sync_age_ms": None,
                    "failed_checks": [],
                    "checks": [],
                    "api_configured": False,
                    "key_hint": None,
                    "last_transition_ms": None,
                },
                "controls": {
                    "can_start": False,
                    "can_stop": False,
                    "can_pause": False,
                    "can_resume": False,
                    "stop_blockers": [],
                },
            }
        try:
            result = await invoke(runtime.snapshot)
            if not isinstance(result, dict):
                raise TypeError("Invalid runtime snapshot")
            clean = _sanitize(jsonable_encoder(result))
            # Validate before an SSE stream is opened; never expose exceptions or reprs.
            json.dumps(clean, allow_nan=False)
            return clean
        except Exception:  # noqa: BLE001 -- status errors must never disclose credentials in exception text
            raise HTTPException(503, "运行状态暂不可用") from None

    def authorize(request: Request) -> None:
        # Browsers send Origin for cross-origin mutations. Require an exact local origin.
        origin = request.headers.get("origin")
        if origin:
            try:
                parsed = urlsplit(origin)
                expected = urlsplit(str(request.base_url))
            except ValueError:
                raise HTTPException(403, "无效的请求来源") from None
            if (
                parsed.scheme not in ("http", "https")
                or parsed.hostname not in ("127.0.0.1", "localhost", "::1")
                or parsed.scheme != expected.scheme
                or parsed.netloc.lower() != expected.netloc.lower()
                or parsed.path not in ("", "/")
                or parsed.query
                or parsed.fragment
                or parsed.username
                or parsed.password
            ):
                raise HTTPException(403, "仅允许本机同源操作")
        if request.headers.get("sec-fetch-site") in ("cross-site", "same-site"):
            raise HTTPException(403, "仅允许同源操作")
        expected_token = os.environ.get(TOKEN_ENV, "")
        if not expected_token:
            raise HTTPException(503, "控制接口未启用：请在本机配置 BITGET_DASHBOARD_TOKEN")
        bearer = request.headers.get("authorization", "")
        supplied = (
            bearer[7:] if bearer.startswith("Bearer ") else request.headers.get("x-dashboard-token", "")
        )
        if not supplied or not hmac.compare_digest(supplied.encode(), expected_token.encode()):
            raise HTTPException(401, "控制口令无效")
        if runtime is None:
            raise HTTPException(503, "尚未连接运行实例")

    @app.get("/", response_class=HTMLResponse)
    async def index():
        nonce = secrets.token_urlsafe(24)
        html = Path(__file__).with_name("static").joinpath("dashboard.html").read_text(encoding="utf-8")
        response = HTMLResponse(html.replace("__NONCE__", nonce))
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; script-src 'nonce-"
            + nonce
            + "'; style-src 'nonce-"
            + nonce
            + "'; connect-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'"
        )
        return response

    @app.get("/api/status")
    async def status():
        return await snapshot()

    @app.get("/api/monitoring/observation")
    async def read_observation(request: Request):
        # This separate read credential cannot authorize any mutation endpoint.
        expected = os.environ.get("BITGET_MONITOR_READ_TOKEN", "")
        supplied = request.headers.get("x-monitor-read-token", "")
        if not expected:
            raise HTTPException(503, "只读监测接口未配置独立口令")
        if not supplied or not hmac.compare_digest(supplied.encode(),expected.encode()):
            raise HTTPException(401, "只读监测口令无效")
        from .monitoring import observation
        import time
        current = await snapshot()
        return observation(current, current.get("state_version",0),time.time_ns()//1_000_000)

    @app.get("/api/events")
    async def events(request: Request):
        initial = await snapshot()

        async def stream():
            current = initial
            while not await request.is_disconnected():
                yield (
                    "event: status\ndata: "
                    + json.dumps(current, ensure_ascii=False, allow_nan=False)
                    + "\n\n"
                )
                await asyncio.sleep(1)
                try:
                    current = await snapshot()
                except HTTPException:
                    yield 'event: unavailable\ndata: {"detail":"运行状态暂不可用"}\n\n'
                    return

        return StreamingResponse(
            stream(), media_type="text/event-stream", headers={"X-Accel-Buffering": "no"}
        )

    @app.post("/api/connection", dependencies=[Depends(authorize)])
    async def configure_connection(body: ConnectionRequest):
        configure = getattr(runtime, "configure_connection", None)
        if not callable(configure):
            raise HTTPException(409, "当前实例不支持连接管理，请使用管理服务启动页面")
        try:
            await invoke(
                configure,
                mode=body.mode,
                symbols=body.symbols or ["all"],
                api_key=body.api_key.get_secret_value(),
                api_secret=body.api_secret.get_secret_value(),
                passphrase=body.passphrase.get_secret_value(),
            )
        except (ValueError, RuntimeError):
            raise HTTPException(409, "连接配置未应用，请查看自检结果并确认引擎已安全停止") from None
        return {"ok": True, "action": "connection"}

    async def lifecycle(method_name: str, message: str):
        method = getattr(runtime, method_name, None)
        if not callable(method):
            raise HTTPException(409, "当前实例不支持此管理操作")
        try:
            await invoke(method)
        except (ValueError, RuntimeError):
            raise HTTPException(409, message) from None
        return {"ok": True, "action": method_name}

    @app.post("/api/start", dependencies=[Depends(authorize)])
    async def start():
        return await lifecycle("start", "无法开始运行，请检查连接配置与自检失败项")

    @app.post("/api/stop", dependencies=[Depends(authorize)])
    async def stop():
        return await lifecycle("stop_engine", "当前无法安全停止，请查看停止阻断原因")

    @app.post("/api/resume", dependencies=[Depends(authorize)])
    async def resume():
        return await lifecycle("resume", "当前无法恢复，请检查自检结果、同步状态与连接")

    @app.post("/api/notifications", dependencies=[Depends(authorize)])
    async def configure_notifications(body: NotificationRequest):
        configure = getattr(runtime, "configure_notifications", None)
        if not callable(configure):
            raise HTTPException(409, "当前实例不支持通知配置")
        try:
            await invoke(
                configure,
                enabled=body.enabled,
                url=body.url.get_secret_value(),
                secret=body.secret.get_secret_value(),
                event_types=body.event_types,
            )
        except (ValueError, RuntimeError):
            raise HTTPException(409, "通知配置未应用，请检查官方机器人地址与签名配置") from None
        return {"ok": True, "action": "notifications"}

    @app.post("/api/notifications/test", dependencies=[Depends(authorize)])
    async def test_notifications():
        return await lifecycle("test_notification", "测试通知未发送，请检查通知状态；交易运行不受影响")

    @app.post("/api/monitoring", dependencies=[Depends(authorize)])
    async def configure_monitoring(body: AIRequest):
        configure = getattr(runtime, "configure_ai", None)
        if not callable(configure):
            raise HTTPException(409, "当前实例不支持AI监测配置")
        try:
            await invoke(configure, enabled=body.enabled, base_url=body.base_url.get_secret_value(),
                         model=body.model, api_key=body.api_key.get_secret_value(), mode=body.mode)
        except (ValueError, RuntimeError):
            raise HTTPException(409, "AI配置未应用，请检查供应商地址、模型与凭证") from None
        return {"ok": True, "action": "monitoring"}

    @app.post("/api/monitoring/test", dependencies=[Depends(authorize)])
    async def test_monitoring():
        return await lifecycle("test_ai", "模型兼容性测试未排队，请先显式配置并启用AI观察")

    @app.post("/api/strategy", dependencies=[Depends(authorize)])
    async def switch_strategy(body: StrategyRequest, request: Request):
        if body.strategy not in STRATEGIES:
            raise HTTPException(422, "策略仅支持 V004精选 或 V005")
        try:
            await invoke(runtime.switch_strategy, body.strategy)
        except (ValueError, RuntimeError):
            raise HTTPException(409, "当前状态不允许切换策略") from None
        return {"ok": True, "strategy": body.strategy, "applies_to": "new_signals_only"}

    @app.post("/api/halt", dependencies=[Depends(authorize)])
    async def halt(request: Request):
        try:
            await invoke(runtime.halt)
        except (ValueError, RuntimeError):
            raise HTTPException(409, "暂停操作未完成，请检查本机运行日志") from None
        return {"ok": True, "halted": True}

    return app
