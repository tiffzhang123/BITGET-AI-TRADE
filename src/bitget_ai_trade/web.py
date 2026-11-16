"""Local dashboard. Trading authority remains exclusively in the runtime."""

from __future__ import annotations

import asyncio
import hmac
import inspect
import json
import os
import secrets
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict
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
            }
        try:
            result = await _resolve(runtime.snapshot())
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

    @app.post("/api/strategy")
    async def switch_strategy(body: StrategyRequest, request: Request):
        authorize(request)
        if body.strategy not in STRATEGIES:
            raise HTTPException(422, "策略仅支持 V004精选 或 V005")
        try:
            await _resolve(runtime.switch_strategy(body.strategy))
        except (ValueError, RuntimeError):
            raise HTTPException(409, "当前状态不允许切换策略") from None
        return {"ok": True, "strategy": body.strategy, "applies_to": "new_signals_only"}

    @app.post("/api/halt")
    async def halt(request: Request):
        authorize(request)
        try:
            await _resolve(runtime.halt())
        except (ValueError, RuntimeError):
            raise HTTPException(409, "暂停操作未完成，请检查本机运行日志") from None
        return {"ok": True, "halted": True}

    return app
