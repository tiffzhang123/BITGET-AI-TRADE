"""Paper venue and bounded, signed classic-account Bitget REST primitives.

No official Nautilus adapter is claimed. Mutating REST requests remain gated by
live readiness; public/private reads and deterministic paper fills are usable.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import Any, Protocol
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .execution import (
    ExecutionBlocked,
    Fill,
    LiveReadiness,
    OrderIntent,
    OrderSnapshot,
    RateLimited,
    StopConfirmation,
    Store,
    UnknownOutcome,
    VenueRejected,
    assert_live_ready,
    decimal,
    record,
)


@dataclass(frozen=True)
class Credentials:
    key: str = field(repr=False)
    secret: str = field(repr=False)
    passphrase: str = field(repr=False)


@dataclass(frozen=True)
class HttpResponse:
    status: int
    body: dict


class Transport(Protocol):
    def __call__(self, method: str, path: str, headers: dict[str, str], body: str, timeout: float) -> HttpResponse: ...


def urllib_transport(method: str, path: str, headers: dict[str, str], body: str, timeout: float) -> HttpResponse:
    request = Request("https://api.bitget.com" + path, data=body.encode() if body else None,
                      headers=headers, method=method)
    try:
        with urlopen(request, timeout=timeout) as response:
            return HttpResponse(response.status, json.loads(response.read()))
    except HTTPError as exc:
        try:
            payload = json.loads(exc.read())
        except (ValueError, OSError):
            payload = {}
        return HttpResponse(exc.code, payload)
    except (URLError, TimeoutError, OSError, ValueError) as exc:
        # Do not embed a request, response, header or credential in the error.
        raise UnknownOutcome("transport failed: " + type(exc).__name__) from None


def sign_request(secret: str, timestamp: str, method: str, request_path: str, body: str = "") -> str:
    message = timestamp + method.upper() + request_path + body
    return base64.b64encode(hmac.new(secret.encode(), message.encode(), hashlib.sha256).digest()).decode()


class BitgetRestExchange:
    """Classic v2 USDT futures, crossed, one-way only. No automatic POST retry."""
    is_paper = False

    def __init__(self, credentials: Credentials | None = None, *, transport: Transport = urllib_transport,
                 clock_ms: Callable[[], int] | None = None, timeout: float = 8.0,
                 sandbox: bool = False, trading_enabled: bool = False,
                 readiness_provider: Callable[[], LiveReadiness] | None = None):
        self.credentials = credentials
        self.transport = transport
        self.clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self.timeout = timeout
        self.sandbox, self.trading_enabled = sandbox, trading_enabled
        self.account_id = ("demo:" if sandbox else "live:") + (hashlib.sha256(credentials.key.encode()).hexdigest()[:16] if credentials else "none")
        self.readiness_provider = readiness_provider
        self.clock_offset_ms: int | None = None
        self.clock_checked_ms: int | None = None
        self.blocked_until_ms = 0

    def _request(self, method: str, path: str, params: dict | None = None, *, private: bool = True) -> Any:
        now = self.clock_ms()
        if now < self.blocked_until_ms:
            raise RateLimited("venue circuit breaker active")
        params = params or {}
        if method != "GET":
            if not self.trading_enabled:
                raise ExecutionBlocked("REST mutations require an explicitly started trading session")
            protective = path in {"/api/v2/mix/order/cancel-order", "/api/v2/mix/order/cancel-plan-order", "/api/v2/mix/order/place-tpsl-order", "/api/v2/mix/order/modify-tpsl-order", "/api/v2/mix/account/set-leverage"}
            reducing = path == "/api/v2/mix/order/place-order" and params.get("reduceOnly") == "YES"
            if not protective and not reducing:
                self.validate_readiness()
        query = urlencode(sorted(params.items())) if method == "GET" else ""
        request_path = path + ("?" + query if query else "")
        body = json.dumps(params, separators=(",", ":"), sort_keys=True) if method != "GET" else ""
        headers = {"Content-Type": "application/json", "locale": "en-US"}
        if private:
            if self.sandbox:
                headers["paptrading"] = "1"
            if self.credentials is None:
                raise ExecutionBlocked("private REST requires credentials")
            if self.clock_offset_ms is None or self.clock_checked_ms is None or now - self.clock_checked_ms > 60_000 or abs(self.clock_offset_ms) > 1000:
                raise ExecutionBlocked("fresh server clock synchronization required")
            timestamp = str(now + self.clock_offset_ms)
            headers.update({"ACCESS-KEY": self.credentials.key,
                            "ACCESS-PASSPHRASE": self.credentials.passphrase,
                            "ACCESS-TIMESTAMP": timestamp,
                            "ACCESS-SIGN": sign_request(self.credentials.secret, timestamp, method, request_path, body)})
        response = self.transport(method, request_path, headers, body, self.timeout)
        if response.status == 429 or str(response.body.get("code")) == "429":
            self.blocked_until_ms = now + 30_000
            raise RateLimited("Bitget rate limit; new exposure blocked")
        if response.status >= 500 or response.status in (408, 409):
            raise UnknownOutcome("Bitget transient/ambiguous response")
        code = str(response.body.get("code", ""))
        if response.status != 200 or code != "00000":
            # Known engine/service timeout codes also require a clientOid lookup.
            if code in {"40010", "40725", "45001"}:
                raise UnknownOutcome("Bitget ambiguous code " + code)
            raise VenueRejected("Bitget rejected request: HTTP " + str(response.status) + " code " + code)
        return response.body.get("data")

    def validate_readiness(self) -> LiveReadiness:
        if not self.trading_enabled or self.credentials is None:
            raise ExecutionBlocked("trading session/credentials not enabled")
        report = self.readiness_provider() if self.readiness_provider else LiveReadiness()
        assert_live_ready(report, environment="demo" if self.sandbox else "live")
        return report

    def sync_clock(self) -> int:
        start = self.clock_ms()
        data = self._request("GET", "/api/v2/public/time", private=False)
        end = self.clock_ms()
        if end - start > 2000:
            raise ExecutionBlocked("clock synchronization RTT exceeds 2000ms")
        self.clock_offset_ms = int(data["serverTime"]) - (start + end) // 2
        self.clock_checked_ms = end
        if abs(self.clock_offset_ms) > 1000:
            raise ExecutionBlocked("server clock offset exceeds 1000ms")
        return self.clock_offset_ms

    def accounts(self) -> list[dict]:
        return self._request("GET", "/api/v2/mix/account/accounts", {"productType": "USDT-FUTURES"})

    def account(self, symbol: str) -> dict:
        return self._request("GET", "/api/v2/mix/account/account", {"symbol": symbol, "productType": "USDT-FUTURES", "marginCoin": "USDT"})

    def set_leverage(self, symbol: str, leverage: int, marginCoin: str = "USDT") -> dict:
        if not isinstance(leverage, int) or isinstance(leverage, bool) or leverage < 1 or marginCoin != "USDT":
            raise ValueError("invalid USDT futures leverage")
        self._request("POST", "/api/v2/mix/account/set-leverage", {"symbol": symbol, "productType": "USDT-FUTURES", "marginCoin": marginCoin, "leverage": str(leverage)})
        account = self.account(symbol)
        if account.get("posMode") != "one_way_mode" or account.get("marginMode") != "crossed":
            raise ExecutionBlocked("classic one-way crossed account required")
        values = [account.get("crossedMarginLeverage")]
        if any(v is None or decimal(v) != leverage for v in values):
            raise ExecutionBlocked("leverage read-back mismatch")
        return account

    def open_orders(self) -> list[dict]:
        data = self._request("GET", "/api/v2/mix/order/orders-pending", {"productType": "USDT-FUTURES", "limit": "100"})
        rows = data.get("entrustedList", [])
        if len(rows) >= 100:
            raise ExecutionBlocked("pending order pagination required before reconciliation")
        return rows

    def positions(self) -> list[dict]:
        return self._request("GET", "/api/v2/mix/position/all-position", {"productType": "USDT-FUTURES", "marginCoin": "USDT"})

    def position_quantity(self, symbol: str, entry_side: str) -> Decimal:
        total = Decimal(0)
        for row in self.positions():
            if row.get("symbol", "").upper() != symbol:
                continue
            if row.get("posMode") != "one_way_mode" or row.get("marginMode") != "crossed":
                raise ExecutionBlocked("classic one-way crossed position required")
            if row.get("holdSide") == ("long" if entry_side == "buy" else "short"):
                total += decimal(row["total"])
        return total

    @staticmethod
    def entry_payload(intent: OrderIntent) -> dict:
        payload = {"symbol": intent.symbol, "productType": "USDT-FUTURES", "marginMode": "crossed",
                "marginCoin": "USDT", "size": str(intent.quantity), "side": intent.side,
                "orderType": intent.order_type, "clientOid": intent.client_oid, "reduceOnly": "NO",
                "presetStopLossPrice": str(intent.stop_price), "presetStopLossExecutePrice": "0"}
        if intent.order_type == "limit":
            payload.update(price=str(intent.reference_price), force="gtc")
        return payload

    def place_entry(self, intent: OrderIntent) -> OrderSnapshot:
        self._request("POST", "/api/v2/mix/order/place-order", self.entry_payload(intent))
        result = self.query_order(intent.client_oid, intent.symbol)
        if result is None:
            raise UnknownOutcome("accepted request not yet visible by clientOid")
        return result

    def query_order(self, client_oid: str, symbol: str) -> OrderSnapshot | None:
        data = self._request("GET", "/api/v2/mix/order/detail", {"symbol": symbol, "productType": "USDT-FUTURES", "clientOid": client_oid})
        if not data:
            return None
        if str(data.get("clientOid")) != client_oid or str(data.get("symbol", "")).upper() != symbol:
            raise UnknownOutcome("REST order identity mismatch")
        states = {"live": "NEW", "new": "NEW", "partially_filled": "PARTIALLY_FILLED", "filled": "FILLED", "canceled": "CANCELED", "cancelled": "CANCELED"}
        order_id = str(data["orderId"])
        fills = self.order_fills(client_oid, order_id, symbol)
        cumulative = decimal(data["baseVolume"])
        if sum((f.quantity for f in fills), Decimal(0)) != cumulative:
            raise UnknownOutcome("REST fills do not yet match cumulative quantity")
        return OrderSnapshot(client_oid, order_id, states.get(data.get("state"), "UNKNOWN"), cumulative, fills)

    def order_fills(self, client_oid: str, order_id: str, symbol: str) -> tuple[Fill, ...]:
        params = {"productType": "USDT-FUTURES", "symbol": symbol, "orderId": order_id, "limit": "100"}
        found: dict[str, Fill] = {}
        cursors: set[str] = set()
        for _ in range(100):
            data = self._request("GET", "/api/v2/mix/order/fills", params)
            rows = data.get("fillList", [])
            for row in rows:
                if str(row["orderId"]) != order_id or row["symbol"].upper() != symbol:
                    raise UnknownOutcome("fill order identity mismatch")
                details = row.get("feeDetail")
                fee, fee_known = Decimal(0), isinstance(details, list) and bool(details)
                for detail in details or []:
                    if not isinstance(detail, dict) or detail.get("feeCoin") != "USDT" or detail.get("totalFee") is None:
                        fee_known = False
                        continue
                    try:
                        fee += decimal(detail["totalFee"])
                    except (ValueError, ArithmeticError):
                        fee_known = False
                trade_id = str(row["tradeId"])
                fill = Fill(trade_id, client_oid, order_id, symbol, row["side"].lower(), decimal(row["baseVolume"]), decimal(row["price"]), fee, "BITGET", self.account_id, fee_known, tuple(details or []), int(row.get("cTime") or 0))
                if trade_id in found and found[trade_id] != fill:
                    raise UnknownOutcome("fill identity conflicts across REST pages")
                found[trade_id] = fill
            if len(rows) < 100:
                return tuple(found.values())
            cursor = str(data.get("endId", ""))
            if not cursor or cursor in cursors:
                raise UnknownOutcome("fill pagination failed to advance")
            cursors.add(cursor)
            params["idLessThan"] = cursor
        raise UnknownOutcome("fill pagination exceeded bound")

    def cancel_order(self, client_oid: str, symbol: str) -> None:
        self._request("POST", "/api/v2/mix/order/cancel-order", {"symbol": symbol, "productType": "USDT-FUTURES", "marginCoin": "USDT", "clientOid": client_oid})

    def protect_position(self, intent: OrderIntent, quantity: Decimal) -> str:
        # Reuse an already acknowledged stop from a recovered request, rather
        # than trusting clientOid uniqueness to suppress another mutation.
        for row in self.pending_stops(intent.symbol):
            if row.get("clientOid") in (intent.client_oid, intent.client_oid + "_sl") and row.get("planType") == "loss_plan":
                existing = self.query_stop(str(row["orderId"]), intent.symbol)
                if existing and existing.active and existing.side == intent.side and existing.quantity >= quantity and existing.trigger_price == intent.stop_price:
                    return existing.stop_id
        data = self._request("POST", "/api/v2/mix/order/place-tpsl-order", {
            "marginCoin": "USDT", "productType": "USDT-FUTURES", "symbol": intent.symbol,
            "planType": "loss_plan", "triggerPrice": str(intent.stop_price), "triggerType": "mark_price",
            "executePrice": "0", "holdSide": intent.side, "size": str(quantity), "clientOid": intent.client_oid + "_sl"})
        if not data.get("orderId"):
            raise UnknownOutcome("stop acknowledgement has no orderId")
        return str(data["orderId"])

    def pending_stops(self, symbol: str | None = None) -> list[dict]:
        params = {"productType": "USDT-FUTURES", "planType": "profit_loss", "limit": "100"}
        if symbol:
            params["symbol"] = symbol
        data = self._request("GET", "/api/v2/mix/order/orders-plan-pending", params)
        rows = data.get("entrustedList", [])
        if len(rows) >= 100:
            raise ExecutionBlocked("TPSL pagination required before reconciliation")
        return rows

    def cancel_stop(self, stop_id: str, symbol: str) -> None:
        result = self._request("POST", "/api/v2/mix/order/cancel-plan-order", {"productType": "USDT-FUTURES", "marginCoin": "USDT", "symbol": symbol, "planType": "loss_plan", "orderIdList": [{"orderId": stop_id}]})
        if result.get("failureList"):
            raise UnknownOutcome("native stop cancellation reported failure")
        if self.query_stop(stop_id, symbol) is not None:
            raise UnknownOutcome("native stop cancellation not confirmed")

    def query_stop(self, stop_id: str, symbol: str) -> StopConfirmation | None:
        data = self._request("GET", "/api/v2/mix/order/orders-plan-pending", {"productType": "USDT-FUTURES", "symbol": symbol, "planType": "profit_loss", "orderId": stop_id})
        for row in data.get("entrustedList", []):
            if str(row.get("orderId")) != stop_id:
                continue
            # One-way stop `side` is its closing action; prefer explicit holdSide.
            hold_side = row.get("holdSide", "")
            hold_side = {"long": "buy", "short": "sell"}.get(hold_side, hold_side)
            if not hold_side and row.get("posMode") == "one_way_mode" and row.get("side") in ("buy", "sell"):
                hold_side = "buy" if row["side"] == "sell" else "sell"
            return StopConfirmation(stop_id, row.get("symbol", "").upper(), hold_side,
                                    decimal(row.get("size", "0")), decimal(row.get("triggerPrice", "0")),
                                    row.get("planType") == "loss_plan" and row.get("planStatus") in {"live", "not_trigger"} and row.get("triggerType") == "mark_price" and decimal(row.get("executePrice") or "0") == 0)
        return None

    def amend_stop(self, stop_id: str, symbol: str, trigger_price: Decimal, quantity: Decimal) -> StopConfirmation:
        trigger_price, quantity = decimal(trigger_price), decimal(quantity)
        previous = self.query_stop(stop_id, symbol)
        if not previous or not previous.active or not previous.native or previous.symbol != symbol or previous.quantity > quantity or (previous.side == "buy" and trigger_price < previous.trigger_price) or (previous.side == "sell" and trigger_price > previous.trigger_price):
            raise ExecutionBlocked("stop amendment cannot weaken protection")
        self._request("POST", "/api/v2/mix/order/modify-tpsl-order", {"marginCoin": "USDT", "productType": "USDT-FUTURES", "symbol": symbol, "orderId": stop_id, "triggerPrice": str(trigger_price), "triggerType": "mark_price", "executePrice": "0", "size": str(quantity)})
        confirmation = self.query_stop(stop_id, symbol)
        if (not confirmation or not confirmation.active or not confirmation.native
            or confirmation.stop_id != stop_id or confirmation.symbol != symbol
            or confirmation.side != previous.side
            or confirmation.trigger_price != trigger_price or confirmation.quantity < quantity):
            raise UnknownOutcome("amended native stop not confirmed")
        return confirmation

    def place_reduce_only_exit(self, client_oid: str, symbol: str, side: str, quantity: Decimal) -> OrderSnapshot:
        self._request("POST", "/api/v2/mix/order/place-order", {"symbol": symbol, "productType": "USDT-FUTURES", "marginMode": "crossed", "marginCoin": "USDT", "size": str(quantity), "side": side, "orderType": "market", "clientOid": client_oid, "reduceOnly": "YES"})
        result = self.query_order(client_oid, symbol)
        if result is None:
            raise UnknownOutcome("reduce-only order not yet visible")
        return result


class PaperExchange:
    """Persistent deterministic market fills, adverse slippage, fees and native stop model."""
    is_paper = True

    def __init__(self, store: Store | None = None, *, fee_rate: Decimal = Decimal("0.0006"),
                 slippage_bps: Decimal = Decimal(2), fill_fraction: Decimal = Decimal(1),
                 clock_ms: Callable[[], int] | None = None):
        self.store = store
        self.clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self.fee_rate, self.slippage_bps, self.fill_fraction = map(decimal, (fee_rate, slippage_bps, fill_fraction))
        if not 0 <= self.fee_rate < 1 or self.slippage_bps < 0 or not 0 < self.fill_fraction <= 1:
            raise ValueError("invalid paper fill parameters")
        self.prices: dict[str, Decimal] = {}
        self.positions: dict[str, Decimal] = {}
        self.averages: dict[str, Decimal] = {}
        self.orders: dict[str, OrderSnapshot] = {}
        self.stops: dict[str, StopConfirmation] = {}
        self.entry_intents: dict[str, OrderIntent] = {}
        self.realized_pnl = Decimal(0)
        self.fees = Decimal(0)
        raw = store.get_state("paper_venue") if store else None
        if raw:
            for name in ("prices", "positions", "averages"):
                setattr(self, name, {k: decimal(v) for k, v in raw[name].items()})
            self.realized_pnl, self.fees = decimal(raw["realized_pnl"]), decimal(raw["fees"])
            for oid, row in raw["orders"].items():
                fills = tuple(Fill(**{**f, "quantity": decimal(f["quantity"]), "price": decimal(f["price"]), "fee": decimal(f["fee"])}) for f in row["fills"])
                self.orders[oid] = OrderSnapshot(**{**row, "filled_quantity": decimal(row["filled_quantity"]), "fills": fills})
            self.stops = {k: StopConfirmation(**{**s, "quantity": decimal(s["quantity"]), "trigger_price": decimal(s["trigger_price"])}) for k, s in raw["stops"].items()}
            self.entry_intents = {k: OrderIntent(**v) for k, v in raw.get("entry_intents", {}).items()}

    def _persist(self) -> None:
        if self.store:
            self.store.set_state("paper_venue", record({name: getattr(self, name) for name in ("prices", "positions", "averages", "orders", "stops", "entry_intents", "realized_pnl", "fees")}))

    def set_price(self, symbol: str, price: Decimal) -> None:
        price = decimal(price)
        if price <= 0:
            raise ValueError("invalid paper price")
        self.prices[symbol] = price

    def _fill(self, client_oid: str, symbol: str, side: str, quantity: Decimal, *, reduce_only: bool = False,
              incremental: bool = False, limit_price: Decimal | None = None) -> OrderSnapshot:
        previous = self.orders.get(client_oid)
        if previous and not incremental:
            return self.orders[client_oid]
        if symbol not in self.prices:
            raise VenueRejected("paper venue needs a market price")
        current = self.positions.get(symbol, Decimal(0))
        direction = Decimal(1) if side == "buy" else Decimal(-1)
        if reduce_only:
            if current * direction >= 0:
                quantity = Decimal(0)
            quantity = min(quantity, abs(current))
        elif current and current * direction < 0:
            raise VenueRejected("paper entry cannot reverse a position")
        price = self.prices[symbol] * (1 + direction * self.slippage_bps / Decimal(10000))
        if limit_price is not None:
            price = min(price, limit_price) if side == "buy" else max(price, limit_price)
        fee = price * quantity * self.fee_rate
        fills: tuple[Fill, ...] = ()
        if quantity > 0:
            ordinal = len(previous.fills) + 1 if previous else 1
            fills = (Fill("paper-fill-" + client_oid + "-" + str(ordinal), client_oid, "paper-" + client_oid, symbol, side, quantity, price, -fee, "PAPER", "paper", ts_ms=self.clock_ms()),)
            self.fees += fee
            if reduce_only:
                self.realized_pnl += quantity * (price - self.averages[symbol]) * (1 if current > 0 else -1)
            else:
                self.averages[symbol] = (abs(current) * self.averages.get(symbol, Decimal(0)) + quantity * price) / (abs(current) + quantity)
            self.positions[symbol] = current + direction * quantity
        snapshot = OrderSnapshot(client_oid, "paper-" + client_oid, "FILLED", quantity + (previous.filled_quantity if previous else 0), (previous.fills if previous else ()) + fills)
        self.orders[client_oid] = snapshot
        self._persist()
        return snapshot

    def place_entry(self, intent: OrderIntent) -> OrderSnapshot:
        if intent.client_oid in self.orders:
            return self.orders[intent.client_oid]
        self.entry_intents[intent.client_oid] = intent
        return self._match_entry(intent)

    def _match_entry(self, intent: OrderIntent) -> OrderSnapshot:
        if intent.symbol not in self.prices:
            raise VenueRejected("paper venue needs a market price")
        previous = self.orders.get(intent.client_oid)
        if intent.deadline_ms is not None and self.clock_ms() >= intent.deadline_ms:
            result = replace(previous, status="CANCELED") if previous else OrderSnapshot(intent.client_oid, "paper-" + intent.client_oid, "CANCELED", Decimal(0))
            self.orders[intent.client_oid] = result
            self._persist()
            return result
        market = self.prices[intent.symbol]
        touched = intent.order_type == "market" or (market <= intent.reference_price if intent.side == "buy" else market >= intent.reference_price)
        if not touched:
            if previous:
                return previous
            result = OrderSnapshot(intent.client_oid, "paper-" + intent.client_oid, "NEW", Decimal(0))
            self.orders[intent.client_oid] = result
            self._persist()
            return result
        remaining = intent.quantity - (previous.filled_quantity if previous else 0)
        snapshot = self._fill(intent.client_oid, intent.symbol, intent.side, min(remaining, intent.quantity * self.fill_fraction), incremental=True,
                              limit_price=intent.reference_price if intent.order_type == "limit" else None)
        if snapshot.filled_quantity < intent.quantity:
            snapshot = replace(snapshot, status="PARTIALLY_FILLED")
            self.orders[intent.client_oid] = snapshot
            self._persist()
        self.protect_position(intent, snapshot.filled_quantity)
        return snapshot

    def query_order(self, client_oid: str, symbol: str) -> OrderSnapshot | None:
        result = self.orders.get(client_oid)
        if result and result.fills and result.fills[0].symbol != symbol:
            raise UnknownOutcome("paper order identity mismatch")
        return result

    def position_quantity(self, symbol: str, entry_side: str) -> Decimal:
        quantity = self.positions.get(symbol, Decimal(0))
        return abs(quantity) if quantity * (1 if entry_side == "buy" else -1) > 0 else Decimal(0)

    def cancel_order(self, client_oid: str, symbol: str) -> None:
        result = self.query_order(client_oid, symbol)
        if result and result.status in ("NEW", "PARTIALLY_FILLED"):
            self.orders[client_oid] = replace(result, status="CANCELED")
            self._persist()

    def protect_position(self, intent: OrderIntent, quantity: Decimal) -> str:
        stop_id = "paper-stop-" + intent.client_oid
        previous = self.stops.get(stop_id)
        trigger = intent.stop_price
        if previous and previous.active:
            trigger = max(trigger, previous.trigger_price) if intent.side == "buy" else min(trigger, previous.trigger_price)
            quantity = max(quantity, previous.quantity)
        self.stops[stop_id] = StopConfirmation(stop_id, intent.symbol, intent.side, quantity, trigger, True)
        self._persist()
        return stop_id

    def query_stop(self, stop_id: str, symbol: str) -> StopConfirmation | None:
        return self.stops.get(stop_id)

    def cancel_stop(self, stop_id: str, symbol: str) -> None:
        if stop_id in self.stops:
            self.stops[stop_id] = replace(self.stops[stop_id], active=False)
            self._persist()

    def amend_stop(self, stop_id: str, symbol: str, trigger_price: Decimal, quantity: Decimal) -> StopConfirmation:
        previous = self.stops.get(stop_id)
        trigger_price, quantity = decimal(trigger_price), decimal(quantity)
        if not previous or not previous.active or previous.symbol != symbol or quantity < previous.quantity or (previous.side == "buy" and trigger_price < previous.trigger_price) or (previous.side == "sell" and trigger_price > previous.trigger_price):
            raise ExecutionBlocked("paper stop amendment cannot weaken protection")
        confirmation = replace(previous, trigger_price=trigger_price, quantity=quantity)
        self.stops[stop_id] = confirmation
        self._persist()
        return confirmation

    def place_reduce_only_exit(self, client_oid: str, symbol: str, side: str, quantity: Decimal) -> OrderSnapshot:
        return self._fill(client_oid, symbol, side, quantity, reduce_only=True)

    def on_price(self, symbol: str, price: Decimal) -> tuple[OrderSnapshot, ...]:
        price = decimal(price)
        self.set_price(symbol, price)
        exits = []
        for oid, intent in self.entry_intents.items():
            order = self.orders.get(oid)
            if intent.symbol == symbol and order and order.status in ("NEW", "PARTIALLY_FILLED"):
                self._match_entry(intent)
        for stop_id, stop in list(self.stops.items()):
            if stop.symbol == symbol and stop.active and ((stop.side == "buy" and price <= stop.trigger_price) or (stop.side == "sell" and price >= stop.trigger_price)):
                exits.append(self.place_reduce_only_exit(stop_id + "_trigger", symbol, "sell" if stop.side == "buy" else "buy", stop.quantity))
                self.stops[stop_id] = replace(stop, active=False)
        self._persist()
        return tuple(exits)
