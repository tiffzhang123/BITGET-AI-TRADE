"""Conservative single-writer execution state machine; paper is the only enabled runtime."""
from __future__ import annotations

import re
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from decimal import Decimal
from typing import Any, Protocol


class ExecutionBlocked(RuntimeError):
    pass


class UnknownOutcome(RuntimeError):
    """The venue may have accepted a request. Never treat this as a rejection."""


class VenueRejected(RuntimeError):
    pass


class RateLimited(UnknownOutcome):
    pass


def decimal(value: Any) -> Decimal:
    if isinstance(value, float):
        raise ValueError("binary floats are not allowed in execution")  # noqa: TRY004
    result = Decimal(value)
    if not result.is_finite():
        raise ValueError("non-finite execution value")
    return result


def record(value: Any) -> Any:
    if hasattr(value, "__dataclass_fields__"):
        value = asdict(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return {k: record(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [record(v) for v in value]
    return value


@dataclass(frozen=True)
class OrderIntent:
    client_oid: str
    symbol: str
    side: str
    quantity: Decimal
    stop_price: Decimal
    reference_price: Decimal
    deadline_ms: int | None = None
    order_type: str = "limit"

    def __post_init__(self) -> None:
        for field in ("quantity", "stop_price", "reference_price"):
            object.__setattr__(self, field, decimal(getattr(self, field)))
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,24}", self.client_oid):
            raise ValueError("client_oid must be 1..24 conservative ASCII characters")
        if not re.fullmatch(r"[A-Z0-9]+USDT", self.symbol):
            raise ValueError("only USDT symbols are supported")
        if self.order_type not in ("limit", "market") or (self.deadline_ms is not None and self.deadline_ms <= 0):
            raise ValueError("invalid order type/deadline")
        if self.side not in ("buy", "sell") or min(self.quantity, self.stop_price, self.reference_price) <= 0:
            raise ValueError("invalid order intent")
        if (self.side == "buy" and self.stop_price >= self.reference_price) or (self.side == "sell" and self.stop_price <= self.reference_price):
            raise ValueError("stop must be on the protective side")


@dataclass(frozen=True)
class Fill:
    fill_id: str
    client_oid: str
    order_id: str
    symbol: str
    side: str
    quantity: Decimal
    price: Decimal
    fee: Decimal = Decimal(0)
    venue: str = "BITGET"
    account: str = "default"
    fee_known: bool = True
    fee_details: tuple[dict, ...] = ()
    ts_ms: int = 0  # 0 means the venue did not provide an execution timestamp.

    def __post_init__(self) -> None:
        for name in ("quantity", "price", "fee"):
            object.__setattr__(self, name, decimal(getattr(self, name)))
        if not self.fill_id or not self.order_id or self.quantity <= 0 or self.price <= 0:
            raise ValueError("invalid fill")


@dataclass(frozen=True)
class OrderSnapshot:
    client_oid: str
    order_id: str
    status: str  # NEW, PARTIALLY_FILLED, FILLED, CANCELED, REJECTED, UNKNOWN
    filled_quantity: Decimal
    fills: tuple[Fill, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "filled_quantity", decimal(self.filled_quantity))


@dataclass(frozen=True)
class StopConfirmation:
    stop_id: str
    symbol: str
    side: str  # position entry side
    quantity: Decimal
    trigger_price: Decimal
    active: bool
    native: bool = True

    def __post_init__(self) -> None:
        object.__setattr__(self, "quantity", decimal(self.quantity))
        object.__setattr__(self, "trigger_price", decimal(self.trigger_price))


@dataclass(frozen=True)
class HealthSnapshot:
    market_age_ms: int
    clock_offset_ms: int
    rest_reconciled: bool
    rate_limited: bool = False
    private_stream_ok: bool = True

    def check(self) -> None:
        if not 0 <= self.market_age_ms <= 3000:
            raise ExecutionBlocked("market data stale or from the future")
        if abs(self.clock_offset_ms) > 1000:
            raise ExecutionBlocked("clock offset exceeds 1000ms")
        if self.rate_limited or not self.rest_reconciled or not self.private_stream_ok:
            raise ExecutionBlocked("venue health/reconciliation blocks new exposure")


class Store(Protocol):
    def save_intent(self, intent: dict) -> None: ...
    def get_intent(self, client_oid: str) -> dict | None: ...
    def update_intent(self, client_oid: str, status: str, **fields: Any) -> None: ...
    def add_fill(self, fill: dict) -> bool: ...
    def event(self, kind: str, payload: dict) -> None: ...
    def set_state(self, key: str, value: Any) -> None: ...
    def get_state(self, key: str, default: Any = None) -> Any: ...


class Exchange(Protocol):
    is_paper: bool
    def place_entry(self, intent: OrderIntent) -> OrderSnapshot: ...
    def query_order(self, client_oid: str, symbol: str) -> OrderSnapshot | None: ...
    def cancel_order(self, client_oid: str, symbol: str) -> None: ...
    def protect_position(self, intent: OrderIntent, quantity: Decimal) -> str: ...
    def query_stop(self, stop_id: str, symbol: str) -> StopConfirmation | None: ...
    def place_reduce_only_exit(self, client_oid: str, symbol: str, side: str, quantity: Decimal) -> OrderSnapshot: ...
    def position_quantity(self, symbol: str, entry_side: str) -> Decimal: ...
    def amend_stop(self, stop_id: str, symbol: str, trigger_price: Decimal, quantity: Decimal) -> StopConfirmation: ...


@dataclass(frozen=True)
class LiveReadiness:
    """Auditable readiness report. These claims alone cannot activate an adapter."""
    classic_account: bool = False
    one_way_mode: bool = False
    crossed_margin: bool = False
    metadata_verified: bool = False
    fresh_clock: bool = False
    rest_reconciled: bool = False
    private_websocket_current: bool = False
    native_stop_readback_verified: bool = False
    venue_acceptance_evidence: str = ""

    def blockers(self) -> list[str]:
        return [name for name, value in asdict(self).items() if not value]


def assert_live_ready(readiness: LiveReadiness | None = None, *, environment: str = "live") -> None:
    if environment not in ("demo", "live"):
        raise ExecutionBlocked("unknown exchange environment")
    blockers = (readiness or LiveReadiness()).blockers()
    if environment == "demo":
        # Initial demo validation can collect actual venue evidence using demo
        # assets. A live deployment must supply completed acceptance evidence.
        blockers = [x for x in blockers if x != "venue_acceptance_evidence"]
    if blockers:
        raise ExecutionBlocked("LIVE_NOT_READY: " + ", ".join(blockers))


class ExecutionCoordinator:
    """Serialize calls in one process. SQLite intent reservation must be durable before send.

    A halt is sticky across restarts; reconciliation never automatically clears it.
    """
    def __init__(self, store: Store, exchange: Exchange, *, mode: str = "paper", clock_ms: Callable[[], int] | None = None):
        if mode not in ("paper", "demo", "live"):
            raise ExecutionBlocked("invalid execution mode")
        if (mode == "paper") != exchange.is_paper:
            raise ExecutionBlocked("execution mode/exchange mismatch")
        if mode != "paper" and bool(getattr(exchange, "sandbox", False)) != (mode == "demo"):
            raise ExecutionBlocked("demo/live endpoint mismatch")
        self.mode = mode
        self.store, self.exchange = store, exchange
        self.clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)

    def halt(self, reason: str) -> None:
        self.store.set_state("execution_halt", reason)
        self.store.event("execution_halt", {"reason": reason, "time_ms": self.clock_ms()})

    def _unknown(self, client_oid: str, **fields: Any) -> None:
        previous = self.store.get_intent(client_oid) or {}
        self.store.update_intent(client_oid, "UNKNOWN",
            unknown_since_ms=previous.get("unknown_since_ms") or self.clock_ms(), **fields)

    def submit_entry(self, intent: OrderIntent, health: HealthSnapshot) -> OrderSnapshot | None:
        health.check()
        if self.mode != "paper":
            self.exchange.validate_readiness()
        if self.store.get_state("execution_halt"):
            raise ExecutionBlocked(str(self.store.get_state("execution_halt")))
        if intent.deadline_ms is not None and intent.deadline_ms <= self.clock_ms():
            raise ExecutionBlocked("entry validity window has expired")
        if self.store.get_intent(intent.client_oid):
            # An existing ID is reconciled, never resent, even after a restart.
            return self.reconcile(intent.client_oid)
        created_ms = self.clock_ms()
        self.store.save_intent({**record(intent), "deadline_ms": intent.deadline_ms if intent.deadline_ms is not None else created_ms + 6 * 300_000,
                                "status": "PENDING_SEND", "created_ms": created_ms})
        intent = self._intent(intent.client_oid)
        try:
            snapshot = self.exchange.place_entry(intent)
        except VenueRejected as exc:
            self.store.update_intent(intent.client_oid, "REJECTED", reason=str(exc))
            return None
        except Exception as exc:  # noqa: BLE001 - any post-send adapter error has an unknown venue outcome
            self._unknown(intent.client_oid, reason=type(exc).__name__)
            self.halt("entry outcome UNKNOWN; query clientOid before any new exposure")
            return self.reconcile(intent.client_oid)
        return self._process(intent, snapshot)

    def _intent(self, client_oid: str) -> OrderIntent:
        raw = self.store.get_intent(client_oid)
        if raw is None:
            raise ExecutionBlocked("unknown local intent")
        return OrderIntent(**{k: raw[k] for k in OrderIntent.__dataclass_fields__ if k in raw})

    def _ingest(self, snapshot: OrderSnapshot) -> None:
        for fill in snapshot.fills:
            if fill.client_oid != snapshot.client_oid or fill.order_id != snapshot.order_id or fill.quantity <= 0 or fill.price <= 0:
                self.halt("invalid fill identity or quantity")
                raise ExecutionBlocked("invalid fill")
            try:
                if self.store.add_fill(record(fill)):
                    self.store.event("fill", record(fill))
            except ValueError:
                self.halt("persistent fill identity conflicts with an earlier execution")
                raise ExecutionBlocked("conflicting fill identity") from None

    def ingest_exit(self, snapshot: OrderSnapshot) -> None:
        """Persist paper stop exits / reconciled reduce-only fills exactly once."""
        self._ingest(snapshot)
        self.store.event("exit_reconciled", {"client_oid": snapshot.client_oid, "status": snapshot.status})

    def _process(self, intent: OrderIntent, snapshot: OrderSnapshot) -> OrderSnapshot:
        if snapshot.client_oid != intent.client_oid or not 0 <= snapshot.filled_quantity <= intent.quantity:
            self.halt("REST order identity or cumulative quantity mismatch")
            raise ExecutionBlocked("invalid order snapshot")
        previous = self.store.get_intent(intent.client_oid) or {}
        if snapshot.filled_quantity < decimal(previous.get("filled_quantity", "0")):
            self.halt("REST cumulative fill regressed; fresh reconciliation required")
            raise UnknownOutcome("cumulative fill regressed")
        for fill in snapshot.fills:
            if fill.symbol != intent.symbol or fill.side != intent.side:
                self.halt("entry fill symbol/side mismatch")
                raise ExecutionBlocked("entry fill mismatch")
        self._ingest(snapshot)
        self.store.update_intent(intent.client_oid, snapshot.status, order_id=snapshot.order_id,
            filled_quantity=str(snapshot.filled_quantity), unknown_since_ms=(previous.get("unknown_since_ms")
                or self.clock_ms()) if snapshot.status == "UNKNOWN" else None)
        if snapshot.status == "UNKNOWN":
            self.halt("venue order state UNKNOWN")
            return snapshot
        exposure = self.exchange.position_quantity(intent.symbol, intent.side)
        if snapshot.filled_quantity > 0 and exposure > 0:
            # Protect the known fill immediately, before cancelling a still-live remainder.
            self._protect(intent, min(snapshot.filled_quantity, exposure))
        elif snapshot.filled_quantity > 0 and snapshot.status in ("FILLED", "CANCELED"):
            self.store.update_intent(intent.client_oid, snapshot.status, position_status="CLOSED", protected_quantity="0")
        raw = self.store.get_intent(intent.client_oid) or {}
        if snapshot.status in ("NEW", "PARTIALLY_FILLED") and self.clock_ms() >= int(raw.get("deadline_ms", 0)):
            try:
                self.exchange.cancel_order(intent.client_oid, intent.symbol)
                final = self.exchange.query_order(intent.client_oid, intent.symbol)
                if final is None or final.status not in ("FILLED", "CANCELED", "REJECTED"):
                    raise UnknownOutcome("residual cancellation not confirmed")
                if final.filled_quantity < snapshot.filled_quantity:
                    raise UnknownOutcome("cumulative fill regressed")
                return self._process(intent, final)
            except (UnknownOutcome, VenueRejected, TimeoutError, ConnectionError, OSError) as exc:
                self.halt("residual cancellation UNKNOWN: " + type(exc).__name__)
                self._unknown(intent.client_oid)
        return snapshot

    def cancel_residual(self, client_oid: str) -> OrderSnapshot | None:
        """Risk/manual cancellation; normal expiry is driven by durable deadline_ms."""
        intent = self._intent(client_oid)
        try:
            self.exchange.cancel_order(client_oid, intent.symbol)
            result = self.exchange.query_order(client_oid, intent.symbol)
            if result is None or result.status not in ("FILLED", "CANCELED", "REJECTED"):
                raise UnknownOutcome("residual cancellation not confirmed")
            return self._process(intent, result)
        except (UnknownOutcome, VenueRejected, TimeoutError, ConnectionError, OSError):
            self.halt("risk cancellation unresolved")
            return None

    def _protection_state(self, client_oid: str, **fields: Any) -> None:
        raw = self.store.get_intent(client_oid) or {}
        self.store.update_intent(client_oid, raw.get("status", "UNKNOWN"), **fields)

    def _protect(self, intent: OrderIntent, quantity: Decimal) -> None:
        prior = self.store.get_intent(intent.client_oid) or {}
        stop_id = prior.get("stop_id")
        required_trigger = decimal(prior.get("managed_stop_price", intent.stop_price))
        try:
            confirmation = self.exchange.query_stop(stop_id, intent.symbol) if stop_id else None
            if stop_id and confirmation is None:
                raise UnknownOutcome("previous native stop missing; do not blindly replace")
            if confirmation is not None and confirmation.active and confirmation.quantity < quantity:
                # Increase coverage on the acknowledged stop, preserving any
                # tighter trigger, instead of reusing its creation clientOid.
                confirmation = self.exchange.amend_stop(stop_id, intent.symbol, confirmation.trigger_price, quantity)
            elif confirmation is None:
                # Only a known previous outcome permits a new stop request.
                if prior.get("stop_pending"):
                    raise UnknownOutcome("previous stop request remains unresolved")
                self._protection_state(intent.client_oid, protection_status="PROTECTING", stop_pending=True,
                    unknown_protection_since_ms=prior.get("unknown_protection_since_ms") or self.clock_ms())
                stop_id = self.exchange.protect_position(intent, quantity)
                self._protection_state(intent.client_oid, protection_status="PROTECTING", stop_id=stop_id, stop_pending=False)
                confirmation = self.exchange.query_stop(stop_id, intent.symbol)
            protective_price = confirmation is not None and (confirmation.trigger_price >= required_trigger if intent.side == "buy" else confirmation.trigger_price <= required_trigger)
            if not confirmation or not confirmation.native or not confirmation.active or confirmation.symbol != intent.symbol or confirmation.side != intent.side or confirmation.quantity < quantity or not protective_price:
                raise UnknownOutcome("native stop read-back did not confirm full coverage")
            self._protection_state(intent.client_oid, protection_status="PROTECTED", stop_id=stop_id,
                protected_quantity=str(quantity), confirmed_stop_price=str(confirmation.trigger_price),
                managed_stop_price=str(confirmation.trigger_price), position_status="OPEN",
                unknown_protection_since_ms=None if not prior.get("stop_amend_pending") else prior.get("unknown_protection_since_ms"))
        except (ExecutionBlocked, UnknownOutcome, VenueRejected, TimeoutError, ConnectionError, OSError):
            self.halt("native stop unconfirmed; reduce-only emergency exit required")
            # Cancel first so the remainder cannot refill after an emergency exit.
            try:
                self.exchange.cancel_order(intent.client_oid, intent.symbol)
                latest = self.exchange.query_order(intent.client_oid, intent.symbol)
                if latest:
                    self._ingest(latest)
                    quantity = max(quantity, latest.filled_quantity)
                if not latest or latest.status not in ("FILLED", "CANCELED", "REJECTED"):
                    self.halt("unprotected residual cancellation unresolved; emergency exit and operator review required")
            except (UnknownOutcome, VenueRejected, TimeoutError, ConnectionError, OSError):
                self.halt("unprotected residual cancellation unresolved; emergency exit and operator review required")
            self.exit_position(intent.client_oid + "_exit", intent.symbol, intent.side, quantity)
            raise ExecutionBlocked("native stop unconfirmed; emergency exit attempted, reconciliation required")

    def reconcile(self, client_oid: str) -> OrderSnapshot | None:
        intent = self._intent(client_oid)
        try:
            snapshot = self.exchange.query_order(client_oid, intent.symbol)
            if snapshot is None:
                self._unknown(client_oid)
                self.halt("REST did not find intent; absence is not permission to resend")
                return None
            return self._process(intent, snapshot)
        except (UnknownOutcome, VenueRejected, TimeoutError, ConnectionError, OSError) as exc:
            self.halt("REST reconciliation failed: " + type(exc).__name__)
            return None

    def recover(self, client_oids: list[str]) -> None:
        # Caller obtains all nonterminal + protected IDs from durable storage.
        self.halt("recovery reconciliation in progress; operator review required")
        for client_oid in client_oids:
            self.reconcile(client_oid)
        self.store.event("recovery_completed", {"client_oids": client_oids})

    def exit_position(self, client_oid: str, symbol: str, entry_side: str, quantity: Decimal) -> OrderSnapshot | None:
        quantity = decimal(quantity)
        if quantity <= 0 or entry_side not in ("buy", "sell"):
            raise ValueError("invalid reduce-only exit")
        key = "exit:" + client_oid
        prior = self.store.get_state(key)
        if prior:
            if prior.get("symbol", symbol) != symbol or prior.get("entry_side", entry_side) != entry_side or decimal(prior.get("quantity", quantity)) != quantity:
                raise ExecutionBlocked("exit clientOid reused for a different request")
            try:
                result = self.exchange.query_order(client_oid, symbol)
                if result is None:
                    raise UnknownOutcome("exit not found")
                self._record_exit(key, client_oid, symbol, entry_side, quantity, result)
                if result.status != "FILLED":
                    self.halt("reconciled reduce-only exit incomplete")
                return result
            except (UnknownOutcome, VenueRejected, TimeoutError, ConnectionError, OSError):
                self.halt("existing reduce-only exit remains unresolved")
                return None
        self.store.set_state(key, {"status": "PENDING_SEND", "quantity": str(quantity), "symbol": symbol, "entry_side": entry_side})
        try:
            result = self.exchange.place_reduce_only_exit(client_oid, symbol, "sell" if entry_side == "buy" else "buy", quantity)
            self._record_exit(key, client_oid, symbol, entry_side, quantity, result)
            if result.status != "FILLED":
                self.halt("reduce-only exit incomplete; REST reconciliation required")
            return result
        except (UnknownOutcome, VenueRejected, TimeoutError, ConnectionError, OSError) as exc:
            self.store.set_state(key, {**self.store.get_state(key, {}), "status": "UNKNOWN"})
            self.halt("reduce-only exit unresolved: " + type(exc).__name__)
            return None

    def _record_exit(self, key: str, client_oid: str, symbol: str, entry_side: str, quantity: Decimal, result: OrderSnapshot) -> None:
        prior = self.store.get_state(key, {})
        if result.client_oid != client_oid or not decimal(prior.get("filled_quantity", "0")) <= result.filled_quantity <= quantity:
            self.halt("reduce-only exit identity/quantity mismatch")
            raise UnknownOutcome("invalid exit snapshot")
        if any(f.symbol != symbol or f.side == entry_side for f in result.fills):
            self.halt("reduce-only exit fill mismatch")
            raise UnknownOutcome("invalid exit fill")
        self._ingest(result)
        self.store.set_state(key, {**prior, "status": result.status, "order_id": result.order_id, "filled_quantity": str(result.filled_quantity)})
