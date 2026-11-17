from decimal import Decimal as D

import pytest

from bitget_ai_trade.execution import ExecutionBlocked
from bitget_ai_trade.runtime import Runtime
from bitget_ai_trade.store import SQLiteStore
from bitget_ai_trade.strategy import LeverageTier, Position, Signal, size_entry


def test_paper_diagnostics_private_checks_are_simulated():
    runtime = Runtime(SQLiteStore(":memory:"), clock_ms=lambda: 1000)
    diagnostics = runtime.diagnostics()
    for key in ("authentication", "account_balance", "positions", "fills", "native_plans", "protection_coverage"):
        assert diagnostics["checks"][key]["state"] == "simulated"
    assert diagnostics["checks"]["history"]["state"] == "pending"
    assert diagnostics["last_sync_ms"] is None


def test_paper_safe_stop_never_discards_position_or_pending_order():
    runtime = Runtime(SQLiteStore(":memory:"))
    signal = Signal("SOLUSDT", 1, 0, D(100), D(1000000))
    sizing = size_entry(signal, D(10000), D(0), [LeverageTier(10, D(100000))])
    runtime.positions[signal.symbol] = Position.open(signal, sizing, 0)
    runtime.pending["ETHUSDT"] = {"identity": "unchanged"}
    with pytest.raises(ExecutionBlocked):
        runtime.safe_stop()
    assert runtime.positions and runtime.pending == {"ETHUSDT": {"identity": "unchanged"}}
    assert not runtime._stop.is_set() and not runtime.halted


def test_paper_flat_safe_stop_and_worker_error_guard():
    runtime = Runtime(SQLiteStore(":memory:"))
    runtime._runtime_error = "MarketError"
    assert runtime.stop_safety() == {"safe": False, "blockers": ["engine_error"]}
    runtime._runtime_error = None
    assert runtime.safe_stop() == {"safe": True, "blockers": []}
    assert runtime._stop.is_set() and runtime.halted
