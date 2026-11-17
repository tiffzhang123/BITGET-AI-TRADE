"""Local control plane. Credentials stay in RAM; engines own exchange authority.

The web server remains available while an engine is idle, initializing, paused or
safely draining. A stop request never means force-exit, and cannot erase exposure.
"""
from __future__ import annotations

import inspect
import json
import re
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .exchange import Credentials
from .runtime import STRATEGIES
from .store import SQLiteStore

CHECK_LABELS = {
    "environment": "环境模式", "credentials": "凭证已配置", "authentication": "API认证",
    "classic_account": "经典账户", "one_way_mode": "单向持仓", "crossed_margin": "共享全仓",
    "clock": "交易所时钟偏差", "contracts": "合约交易状态", "precision": "价格数量精度",
    "tiers": "实时杠杆档", "rwa_filter": "传统资产排除", "history": "2327小时连续历史",
    "public_stream": "公共行情流", "private_stream": "私有订单流", "account_balance": "账户余额",
    "positions": "REST仓位", "working_orders": "REST工作订单", "fills": "成交对账",
    "native_plans": "原生保护单", "local_diff": "本地与交易所差异", "unknown_outcomes": "UNKNOWN未决",
    "protection_coverage": "持仓保护覆盖", "engine": "交易引擎",
}
MODES = {"paper", "demo", "live"}


class ControlError(RuntimeError):
    """A controlled error safe to show in local UI. Never contains transport text."""


@dataclass(frozen=True)
class EngineConfig:
    mode: str
    strategy: str
    symbols: list[str]
    db_path: Path
    credentials: Credentials | None = field(default=None, repr=False)
    enable_live: bool = False
    acceptance_evidence: str = field(default="", repr=False)


def default_engine_factory(config: EngineConfig, store: SQLiteStore):
    if config.mode == "paper":
        from .runtime import Runtime
        return Runtime(store, strategy=config.strategy, symbols=config.symbols)
    from .live_runtime import LiveRuntime
    return LiveRuntime(store, mode=config.mode, strategy=config.strategy, symbols=config.symbols,
        credentials=config.credentials, enable_live=config.enable_live,
        acceptance_evidence=config.acceptance_evidence)


def _state(value: Any) -> str:
    return {"pass": "passed", "fail": "failed", "ok": "passed", "not_applicable": "simulated"}.get(str(value), str(value))


class Supervisor:
    def __init__(self, store: SQLiteStore, *, mode: str | None = None, strategy: str | None = None,
                 symbols: list[str] | None = None, engine_factory: Callable | None = None,
                 engine_db_dir: str | Path | None = None, engine_db: str | Path | None = None,
                 clock_ms=None, auto_monitor: bool = True, enable_live: bool = False,
                 acceptance_evidence: str = "", notifier=None):
        self.store = store
        self.clock_ms = clock_ms or (lambda: time.time_ns()//1_000_000)
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._monitor: threading.Thread | None = None
        self._watchdog: threading.Thread | None = None
        self._tick_lock = threading.Lock()
        self._gate_lock = threading.RLock()
        self._risk_epoch = 0
        self._cancel_requested = False
        self._factory = engine_factory or default_engine_factory
        self._engine_db_dir = Path(engine_db_dir or (Path(store.path).parent if store.path != ":memory:" else "data"))
        self._engine_db_override = Path(engine_db) if engine_db is not None else None
        self.enable_live = enable_live
        self.acceptance_evidence = acceptance_evidence
        saved = store.get_state("ui.connection", {})
        saved_mode = saved.get("mode", "live")
        lifecycle = store.get_state("ui.lifecycle", {})
        draining = lifecycle.get("drain_requested", lifecycle.get("phase") == "draining")
        # Keep an unfinished legacy drain in its original environment.
        if saved_mode in {"paper", "demo"} and not draining:
            saved_mode = "live"
        self.mode = mode or saved_mode
        self.selected_strategy = strategy or store.get_state("ui.selected_strategy", "V005")
        self.symbols = symbols or saved.get("symbols", ["all"])
        if self.mode not in MODES or self.selected_strategy not in STRATEGIES:
            raise ValueError("未知模式或策略")
        self._validate_symbols(self.symbols)
        self._credentials: Credentials | None = None
        self._engine = None
        self._engine_lock = None
        self._engine_store: SQLiteStore | None = None
        self._engine_snapshot: dict = {}
        self._checks: dict[str, dict] = {}
        self._check_signatures: dict[str, tuple] = {}
        self._last_sync_ms: int | None = None
        lifecycle = store.get_state("ui.lifecycle", {})
        self._drain_requested = lifecycle.get("drain_requested", lifecycle.get("phase") == "draining")
        self._phase = "draining" if self._drain_requested else "idle"
        self._reason = "已保存排空请求；请配置相同账户并启动以继续管理，不能恢复扫描" if self._drain_requested else "等待在页面配置并启动"
        self._last_transition_ms = self.clock_ms()
        self._paused = False
        self._initial_inhibit = False
        self._drain_halted = False
        self._stop_blockers: list[str] = []
        self._last_error: str | None = None
        self._last_remaining = None
        self._engine_event_cursor = 0
        self._risk_signature = None
        self._state_version = 0
        self._probe_started_ms: int | None = None
        self._watchdog_faults: tuple = ()
        self._ai = None
        self._ai_status_signature = None
        from .monitoring import AIMonitor
        self._ai = AIMonitor(on_action=self._ai_action, clock_ms=self.clock_ms)
        self._notifier = notifier
        if self._notifier is None:
            try:
                from .notifications import DingTalkNotifier
                self._notifier = DingTalkNotifier(on_status=self._notification_status)
            except ImportError:
                pass
        with store.transaction():
            store.set_state("ui.selected_strategy", self.selected_strategy)
            store.set_state("ui.connection", {"mode": self.mode, "symbols": self.symbols})
        if auto_monitor:
            self._monitor = threading.Thread(target=self._monitor_loop, daemon=True, name="local-supervisor")
            self._monitor.start()
            self._watchdog = threading.Thread(target=self._watchdog_loop, daemon=True, name="safety-watchdog")
            self._watchdog.start()

    @staticmethod
    def _validate_symbols(symbols: list[str]) -> None:
        if not isinstance(symbols, list) or not symbols or len(symbols) > 2000:
            raise ValueError("合约列表不能为空或过长")
        if symbols == ["all"]:
            return
        if any(not isinstance(s,str) or not re.fullmatch(r"[A-Z0-9]{1,40}USDT",s) for s in symbols):
            raise ValueError("合约必须为all或规范USDT符号")

    def _event(self, field: str, before, after, reason: str, *, category: str = "selfcheck") -> None:
        now = self.clock_ms()
        if field != "ai_status":
            self._state_version += 1
        payload = {"field": field, "before": before, "after": after, "reason": reason, "checked_at_ms": now}
        event_id = self.store.event("CONTROL_STATE_CHANGED", payload, now)
        if self._notifier is not None:
            self._notifier.enqueue({"id": f"control:{event_id}", "kind": "CONTROL_STATE_CHANGED",
                "category": category, "field": field, "before": before, "after": after,
                "reason": reason, "timestamp_ms": now})

    def _notification_status(self, status: dict) -> None:
        # Delivery logs never go back into the notifier, preventing recursion.
        self.store.event("NOTIFICATION_DELIVERY", status, self.clock_ms())

    def _transition(self, phase: str, reason: str) -> None:
        if self._phase == phase:
            self._reason = reason
            return
        before = self._phase
        self._phase, self._reason = phase, reason
        self._last_transition_ms = self.clock_ms()
        self.store.set_state("ui.lifecycle", {"phase": phase, "mode": self.mode,
                             "drain_requested": self._drain_requested, "updated_ms": self._last_transition_ms})
        self._event("phase", before, phase, reason)

    def configure_connection(self, *, mode: str, symbols: list[str], api_key: str = "",
                             api_secret: str = "", passphrase: str = "") -> dict:
        if mode not in MODES:
            raise ValueError("模式必须为paper/demo/live")
        self._validate_symbols(symbols)
        if any(not isinstance(v,str) or len(v)>512 for v in (api_key,api_secret,passphrase)):
            raise ValueError("凭证格式或长度无效")
        with self._lock:
            if self._engine is not None:
                raise ControlError("交易引擎存在时不能更换连接，请先安全停止")
            if self._drain_requested and mode != self.mode:
                raise ControlError("排空尚未完成，必须使用原环境恢复对账，不能更换模式")
            supplied = any((api_key,api_secret,passphrase))
            if mode != "paper" and supplied and not all(v.strip() for v in (api_key,api_secret,passphrase)):
                raise ValueError("交易所环境需要完整的三个凭证")
            if mode != "paper" and not supplied and (self._credentials is None or mode != self.mode):
                raise ValueError("请在本机页面填写完整凭证")
            before = {"mode":self.mode,"symbols":self.symbols,"configured":self._credentials is not None}
            self._credentials = Credentials(api_key.strip(),api_secret.strip(),passphrase.strip()) if supplied else self._credentials
            if mode == "paper":
                self._credentials = None
            self.mode, self.symbols = mode, list(dict.fromkeys(symbols))
            self.store.set_state("ui.connection", {"mode":mode,"symbols":self.symbols})
            self._event("connection",before,{"mode":mode,"symbols":self.symbols,"configured":self._credentials is not None},"本机内存连接配置已更新；未发起网络请求")
            self._last_error = None
            return {"configured": self._credentials is not None,"mode":mode}

    def start(self) -> dict:
        with self._lock:
            if self._engine is not None:
                return {"accepted": True,"phase":self._phase}
            if self.mode != "paper" and self._credentials is None:
                raise ControlError("请先在页面配置交易所凭证；未连接不代表已同步")
            if self.mode == "live" and (not self.enable_live or not self.acceptance_evidence):
                raise ControlError("真实资金未显式启用或缺少已完成验收记录；页面不能伪造验证")
            self._last_error = None
            db_path = self._engine_db_override or self._engine_db_dir/f"{self.mode}.db"
            if self.store.path != ":memory:" and db_path.resolve() == Path(self.store.path).resolve():
                raise ControlError("控制数据库与交易数据库必须分开")
            from .process_lock import ProcessLock
            engine_lock = ProcessLock(db_path).acquire()
            try:
                engine_store = SQLiteStore(db_path)
            except Exception:
                engine_lock.release()
                raise
            config = EngineConfig(self.mode,self.selected_strategy,list(self.symbols),db_path,self._credentials,
                                  self.enable_live,self.acceptance_evidence)
            try:
                engine = self._factory(config, engine_store)
                engine.switch_strategy(self.selected_strategy)
                # Inhibit before starting the thread: a persisted draining request
                # must never leave a short window in which scanning can resume.
                engine.halted = True
                engine._control_inhibit = True
                if hasattr(engine,"_user_halted"):
                    engine._user_halted = True
                self._engine, self._engine_store = engine,engine_store
                self._engine_lock = engine_lock
                self._engine_event_cursor = max((e["id"] for e in engine_store.events(1)), default=0)
                self._initial_inhibit = not self._drain_requested
                self._drain_halted = False
                self._checks.clear()
                self._check_signatures.clear()
                self._last_sync_ms = None
                phase = "draining" if self._drain_requested else "starting"
                self._transition(phase,"引擎已请求启动，逐项自检通过前禁止新增风险")
                parameters = inspect.signature(engine.start).parameters
                if "paused" in parameters:
                    engine.start(paused=True)
                else:
                    engine.start()
            except Exception:  # noqa: BLE001 -- never retain credential-bearing constructor/transport text
                self._engine,self._engine_store = None,None
                self._engine_lock = None
                engine_lock.release()
                engine_store.close()
                self._last_error = "引擎启动失败，请检查本机配置；敏感错误内容已隐藏"
                self._transition("draining" if self._drain_requested else "failed",self._last_error)
                raise ControlError(self._last_error) from None
        return {"accepted":True,"phase":phase}

    def _collect(self, engine) -> tuple[dict,dict]:
        snapshot = engine.snapshot()
        diagnostics = engine.diagnostics()
        if not isinstance(snapshot,dict) or not isinstance(diagnostics,dict):
            raise ControlError("运行实例诊断格式无效")
        return snapshot,diagnostics

    def _inhibit(self, engine) -> None:
        # Set the risk gate before any lock-taking cancellation or REST audit.
        # The existing engine thread continues exits and reconciliation.
        with self._gate_lock:
            self._risk_epoch += 1
            engine._control_inhibit = True
            engine.halted = True
            if hasattr(engine, "_user_halted"):
                engine._user_halted = True
            self._cancel_requested = True

    def _watchdog_tick(self) -> None:
        """Independent of a blocked diagnostic REST call and the AI provider."""
        from .monitoring import evaluate
        with self._lock:
            engine = self._engine
            if engine is None:
                return
            sample = dict(self._engine_snapshot)
            sample["mode"] = self.mode
            heartbeat = getattr(engine, "heartbeat_ms", None)
            if heartbeat is not None:
                sample["heartbeat_ms"] = heartbeat
            started = self._probe_started_ms
            now = self.clock_ms()
        result = evaluate(sample, now)
        faults = list(result.get("failed", []))
        if started is not None and now - started > 15_000:
            faults.append("diagnostic_stale")
        signature = tuple(sorted(faults))
        if faults:
            self._inhibit(engine)
        with self._lock:
            if self._engine is not engine:
                return
            if signature != self._watchdog_faults:
                self._event("watchdog", list(self._watchdog_faults), list(signature),
                            "独立安全监测状态变化；故障后需核对并手动恢复", category="alerts")
                self._watchdog_faults = signature
            if faults:
                self._paused = True
                self._transition("draining" if self._drain_requested else "paused", "独立安全监测阻止新增风险；退出管理继续")

    def _watchdog_loop(self) -> None:
        while not self._stop.wait(.5):
            try:
                self._watchdog_tick()
            except Exception:
                engine = self._engine
                if engine is not None:
                    self._inhibit(engine)

    def configure_ai(self, **config) -> dict:
        self._ai.configure(**config)
        with self._lock:
            self._event("ai_configuration", None, {"enabled": bool(config.get("enabled")),
                        "mode": config.get("mode", "read_only")}, "AI观察配置已更新，交易凭证不会发送给模型")
        return self._ai.snapshot()

    def test_ai(self) -> dict:
        return self._ai.test()

    def _refresh_ai_status(self) -> None:
        status = self._ai.snapshot()
        signature = (status.get("last_status"), status.get("suggestion"), status.get("consecutive_failures"))
        with self._lock:
            if signature != self._ai_status_signature:
                self._ai_status_signature = signature
                self._event("ai_status", None, {"status":status.get("last_status"),
                    "suggestion":status.get("suggestion")}, "AI观察状态变化；本地安全监测持续运行",category="alerts")

    def _ai_action(self, action: str, version: int) -> bool:
        with self._lock:
            if version != self._state_version or self._engine is None:
                return False
            engine = self._engine
            if action == "pause_entries":
                self._inhibit(engine)
                self._paused = True
                self._transition("draining" if self._drain_requested else "paused", "AI有界建议通过本地校验，已暂停新增风险")
            elif action == "request_reconcile":
                request = getattr(engine, "request_reconcile", None)
                if not callable(request):
                    return False
                request()
                self._event("ai_reconcile", None, "requested", "已请求原有交易线程重新对账")
            else:
                return False
            return True

    def tick(self) -> None:
        # A slow REST audit cannot hold the control-plane lock or block SSE.
        if not self._tick_lock.acquire(blocking=False):
            return
        try:
            with self._lock:
                engine = self._engine
            if engine is None:
                return
            self._probe_started_ms = self.clock_ms()
            try:
                with self._gate_lock:
                    cancel, epoch = self._cancel_requested, self._risk_epoch
                if cancel:
                    engine.halt()
                    with self._gate_lock:
                        if epoch == self._risk_epoch:
                            self._cancel_requested = False
                snapshot,diagnostics = self._collect(engine)
            except Exception:  # noqa: BLE001 -- trust no raw exception containing credentials
                self._inhibit(engine)
                try:
                    engine.halt()
                except Exception:
                    pass
                with self._lock:
                    if self._engine is engine:
                        self._paused = True
                        self._last_error = "引擎状态暂不可用，禁止新增风险并保留管理线程"
                        self._transition("draining" if self._drain_requested else "failed",self._last_error)
                return
            finally:
                self._probe_started_ms = None
            normalized = {}
            for key,check in diagnostics.get("checks",{}).items():
                if not isinstance(check,dict):
                    continue
                state = _state(check.get("state","pending"))
                if state not in {"passed","failed","pending","simulated"}:
                    state = "pending"
                normalized[key] = {"id":key,"label":CHECK_LABELS.get(key,key),"state":state,
                    "reason":str(check.get("reason","等待实际检查")),
                    "checked_at_ms":check.get("checked_at_ms")}
            with self._lock:
                if self._engine is not engine:
                    return
                self._engine_snapshot = snapshot
                signature = json.dumps({"positions":[{k:p.get(k) for k in
                    ("symbol","side","quantity","strategy","stop_price","target_stop_price","confirmed_stop_price","protection_confirmed")}
                    for p in snapshot.get("positions",[])],"orders":[{k:o.get(k) for k in
                    ("client_oid","symbol","quantity","price","status","unknown_since_ms","expires_at")}
                    for o in snapshot.get("orders",[])],
                    "readiness":snapshot.get("readiness",{})}, sort_keys=True, default=str)
                if signature != self._risk_signature:
                    self._state_version += 1
                    self._risk_signature = signature
                self._forward_engine_events(snapshot)
                self._last_sync_ms = diagnostics.get("last_sync_ms")
                for key,check in normalized.items():
                    # Log true state changes, not an age counter every second.
                    signature = (check["state"], check["reason"])
                    if self._check_signatures.get(key) != signature:
                        before = self._checks.get(key,{}).get("state","pending")
                        self._event(f"check.{key}",before,check["state"],check["reason"],
                                    category="disconnect" if key in {"public_stream","private_stream"} else "selfcheck")
                        self._check_signatures[key] = signature
                    self._checks[key] = check
                failed = [c for c in normalized.values() if c["state"] == "failed"]
                pending = [c for c in normalized.values() if c["state"] == "pending"]
                draining, paused = self._drain_requested,self._paused
                initial = self._initial_inhibit
            if draining:
                self._advance_drain(engine,snapshot)
            elif failed:
                if not engine.halted:
                    self._inhibit(engine)
                with self._lock:
                    if not initial:
                        self._paused = True
                    self._transition("paused" if self._paused else "starting","自检或实时对账未通过，新增风险已禁止；保留已有退出管理")
            elif initial and normalized and not pending and not paused:
                with self._gate_lock:
                    epoch = self._risk_epoch
                try:
                    engine.resume()
                except Exception:  # noqa: BLE001 -- native readiness remains the final authority
                    return
                with self._lock:
                    with self._gate_lock:
                        if self._engine is engine and epoch == self._risk_epoch and not self._drain_requested and not self._paused:
                            engine._control_inhibit = False
                            self._initial_inhibit = False
                            self._transition("running","实际自检通过，已允许策略处理新信号")
                        else:
                            self._inhibit(engine)
            elif paused:
                with self._lock:
                    self._transition("paused","暂停新增风险；已有仓位继续管理退出")
            elif not pending and not initial:
                with self._lock:
                    self._transition("paused" if engine.halted else "running", "引擎新增风险仍暂停" if engine.halted else "运行中；对账结果和新鲜度持续检查")
            self._watchdog_tick()
            if self._ai is not None:
                self._ai.observe(self.snapshot(), self._state_version)
        finally:
            self._tick_lock.release()

    def _advance_drain(self,engine,snapshot:dict) -> None:
        with self._lock:
            should_halt = not self._drain_halted
        if should_halt:
            try:
                engine.halt()  # cancel only entry residuals; never force-close positions
                with self._lock:
                    self._drain_halted = True
            except Exception:  # noqa: BLE001 -- cancellation UNKNOWN must keep the manager alive
                with self._lock:
                    self._stop_blockers = ["入场余单撤销尚未查证；继续排空对账"]
                return
        try:
            safety = engine.stop_safety()
        except Exception:  # noqa: BLE001 -- unavailable audit is not a stopped engine
            safety = {"safe":False,"blockers":["REST安全停止对账暂不可用"]}
        blockers = [str(x) for x in safety.get("blockers",[])]
        with self._lock:
            self._stop_blockers = blockers
            remaining = (len(snapshot.get("positions",[])),len(snapshot.get("orders",[])),tuple(blockers))
            if remaining != self._last_remaining:
                self._event("draining_remaining",self._last_remaining,
                    {"positions":remaining[0],"orders":remaining[1],"blockers":blockers},
                    "保留原生保护与退出管理，等待自然退出；BTC/ETH可能需要较长时间",category="positions")
                self._last_remaining = remaining
        if not safety.get("safe"):
            return
        try:
            engine.safe_stop()  # atomic re-audit before the actual detach
            thread = getattr(engine,"thread",None)
            if thread is not None and thread.is_alive():
                raise ControlError("引擎停止仍在等待后台线程")
        except Exception:  # noqa: BLE001 -- do not falsely report stopped
            with self._lock:
                self._stop_blockers = ["最终二次对账或线程退出尚未完成"]
            return
        with self._lock:
            if self._engine is not engine:
                return
            engine_store,self._engine_store = self._engine_store,None
            engine_lock,self._engine_lock = self._engine_lock,None
            self._engine = None
            self._drain_requested,self._drain_halted = False,False
            self._initial_inhibit = False
            self._stop_blockers = []
            self._transition("stopped","仓位、工作订单、UNKNOWN与保护残单均已查证清零，交易引擎已停止；页面保持运行")
        if engine_store is not None:
            engine_store.close()
        if engine_lock is not None:
            engine_lock.release()

    def stop_engine(self) -> dict:
        with self._lock:
            if self._engine is None:
                if self._drain_requested:
                    return {"accepted":True,"phase":"draining"}
                self._transition("stopped","引擎未运行；本地页面继续保留")
                return {"accepted":True,"phase":"stopped"}
            self._drain_requested,self._paused = True,False
            self._inhibit(self._engine)
            self._drain_halted = False
            self._transition("draining","安全停止请求已接受：禁新增、查证撤入场余单，现仓自然退出后再停止引擎")
        self.tick()
        return {"accepted":True,"phase":self._phase}

    def halt(self) -> dict:
        with self._lock:
            engine = self._engine
            if engine is None:
                raise ControlError("交易引擎未启动")
            if self._drain_requested:
                return {"accepted":True,"phase":"draining"}
            self._paused = True
            self._inhibit(engine)
            self._initial_inhibit = False
            self._transition("paused","暂停新增风险请求已接受，正在查证入场余单；已有仓位继续退出管理")
        try:
            engine.halt()
        except Exception:  # noqa: BLE001 -- state remains paused even if cancellation is unresolved
            raise ControlError("已禁止新增风险，入场余单仍需查证，请查看对账状态") from None
        return {"accepted":True,"phase":"paused"}

    def resume(self) -> dict:
        with self._lock:
            if self._drain_requested:
                raise ControlError("安全停止排空期间不能恢复扫描；先完成排空")
            engine = self._engine
            if engine is None:
                raise ControlError("交易引擎未启动")
            if self._watchdog_faults or any(c["state"] in {"failed", "pending"} for c in self._checks.values()):
                raise ControlError("实时检查或独立安全监测尚未通过，不能恢复")
            with self._gate_lock:
                epoch = self._risk_epoch
                engine._control_inhibit = True
        try:
            engine.resume()
        except Exception:
            raise ControlError("实际自检或对账尚未通过，无法恢复新增风险") from None
        with self._lock:
            with self._gate_lock:
                if self._engine is not engine or self._drain_requested or epoch != self._risk_epoch:
                    self._inhibit(engine)
                    raise ControlError("恢复期间状态已改变，新增风险仍禁止")
                engine._control_inhibit = False
                self._paused,self._initial_inhibit = False,False
                self._transition("running","恢复处理之后的新信号，不追补暂停期间阈值，不重置冷却与期限")
        return {"accepted":True,"phase":"running"}

    def switch_strategy(self,name:str) -> None:
        if name not in STRATEGIES:
            raise ValueError("未知策略")
        with self._lock:
            before,self.selected_strategy = self.selected_strategy,name
            self.store.set_state("ui.selected_strategy",name)
            engine = self._engine
            if before != name:
                self._event("selected_strategy",before,name,"仅影响新信号，已有持仓与挂单保留原策略")
        if engine is not None:
            engine.switch_strategy(name)

    def configure_notifications(self,**config) -> dict:
        if self._notifier is None:
            raise ControlError("通知模块尚未可用")
        self._notifier.configure(**config)
        self.store.event("NOTIFICATION_CONFIGURATION",{"configured":True,"enabled":bool(config.get("enabled"))},self.clock_ms())
        return self._notifier.snapshot()

    def _forward_engine_events(self, snapshot: dict) -> None:
        page = self._engine_store.events_forward(self._engine_event_cursor) if self._engine_store else []
        for event in sorted(page or snapshot.get("events", []), key=lambda e:e.get("id",0)):
            event_id = event.get("id",0)
            if not isinstance(event_id,int) or event_id <= self._engine_event_cursor:
                continue
            self._engine_event_cursor = event_id
            kind = event.get("kind","")
            category = "alerts" if any(x in kind for x in ("ALERT","FAILED","CONFLICT","HALT")) else \
                "positions" if any(x in kind for x in ("POSITION","EXIT","FUNDING")) else \
                "orders" if any(x in kind for x in ("ORDER","FILL","STOP","ENTRY","LIMIT")) else None
            if category and self._notifier is not None:
                self._state_version += 1
                # Forward fixed metadata only, never raw runtime payload text.
                self._notifier.enqueue({"id":f"engine:{self.mode}:{event_id}","kind":kind,
                    "category":category,"timestamp_ms":event.get("ts_ms"),
                    "reason":"交易引擎状态变化，请在本机工作台核对"})

    def test_notification(self) -> dict:
        if self._notifier is None:
            raise ControlError("通知模块尚未可用")
        return {"accepted":True,"event_id":self._notifier.test()}

    def snapshot(self) -> dict:
        with self._lock:
            active = self._engine is not None
            base = dict(self._engine_snapshot) if active else {}
            checks = {key:{"id":key,"label":label,"state":"pending","reason":"尚未执行实际检查","checked_at_ms":None}
                      for key,label in CHECK_LABELS.items()}
            checks.update(self._checks if active else {})
            configured = self._credentials is not None
            if not active:
                checks["environment"].update(state="passed",reason=f"已选择{self.mode}；交易引擎未运行")
                checks["credentials"].update(state="simulated" if self.mode == "paper" else "passed" if configured else "pending",
                    reason="paper无需交易所凭证" if self.mode == "paper" else "仅本机内存已配置，尚未认证" if configured else "等待填写凭证")
            failed = [c["id"] for c in checks.values() if c["state"] == "failed"]
            now = self.clock_ms()
            summary = {"phase":self._phase,"reason":self._reason,"running":active,
                "selected_strategy":self.selected_strategy,"selected_mode":self.mode,
                "symbols":list(self.symbols),"last_sync_ms":self._last_sync_ms if active else None,
                "sync_age_ms":max(0,now-self._last_sync_ms) if active and self._last_sync_ms is not None else None,
                "checks":list(checks.values()),"failed_checks":failed,"api_configured":configured,
                "key_hint":None,
                "last_transition_ms":self._last_transition_ms,"last_error":self._last_error,
                "live_enabled":self.enable_live and bool(self.acceptance_evidence)}
            empty_account = {"wallet":None,"equity":None,"used_margin":None,"free_margin":None}
            return {**base,"mode":self.mode,"strategy":self.selected_strategy,
                "live_ready":bool(base.get("live_ready")) if active else False,
                "halted":bool(getattr(self._engine,"halted",False)) or self._phase in {"paused","draining","starting","failed"},
                "account":base.get("account",empty_account),"positions":base.get("positions",[]) if active else [],
                "orders":base.get("orders",[]) if active else [],"alerts":base.get("alerts",[]) if active else [],
                "events":sorted([*[{**e,"source":"control"} for e in self.store.events(100)],
                    *[{**e,"source":"engine"} for e in base.get("events",[])]],
                    key=lambda e:(e.get("ts_ms",0),e.get("id",0)))[-100:],
                "feed":base.get("feed",{"status":"交易引擎未启动；未连接交易所"}),
                "equity_curve":base.get("equity_curve",[]),"supervisor":summary,
                "controls":{"can_start":not active,"can_stop":active and not self._drain_requested,
                    "can_pause":active and not self._drain_requested and not self._paused,
                    "can_resume":active and self._paused and not self._drain_requested,
                    "stop_blockers":list(self._stop_blockers)},
                "state_version":self._state_version,
                "heartbeat_ms":getattr(self._engine,"heartbeat_ms",None) if active else None,
                "protection":{"confirmed":all(p.get("protection_confirmed") is True for p in base.get("positions",[])),
                    "target_count":sum(p.get("target_stop_price") is not None for p in base.get("positions",[])),
                    "confirmed_count":sum(p.get("protection_confirmed") is True for p in base.get("positions",[])),
                    "unprotected_count":sum(p.get("protection_confirmed") is False for p in base.get("positions",[]))},
                "monitoring":{"watchdog_enabled":True,"faults":list(self._watchdog_faults),
                    "diagnostic_in_progress":self._probe_started_ms is not None,
                    "ai":self._ai.snapshot() if self._ai else {"enabled":False}},
                "resources":{**self._resource_snapshot(),
                    "supervisor_workers":sum(t is not None and t.is_alive() for t in (self._monitor,self._watchdog))},
                "notifications":self._notifier.snapshot() if self._notifier else {"configured":False,"enabled":False,"last_status":"not_configured"}}

    def _resource_snapshot(self) -> dict:
        from .process_lock import resource_snapshot
        resources = resource_snapshot()
        feed = self._engine_snapshot.get("feed",{})
        return {**resources, "engine_instance_id":self._engine_lock.instance_id if self._engine_lock else None,
                "process_threads":threading.active_count(), "worker_count":sum(resources["workers"].values()),
                "queue_size":feed.get("tick_queue_depth",0),"queue_capacity":feed.get("tick_queue_capacity",0)}

    def _monitor_loop(self) -> None:
        while not self._stop.wait(.5):
            try:
                self.tick()
                self._refresh_ai_status()
            except Exception:  # noqa: BLE001 -- local control server must stay reachable during trading faults
                with self._lock:
                    self._last_error = "控制状态刷新失败，已保留运行实例，请核查自检结果"

    def close(self) -> None:
        """Close an idle UI or verified stopped engine, retaining any saved drain."""
        self.stop_engine()
        self.tick()
        with self._lock:
            if self._engine is not None:
                raise ControlError("仍在排空或对账未知，控制服务不能宣称已安全关闭")
            self._stop.set()
            self._credentials = None
        if self._monitor and self._monitor is not threading.current_thread():
            self._monitor.join(timeout=2)
        if self._watchdog and self._watchdog is not threading.current_thread():
            self._watchdog.join(timeout=2)
        if self._ai is not None:
            self._ai.stop()
        if self._notifier is not None:
            self._notifier.stop()
