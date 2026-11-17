"""User-facing guards and reporting boundaries, without exchange mutations."""
import json
from datetime import datetime
from decimal import Decimal as D
from zoneinfo import ZoneInfo

import pytest

from bitget_ai_trade.cli import _acceptance, build_parser, load_candles, main, metrics


def test_live_without_enable_is_rejected_before_database_creation(tmp_path,capsys):
    db=tmp_path/"live.db"
    assert main(["run","--mode","live","--db",str(db)]) == 2
    assert not db.exists()
    assert "--enable-live" in capsys.readouterr().err


def test_duplicate_historical_bars_are_rejected(tmp_path):
    path=tmp_path/"bars.csv"
    path.write_text("symbol,open_time_ms,open,high,low,close,quote_volume\nSOLUSDT,0,100,100,100,100,50\nSOLUSDT,0,100,100,100,100,50\n")
    with pytest.raises(ValueError,match="重复"):
        load_candles(path)


def test_month_can_fail_from_intramonth_drawdown_while_finishing_positive():
    def stamp(day):
        return int(datetime(2025,1,day,tzinfo=ZoneInfo("Asia/Shanghai")).timestamp()*1000)
    curve=[{"time":stamp(1),"equity":"200"},{"time":stamp(2),"equity":"120"},{"time":stamp(31),"equity":"150"}]
    result=metrics(curve,D(100))
    assert result["failure_months"] == ["2025-01"]
    assert D(result["max_drawdown"]) == D(".4")


def test_acceptance_file_requires_explicit_evidence_and_all_checks(tmp_path):
    path=tmp_path/"acceptance.json"
    path.write_text(json.dumps({"checks":{"demo_entry":True}}))
    with pytest.raises(ValueError,match="验收文件"):
        _acceptance(path)
    assert _acceptance(None) == ""


def test_run_defaults_preserve_saved_strategy_and_do_not_start_engine(tmp_path, monkeypatch, capsys):
    from bitget_ai_trade import cli
    from bitget_ai_trade.store import SQLiteStore

    db = tmp_path / "workbench.db"
    store = SQLiteStore(db)
    store.set_state("ui.selected_strategy", "V004精选")
    store.set_state("ui.connection", {"mode": "paper", "symbols": ["SOLUSDT"]})
    store.close()
    snapshots = []
    monkeypatch.setenv("BITGET_DASHBOARD_TOKEN", "cli-pairing-secret-not-for-logs")
    monkeypatch.setattr(cli, "_serve_workbench", lambda app, supervisor, *_: snapshots.append(supervisor.snapshot()))
    assert main(["run", "--db", str(db)]) == 0
    assert snapshots[0]["supervisor"]["phase"] == "idle"
    assert snapshots[0]["supervisor"]["selected_mode"] == "live"
    assert not (tmp_path / "demo.db").exists()
    assert snapshots[0]["supervisor"]["selected_strategy"] == "V004精选"
    assert snapshots[0]["supervisor"]["symbols"] == ["SOLUSDT"]
    assert not (tmp_path / "paper.db").exists()
    assert "cli-pairing-secret-not-for-logs" not in capsys.readouterr().out


def test_run_cannot_take_database_already_owned_by_another_instance(tmp_path, monkeypatch):
    from bitget_ai_trade.process_lock import ProcessLock
    db = tmp_path / "workbench.db"
    with ProcessLock(db):
        assert main(["run", "--db", str(db)]) == 2
    assert not db.exists()


def test_cli_explicit_start_and_browser_are_opt_in():
    args = build_parser().parse_args(["run"])
    assert args.strategy is None and args.mode is None and args.symbols is None
    assert not args.auto_start and not args.open_browser


def test_browser_pairs_only_after_server_ready_and_signal_waits_for_drain(monkeypatch, capsys):
    import time
    import uvicorn
    import webbrowser
    from bitget_ai_trade.cli import _serve_workbench

    opened = []
    servers = []

    class Supervisor:
        stopped = False
        polls = 0

        def stop_engine(self):
            self.stopped = True

        def snapshot(self):
            self.polls += 1
            return {"supervisor": {"running": self.polls < 3}}

    supervisor = Supervisor()

    class Server:
        def __init__(self, config):
            self.started = False
            self.should_exit = False
            servers.append(self)

        def run(self):
            assert opened == []
            self.started = True
            self.handle_exit(2, None)
            deadline = time.monotonic() + 3
            while not self.should_exit and time.monotonic() < deadline:
                time.sleep(.01)
            assert self.should_exit

    monkeypatch.setattr(uvicorn, "Server", Server)
    monkeypatch.setattr(webbrowser, "open", lambda url: opened.append(url) or True)
    args = build_parser().parse_args(["run", "--open-browser"])
    _serve_workbench(object(), supervisor, args, "http://127.0.0.1:8000", "pair-secret")
    assert supervisor.stopped and supervisor.polls == 3
    assert opened == ["http://127.0.0.1:8000/#token=pair-secret"]
    assert "pair-secret" not in capsys.readouterr().out
