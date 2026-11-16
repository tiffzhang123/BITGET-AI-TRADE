"""User-facing guards and reporting boundaries, without exchange mutations."""
import json
from datetime import datetime
from decimal import Decimal as D
from zoneinfo import ZoneInfo

import pytest

from bitget_ai_trade.cli import _acceptance, load_candles, main, metrics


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
