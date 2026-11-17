"""Local commands. No command places real orders without --mode live --enable-live."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
import threading
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from .market import BitgetPublic, Bootstrapper, CandleCache, MarketError, approved_instrument
from .runtime import Runtime
from .store import SQLiteStore, encode
from .strategy import Candle, LeverageTier

D = Decimal


def symbols_value(value: str) -> list[str]:
    symbols = list(dict.fromkeys(s.strip().upper() for s in value.split(",") if s.strip()))
    if symbols == ["ALL"]:
        return ["all"]
    if not symbols or any(not s.endswith("USDT") or not s.isalnum() for s in symbols):
        raise argparse.ArgumentTypeError("--symbols 使用 all 或 BTCUSDT,ETHUSDT 格式")
    return symbols


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="bitget-trade", description="Bitget经典USDT永续策略本地工作台")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="自动历史初始化、行情扫描与本地中文界面")
    run.add_argument("--mode", choices=("paper", "demo", "live"), default=None, help=argparse.SUPPRESS)
    run.add_argument("--enable-live", action="store_true", help="显式启用真实资金环境（仍须所有健康检查）")
    run.add_argument("--acceptance-evidence", type=Path, help="live验收JSON文件，详见docs/实盘验收.md")
    run.add_argument("--strategy", choices=("V004精选", "V005"), default=None)
    run.add_argument("--symbols", type=symbols_value, default=None)
    run.add_argument("--db", type=Path)
    run.add_argument("--host", choices=("127.0.0.1", "localhost", "::1", "0.0.0.0"), default="127.0.0.1")
    run.add_argument("--port", type=int, default=8000)
    run.add_argument("--initial-wallet", type=D, default=D("10000"), help=argparse.SUPPRESS)
    run.add_argument("--auto-start", action="store_true", help="明确启动交易引擎；默认只打开待配置工作台")
    run.add_argument("--open-browser", action="store_true", help="服务就绪后打开本机浏览器并在当前页面内存配对")
    boot = sub.add_parser("bootstrap", help="从Bitget官方源下载100天连续完成K线，可断点续传")
    boot.add_argument("--symbols", type=symbols_value, default=["all"])
    boot.add_argument("--db", type=Path, default=Path("data/paper.db"))
    replay = sub.add_parser("backtest", help="给定本地完整官方数据回放；不下载或伪造缺失资金费")
    replay.add_argument("--candles", type=Path, required=True)
    replay.add_argument("--contracts", type=Path, required=True)
    replay.add_argument("--tiers", type=Path, required=True)
    replay.add_argument("--funding", type=Path, required=True)
    replay.add_argument("--engine", choices=("nautilus", "python"), default="nautilus")
    replay.add_argument("--strategy", choices=("V004精选", "V005"), default="V005")
    replay.add_argument("--initial-wallet", type=D, default=D("10000"))
    replay.add_argument("--fixed-margin", type=D)
    replay.add_argument("--db", type=Path, default=Path("data/backtest.db"))
    replay.add_argument("--report", type=Path, default=Path("data/backtest-report.json"))
    sub.add_parser("check", help="检查已安装依赖与本机版本（不联网交易）")
    return parser


def _credentials():
    from .exchange import Credentials
    return Credentials(os.getenv("BITGET_API_KEY", ""), os.getenv("BITGET_API_SECRET", ""),
                       os.getenv("BITGET_API_PASSPHRASE", ""))


def _acceptance(path: Path | None) -> str:
    if path is None:
        return ""
    data = json.loads(path.read_text(encoding="utf-8"))
    required = {"demo_entry", "native_stop", "reduce_only_exit", "restart_reconciliation", "unknown_outcome"}
    checks = data.get("checks", {})
    if not required.issubset(checks) or not all(checks[k] is True for k in required):
        raise ValueError("验收文件必须含真实完成的demo_entry/native_stop/reduce_only_exit/restart_reconciliation/unknown_outcome检查")
    if not data.get("evidence") or not data.get("validated_at"):
        raise ValueError("验收文件缺少实际证据位置与验证日期")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run_command(args) -> int:
    if not 1 <= args.port <= 65535:
        raise ValueError("端口必须为1..65535")
    if args.mode == "live" and not args.enable_live:
        raise ValueError("真实资金必须明确传入 --mode live --enable-live")
    if args.mode != "live" and args.enable_live:
        raise ValueError("--enable-live 仅适用于 --mode live")
    import secrets
    from .process_lock import ProcessLock
    from .supervisor import Supervisor, default_engine_factory
    from .web import create_app

    token = os.environ.get("BITGET_DASHBOARD_TOKEN") or secrets.token_urlsafe(32)
    os.environ["BITGET_DASHBOARD_TOKEN"] = token
    evidence = _acceptance(args.acceptance_evidence)
    db = args.db or Path("data/workbench.db")

    def factory(config, engine_store):
        if config.mode == "paper":
            return Runtime(engine_store, strategy=config.strategy, initial_wallet=args.initial_wallet,
                           symbols=config.symbols)
        return default_engine_factory(config, engine_store)

    with ProcessLock(db):
        store = SQLiteStore(db)
        supervisor = None
        try:
            supervisor = Supervisor(store, mode=args.mode, strategy=args.strategy, symbols=args.symbols,
                engine_factory=factory, enable_live=args.enable_live, acceptance_evidence=evidence)
            credentials = _credentials()
            if supervisor.mode != "paper" and any((credentials.key, credentials.secret, credentials.passphrase)):
                supervisor.configure_connection(mode=supervisor.mode, symbols=supervisor.symbols,
                    api_key=credentials.key, api_secret=credentials.secret, passphrase=credentials.passphrase)
            display_host = "127.0.0.1" if args.host in {"0.0.0.0", "localhost"} else args.host
            address = f"http://{'[' + display_host + ']' if ':' in display_host else display_host}:{args.port}"
            print(f"本机工作台 {address}，设置数据库 {db}。")
            print("在页面配置实盘 API 与策略后点击启动；控制口令不会打印或写入磁盘。")
            print("使用页面安全停止；Ctrl+C 会请求排空，仓位和未知订单清零后才退出，排空期间页面保持可用。")
            _serve_workbench(create_app(supervisor), supervisor, args, address, token)
        finally:
            if supervisor is not None:
                supervisor.close()
            store.close()
    return 0


def _serve_workbench(app, supervisor, args, address: str, token: str) -> None:
    """Keep the web and exit manager alive when an ordinary signal requests drain."""
    import uvicorn
    from urllib.parse import urlencode

    shutdown_requested = threading.Event()
    watcher_stop = threading.Event()

    class WorkbenchServer(uvicorn.Server):
        def handle_exit(self, sig, frame):
            # Avoid Uvicorn's second-Ctrl+C forced exit and signal replay: neither
            # can establish exchange safety. OS hard termination remains outside
            # the program's control and must not be described as a safe stop.
            shutdown_requested.set()

    server = WorkbenchServer(uvicorn.Config(app, host=args.host, port=args.port,
        log_level="warning", access_log=False))

    def watch():
        browser_attempted = False
        engine_start_attempted = False
        drain_requested = False
        while not watcher_stop.wait(.1):
            if args.auto_start and server.started and not engine_start_attempted and not shutdown_requested.is_set():
                engine_start_attempted = True
                try:
                    supervisor.start()
                except Exception:
                    print("自动启动未完成；页面仍可使用，请检查连接配置与实际自检结果。")
            if args.open_browser and server.started and not browser_attempted:
                browser_attempted = True
                try:
                    import webbrowser
                    opened = webbrowser.open(address + "/#" + urlencode({"token": token}))
                    if not opened:
                        print("浏览器未自动打开；请检查本机默认浏览器后重新运行 --open-browser。")
                except Exception:
                    print("浏览器未自动打开；请检查本机默认浏览器后重新运行 --open-browser。")
            if shutdown_requested.is_set():
                try:
                    if not drain_requested:
                        supervisor.stop_engine()
                        drain_requested = True
                    if not supervisor.snapshot()["supervisor"]["running"]:
                        server.should_exit = True
                except Exception:
                    # An unavailable audit must leave the manager and UI running.
                    pass

    watcher = threading.Thread(target=watch, name="local-workbench", daemon=True)
    watcher.start()
    try:
        server.run()
    finally:
        watcher_stop.set()
        watcher.join(timeout=2)


def bootstrap_command(args) -> int:
    public = BitgetPublic()
    eligible = {}
    for row in public.contracts():
        try:
            item = approved_instrument(row)
            eligible[item.symbol] = item
        except MarketError:
            pass
    symbols = sorted(eligible) if args.symbols == ["all"] else args.symbols
    store = SQLiteStore(args.db)
    failed = []
    try:
        downloader = Bootstrapper(public, CandleCache(store), lambda p: print(encode(p), flush=True))
        for symbol in symbols:
            if symbol not in eligible:
                failed.append(symbol)
                print(encode({"symbol": symbol, "stage": "blocked", "reason": "未通过官方分类或传统资产排除"}))
                continue
            result = downloader.run(symbol)
            if not result.ready:
                failed.append(symbol)
        print(encode({"ready": len(symbols)-len(failed), "failed": failed, "cache": str(args.db)}))
    finally:
        store.close()
    return 1 if failed else 0


def _json_records(path: Path):
    value = json.loads(path.read_text(encoding="utf-8"))
    return value.get("data", value) if isinstance(value, dict) else value


def load_candles(path: Path) -> list[Candle]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.DictReader(stream)
        required = {"symbol", "open_time_ms", "open", "high", "low", "close", "quote_volume"}
        if not required.issubset(rows.fieldnames or []):
            raise ValueError("K线CSV列必须含 " + ",".join(sorted(required)))
        candles = [Candle(r["symbol"], int(r["open_time_ms"]), *(D(r[k]) for k in ("open", "high", "low", "close", "quote_volume"))) for r in rows]
    seen = set()
    for candle in candles:
        key = (candle.symbol, candle.open_time_ms)
        if key in seen:
            raise ValueError(f"重复K线：{key}")
        seen.add(key)
    return sorted(candles, key=lambda c: (c.open_time_ms, c.symbol))


def metrics(curve: list[dict], initial: Decimal) -> dict:
    peak, worst = initial, D(0)
    months: dict[str, list[Decimal]] = defaultdict(list)
    for point in curve:
        equity = D(point["equity"])
        peak = max(peak, equity)
        if peak > 0:
            worst = max(worst, (peak-equity)/peak)
        month = datetime.fromtimestamp(point["time"]/1000, ZoneInfo("Asia/Shanghai")).strftime("%Y-%m")
        months[month].append(equity)
    failures = []
    previous = initial
    for month, values in sorted(months.items()):
        month_peak, dd = previous, D(0)
        for value in values:
            month_peak = max(month_peak, value)
            if month_peak > 0:
                dd = max(dd, (month_peak-value)/month_peak)
        change = values[-1]/previous-1 if previous > 0 else D(0)
        if change <= D("-.2") or dd >= D(".35"):
            failures.append(month)
        previous = values[-1]
    return {"max_drawdown": str(worst), "failure_months": failures}


def backtest_command(args) -> int:
    if args.db.exists():
        raise ValueError("回测数据库已存在；请指定新的 --db，避免把两条曲线混在一起")
    candles = load_candles(args.candles)
    if not candles:
        raise ValueError("K线文件为空")
    contracts = _json_records(args.contracts)
    tier_data = _json_records(args.tiers)
    tiers = defaultdict(list)
    for row in tier_data:
        tiers[row["symbol"]].append(LeverageTier(int(row["leverage"]), D(row["endUnit"]), int(row["level"]), D(row.get("startUnit", 0))))
    with args.funding.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if not {"symbol", "fundingTime", "fundingRate"}.issubset(reader.fieldnames or []):
            raise ValueError("资金费CSV必须包含symbol,fundingTime,fundingRate；真实无结算可仅表头，但不可虚构零费率")
        funding = list(reader)
    store = SQLiteStore(args.db)
    try:
        runtime = Runtime(store, strategy=args.strategy, initial_wallet=args.initial_wallet,
                          replay=True, fixed_margin=args.fixed_margin)
        runtime.instruments = {item.symbol: item for item in map(approved_instrument, contracts)}
        runtime.tiers = dict(tiers)
        for row in funding:
            runtime.funding_rates.setdefault(row["symbol"], []).append(row)
        missing = {c.symbol for c in candles} - runtime.instruments.keys()
        if missing:
            raise ValueError("缺少合法合约元数据：" + ",".join(sorted(missing)))
        full_curve = []
        original_batch = runtime.on_batch
        def record_batch(batch):
            original_batch(batch)
            if runtime.equity_curve:
                full_curve.append(dict(runtime.equity_curve[-1]))
        runtime.on_batch = record_batch
        if args.engine == "nautilus":
            from .nautilus_bridge import replay
            count = replay(candles, runtime)
        else:
            from itertools import groupby
            count = len(candles)
            for _, group in groupby(candles, key=lambda c: c.open_time_ms):
                record_batch(list(group))
        result = {"status": "local_replay_completed_historical_performance_unverified",
            "strategy": args.strategy, "engine": args.engine, "bars": count,
            "initial_equity": str(args.initial_wallet), "final_equity": str(runtime.equity()),
            "fixed_margin": str(args.fixed_margin) if args.fixed_margin is not None else None,
            "open_positions": len(runtime.positions), **metrics(full_curve, args.initial_wallet),
            "limitations": ["当前元数据/静态杠杆档快照不代表历史动态规则", "仅对提供的资金费行记账；输入覆盖必须独立核查", "未复现附件Binance完整历史成绩", "同收盘扫描顺序按符号排序，所有标记先更新"]}
        events = store.events(1000)
        # Counts use SQL rather than the bounded UI event window.
        counts = {r[0]: r[1] for r in store.conn.execute("SELECT kind,COUNT(*) FROM events GROUP BY kind")}
        result["counts"] = counts
        result["last_events"] = events[:20]
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        print(encode({k:v for k,v in result.items() if k != "last_events"}))
    finally:
        store.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "run":
            return run_command(args)
        if args.command == "bootstrap":
            return bootstrap_command(args)
        if args.command == "backtest":
            return backtest_command(args)
        from importlib.metadata import version, PackageNotFoundError
        print("Python", sys.version.split()[0])
        for package in ("fastapi", "uvicorn", "httpx", "websockets", "nautilus_trader"):
            try:
                print(package, version(package))
            except PackageNotFoundError:
                print(package, "未安装（Nautilus仅回测所需）")
        return 0
    except (ValueError, OSError, RuntimeError) as exc:
        print(f"启动/验证失败：{exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
