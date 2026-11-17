"""Bitget official classic v2 public data and resumable completed-bar bootstrap."""
from __future__ import annotations

import time
import threading
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN
from typing import Callable

import httpx

from .store import SQLiteStore

BAR_MS = 300_000
HOUR_MS = 3_600_000
DAY_MS = 86_400_000
# Exchange isRwa=NO and permanent exclusions determine all-market eligibility.
EXCLUDED = frozenset("AAPL AMGN AMZN COIN EWJ EWY EWZS HOOD HYUNDAI INTC MELI MSFT NVDA OXY PAXG PFE PLTR QQQ SAMSUNG SKHYNIX SMR SPY TSLA TSM USDBRL XAG XAUT XAU".split())


class MarketError(RuntimeError):
    pass


@dataclass(frozen=True)
class Instrument:
    symbol: str
    base: str
    price_step: Decimal
    quantity_step: Decimal
    min_quantity: Decimal
    min_notional: Decimal
    max_leverage: int

    def round_quantity(self, quantity: Decimal) -> Decimal:
        return (quantity / self.quantity_step).to_integral_value(rounding=ROUND_DOWN) * self.quantity_step

    def round_price(self, price: Decimal) -> Decimal:
        return (price / self.price_step).to_integral_value(rounding=ROUND_DOWN) * self.price_step


def approved_instrument(row: dict) -> Instrument:
    symbol, base = row.get("symbol"), row.get("baseCoin")
    if not base or base in EXCLUDED or symbol != f"{base}USDT":
        raise MarketError(f"未通过交易所分类的加密标的：{symbol}")
    if row.get("quoteCoin") != "USDT" or row.get("symbolType") != "perpetual":
        raise MarketError(f"不是 USDT 永续：{symbol}")
    if row.get("isRwa") != "NO":
        raise MarketError(f"RWA 分类非明确 NO，阻断：{symbol}")
    if row.get("symbolStatus") != "normal" or row.get("offTime") not in ("-1", "", None):
        raise MarketError(f"标的非正常交易或将下架：{symbol}")
    if "USDT" not in row.get("supportMarginCoins", []):
        raise MarketError(f"不支持同一 USDT 保证金账户：{symbol}")
    result = Instrument(symbol, base,
        Decimal(row["priceEndStep"]) * Decimal(10) ** -int(row["pricePlace"]),
        Decimal(row["sizeMultiplier"]), Decimal(row["minTradeNum"]),
        Decimal(row["minTradeUSDT"]), int(row["maxLever"]))
    if min(result.price_step, result.quantity_step, result.min_quantity, result.min_notional) <= 0:
        raise MarketError(f"交易精度无效：{symbol}")
    return result


class BitgetPublic:
    def __init__(self, client: httpx.Client | None = None, min_interval: float = .12) -> None:
        self.client = client or httpx.Client(base_url="https://api.bitget.com", timeout=20)
        self.min_interval = min_interval
        self._last = 0.0
        self._lock = threading.Lock()
        self.blocked_until = 0.0

    def get(self, path: str, params: dict | None = None):
        with self._lock:
            if time.monotonic() < self.blocked_until:
                raise MarketError("429 熔断冷却中；稍后自动恢复行情，不重发订单")
            time.sleep(max(0, self.min_interval - (time.monotonic() - self._last)))
            self._last = time.monotonic()
        try:
            response = self.client.get(path, params=params)
            if response.status_code == 429:
                self.blocked_until = time.monotonic() + min(float(response.headers.get("Retry-After", "30")), 300)
                raise MarketError("Bitget 429：行情请求已熔断")
            response.raise_for_status()
            payload = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise MarketError(f"行情网络/响应失败：{type(exc).__name__}") from exc
        if payload.get("code") != "00000":
            raise MarketError(f"Bitget 行情错误码：{payload.get('code')}")
        return payload["data"]

    def server_time(self) -> int:
        return int(self.get("/api/v2/public/time")["serverTime"])

    def contracts(self) -> list[dict]:
        return self.get("/api/v2/mix/market/contracts", {"productType": "USDT-FUTURES"})

    def tiers(self, symbol: str) -> list[dict]:
        return self.get("/api/v2/mix/market/query-position-lever", {"symbol": symbol, "productType": "USDT-FUTURES"})

    def history(self, symbol: str, start_ms: int, end_ms: int, limit: int = 200) -> list[list]:
        if end_ms - start_ms > 90 * DAY_MS:
            raise ValueError("每次历史请求跨度不能超过90天")
        return self.get("/api/v2/mix/market/history-candles", {"symbol": symbol,
            "productType": "USDT-FUTURES", "granularity": "5m", "startTime": start_ms,
            "endTime": end_ms, "limit": min(limit, 200)})

    def latest(self, symbol: str) -> list[list]:
        return self.get("/api/v2/mix/market/candles", {"symbol": symbol,
            "productType": "USDT-FUTURES", "granularity": "5m", "limit": 100})

    def mark(self, symbol: str) -> Decimal:
        rows = self.get("/api/v2/mix/market/symbol-price", {"symbol": symbol, "productType": "USDT-FUTURES"})
        row = rows[0] if isinstance(rows, list) else rows
        return Decimal(row["markPrice"])


class CandleCache:
    def __init__(self, store: SQLiteStore):
        self.store = store
        store.conn.execute("""CREATE TABLE IF NOT EXISTS candles(symbol TEXT NOT NULL,t INTEGER NOT NULL,
             o TEXT NOT NULL,h TEXT NOT NULL,l TEXT NOT NULL,c TEXT NOT NULL,v TEXT NOT NULL,
             PRIMARY KEY(symbol,t))""")

    def put(self, symbol: str, rows: list[list], server_ms: int) -> int:
        valid = []
        for r in rows:
            if len(r) < 7:
                raise MarketError("官方K线缺少quote volume(第7列)")
            t = int(r[0])
            if t % BAR_MS:
                raise MarketError("K线时间戳未对齐5分钟")
            if t + BAR_MS > server_ms:
                continue
            values = [Decimal(str(x)) for x in r[1:5]]
            volume = Decimal(str(r[6]))
            if not all(x.is_finite() and x > 0 for x in values) or not volume.is_finite() or volume < 0:
                raise MarketError("K线OHLC/quote volume不合法")
            opened, high, low, closed = values
            if high < max(opened, closed, low) or low > min(opened, closed, high):
                raise MarketError("K线OHLC范围无效")
            valid.append((symbol, t, *map(str, values), str(volume)))
        conflicts = []
        with self.store.transaction():
            seen = {}
            for row in valid:
                key = row[:2]
                old = seen.get(key)
                if old is None:
                    old = self.store.conn.execute(
                        "SELECT o,h,l,c,v FROM candles WHERE symbol=? AND t=?", key).fetchone()
                values = row[2:]
                if old is not None and tuple(map(Decimal, old)) != tuple(map(Decimal, values)):
                    conflicts.append(row[1])
                seen[key] = values
            if conflicts:
                self.store.event("CANDLE_CONTENT_CONFLICT", {"symbol": symbol,
                    "open_times_ms": sorted(set(conflicts))[:200], "action": "retained_original"}, server_ms)
            else:
                self.store.conn.executemany("INSERT OR IGNORE INTO candles VALUES(?,?,?,?,?,?,?)", valid)
        if conflicts:
            raise MarketError("已完成K线内容冲突；保留原缓存并阻断本次更新")
        return len(valid)

    def rows(self, symbol: str, start_ms: int = 0, end_ms: int = 2**63 - 1) -> list[list]:
        with self.store._lock:
            rows = self.store.conn.execute("SELECT t,o,h,l,c,v FROM candles WHERE symbol=? AND t>=? AND t<? ORDER BY t",
                                           (symbol, start_ms, end_ms)).fetchall()
        return [list(row) for row in rows]

    def latest_time(self, symbol: str) -> int | None:
        with self.store._lock:
            row = self.store.conn.execute("SELECT MAX(t) FROM candles WHERE symbol=?", (symbol,)).fetchone()
            return row[0]


@dataclass
class BootstrapResult:
    symbol: str
    ready: bool
    rows: list[list]
    completed_hours: int
    reason: str = ""


class Bootstrapper:
    """100 days, cached page-by-page; no fake bars or third-party backfills."""
    def __init__(self, public: BitgetPublic, cache: CandleCache,
                 progress: Callable[[dict], None] | None = None, *, cancelled: Callable[[], bool] | None = None):
        self.public, self.cache = public, cache
        self.progress = progress or (lambda _: None)
        self.cancelled = cancelled or (lambda: False)

    def run(self, symbol: str, server_ms: int | None = None, days: int = 100) -> BootstrapResult:
        now = self.public.server_time() if server_ms is None else server_ms
        end = now // BAR_MS * BAR_MS
        start = (end - days * DAY_MS) // HOUR_MS * HOUR_MS
        total = (end - start) // BAR_MS
        # Identify exact missing ranges, so a crash resumes committed pages without redownload.
        present = {int(r[0]) for r in self.cache.rows(symbol, start, end)}
        missing = [t for t in range(start, end, BAR_MS) if t not in present]
        fetched = 0
        index = len(missing) - 1
        while index >= 0:
            if self.cancelled():
                return BootstrapResult(symbol, False, [], 0, "用户停止，已缓存的页面保留供续传")
            right = missing[index] + BAR_MS
            left = max(start, right - 200 * BAR_MS)
            self.progress({"symbol": symbol, "stage": "download", "downloaded": len(present), "total": total,
                           "percent": round(100 * len(present) / total, 2), "cursor_ms": right})
            try:
                page = self.public.history(symbol, left, right, 200)
                self.cache.put(symbol, page, now)
            except (MarketError, httpx.HTTPError) as exc:
                reason = f"官方历史下载失败，可断点续传：{exc}；可从 https://www.bitget.com/data-download/ 获取官方文件"
                self.progress({"symbol": symbol, "stage": "failed", "reason": reason})
                return BootstrapResult(symbol, False, [], 0, reason)
            fetched += 1
            new_times = {int(r[0]) for r in page if start <= int(r[0]) < end}
            present |= new_times
            # Empty old page means prelisting history; do not waste requests over absent history.
            if not page:
                break
            while index >= 0 and missing[index] >= left:
                index -= 1
            if fetched > total // 200 + 10:
                return BootstrapResult(symbol, False, [], 0, "分页无进展，拒绝截断后假装就绪")
        rows = self.cache.rows(symbol, start, end)
        # Full contiguous suffix is necessary. A gap resets all indicators; retain suffix only.
        suffix = []
        for row in reversed(rows):
            if suffix and int(row[0]) + BAR_MS != int(suffix[-1][0]):
                break
            suffix.append(row)
        suffix.reverse()
        if not suffix or int(suffix[-1][0]) != end - BAR_MS:
            reason = "最新完整K线缺失，禁止交接扫描"
            hours = 0
        else:
            first_hour = ((int(suffix[0][0]) + HOUR_MS - 1) // HOUR_MS) * HOUR_MS
            hours = max(0, (end // HOUR_MS * HOUR_MS - first_hour) // HOUR_MS)
            reason = "" if hours >= 2327 else f"连续完整小时仅{hours}/2327；新币或缺口后历史不足，单独停用"
        ready = hours >= 2327 and not reason
        self.progress({"symbol": symbol, "stage": "ready" if ready else "insufficient", "completed_hours": hours,
                       "downloaded": len(rows), "total": total, "percent": 100, "reason": reason})
        return BootstrapResult(symbol, ready, suffix, hours, reason)
