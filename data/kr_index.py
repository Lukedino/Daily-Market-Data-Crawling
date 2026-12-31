"""
data/kr_index.py — KR 시장 지수(KOSPI ^KS11 · KOSDAQ ^KQ11) 일봉 수집 (2026-12-06)

왜: 하류(신호 원장 채점기)가 KR 종목의 벤치마크·200일선 국면을 계산하려면 지수 일봉
**이력**이 필요한데, 지수 기호는 `scripts/market_snapshot.py`(아침 브리핑 숫자, Drive 이력 아님)에만
있었다. 종목(marcap) 파일과 섞지 않고 별도 시장 `kr_index` 로 저장한다 — marcap 의 종목 범위
게이트·공식값 정정·하류 소비자(KIS·Mr.Market·ML)를 건드리지 않기 위해서다.

저장: `ohlc_db` 의 US/Crypto 와 같은 연도별 parquet·같은 스키마
  로컬  data/local/ohlc_db/kr_index/kr_index_YYYY.parquet
  Drive kr_index/kr_index_YYYY.parquet   (config.DRIVE_PATHS["ohlc_kr_index"])
  Ticker 는 야후 기호 그대로(`^KS11`, `^KQ11`). 가격 = 야후 지수 포인트(지수라 조정 없음).
  Amount·MarketCap 은 지수에 의미가 없어 NaN, Dividends 0 / Splits 1 은 기존 스키마 관례.

검증(하나라도 어긋나면 저장·게시 0, 고정 코드로 실패 → 워크플로 실패 알림):
  1) KRX 달력(`krx_calendar`, kr-daily 와 같은 출처)의 휴장일 행은 버린다 — 야후는 휴장일에
     직전 봉을 복사해 돌려주는 일이 있다(2026-09-25 추석 실측, krx_calendar 주석).
  2) 값: OHLC 전부 유한·양수, 저가 ≤ 시가·종가 ≤ 고가 → 아니면 `kr_index_values_invalid`.
  3) 완결성: 요청 구간의 **모든 KRX 거래일에 두 지수가 모두** 있어야 한다 → 아니면
     `kr_index_incomplete`. 오늘 세션은 KST 18:00 이후 실행에서만 요구하고, 그 전 실행은 오늘
     봉(미완성)을 저장하지 않는다. 증분은 예외가 하나 있다 — 이미 검증해 저장한 날이 원천에서만
     빠졌으면(야후가 지난 봉을 빈 값으로 돌려줌, 2026-12-23 에 12-22 가 그랬다) 저장본을 그대로 쓴다.
     다시 받는 구간에서 STORED_FILL_MAX_SESSIONS 일까지만이다. 저장본에도 없는 새 날은 보조 원천(FDR `KS11`·`KQ11`)으로 채운다 — 겹치는 날 종가가
     모두 0.05% 안에서 같을 때만, FALLBACK_FILL_MAX_SESSIONS 일까지. FDR 지수는 GitHub 캐시
     (fdr_krx_data_cache)라 확정 전 행이 장중 값일 수 있어 다음 날 06:00 KST 뒤에만 채운다. 아니면 여전히 실패다.
  4) 가격 기준: 저장본과 겹치는 날짜의 종가가 0.05% 넘게 다르면 `kr_index_basis_mismatch`
     (지수 과거값은 바뀌지 않아야 한다 — 바뀌면 공급자 쪽 기준 변경이라 사람이 본다).
     저장본의 마지막 날짜는 장 마감 직후 값이 사후 수정될 수 있어 면제한다.
  5) 저장은 `ohlc_db.save_year`(원자 교체·축소 가드), 기준본 3상태 확인은
     `ohlc_db.ensure_year_baselines` — Drive 다운로드 **실패**면 아무것도 쓰지 않는다.
  6) 게시: 업로드하려는 연도 슬롯이 Drive 에 없으면(`absent`) 수집 전에 `kr_index_slot_absent`.
     서비스 계정은 Drive 에 새 파일을 만들 수 없다(storageQuotaExceeded) — 빈 placeholder 를
     사람이 한 번 올려야 한다(`scripts/make_kr_index_placeholders.py`, CLAUDE.md).

커서: `db_status.json` 을 쓰지 않는다(공유 메타를 건드리지 않음). 증분의 시작점은 연도 파일의
마지막 날짜이고, 매 실행 직전 5거래일을 다시 받아 완결성·기준을 같이 확인한다.
"""
from __future__ import annotations

import logging
import math
from datetime import date, datetime, timedelta, timezone
from typing import Callable, Optional

import pandas as pd

from data import krx_calendar, ohlc_db

logger = logging.getLogger(__name__)

MARKET = "kr_index"
TICKERS = ("^KS11", "^KQ11")          # KOSPI, KOSDAQ 가격 지수(야후 기호)
BACKFILL_DEFAULT_START = date(2024, 1, 1)
DAILY_REFETCH_SESSIONS = 5             # 증분 때 마지막 저장일 앞으로 다시 받는 거래일 수
STORED_FILL_MAX_SESSIONS = 2           # 원천에서 빠진 날을 저장본으로 채우는 한도(나머지 날로 가격 기준을 대조해야 한다)
FALLBACK_FILL_MAX_SESSIONS = 2         # 원천·저장본 모두에 없는 날을 보조 원천으로 채우는 한도
FALLBACK_SETTLED_HOUR = 6              # 보조 원천의 봉은 다음 날 이 시각(KST) 뒤에만 믿는다(확정 실측: 늦으면 04:06)
FALLBACK_MIN_OVERLAP = 3               # 보조 원천을 믿기 위해 종가를 대조해야 하는 지수별 최소 날짜 수
PRICE_BASIS_REL_TOL = 5e-4             # 0.05%
TODAY_REQUIRED_FROM_KST_HOUR = 18      # 이 시각(KST) 이후 실행이면 오늘 세션도 요구한다
_FETCH_BUFFER_DAYS = 14                # ChangesRatio 첫날 계산용 앞쪽 여유(달력일)
_KST = timezone(timedelta(hours=9))

_SCHEMA_COLS = ["Ticker", "Date", "Open", "High", "Low", "Close", "Volume",
                "Amount", "ChangesRatio", "MarketCap", "Dividends", "Splits"]


class KrIndexError(RuntimeError):
    """kr_index 검증 실패. args[0] = 공개 고정 코드(execution_safety._ERROR_CODES)."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


# ══════════════════════════════════════════════════════════════════════════════
# 원천
# ══════════════════════════════════════════════════════════════════════════════

def _yf_history(symbol: str, start: date, end_exclusive: date) -> pd.DataFrame:
    """야후 일봉 1종목. 반환 index = 날짜, 열 = Open/High/Low/Close/Volume."""
    import yfinance as yf
    return yf.Ticker(symbol).history(start=start.isoformat(), end=end_exclusive.isoformat(),
                                     interval="1d", auto_adjust=True, actions=False,
                                     raise_errors=True)


def _fdr_history(symbol: str, start: date, end_exclusive: date) -> pd.DataFrame:
    """보조 원천 일봉 1종목. 거래량은 야후와 자릿수가 달라(2026-12 실측 약 1,000배) 싣지 않는다 → 저장 시 NaN."""
    import FinanceDataReader as fdr
    frame = fdr.DataReader(symbol.lstrip("^"), start.isoformat(),
                           (end_exclusive - timedelta(days=1)).isoformat())
    return frame[["Open", "High", "Low", "Close"]]


Fetcher = Callable[[str, date, date], pd.DataFrame]


def fetch(start: date, end: date, *, fetcher: Optional[Fetcher] = None) -> pd.DataFrame:
    """두 지수의 [start, end] 일봉을 저장 스키마로. 원천 예외·빈 응답은 `kr_index_source_failed`."""
    fetcher = fetcher or _yf_history
    frames = []
    for symbol in TICKERS:
        try:
            raw = fetcher(symbol, start, end + timedelta(days=1))
        except Exception:
            logger.error("kr_index_source_failed")
            raise KrIndexError("kr_index_source_failed") from None
        frame = normalize(raw, symbol)
        if frame.empty:
            raise KrIndexError("kr_index_source_failed")
        frames.append(frame)
    return pd.concat(frames, ignore_index=True)


def normalize(raw: Optional[pd.DataFrame], symbol: str) -> pd.DataFrame:
    """야후 프레임 → 저장 스키마. 가격 검증은 validate 가 한다(여기서는 형태만)."""
    if raw is None or raw.empty:
        return pd.DataFrame(columns=_SCHEMA_COLS)
    df = raw.copy()
    df = df.dropna(how="all")
    df = df.reset_index()
    date_col = df.columns[0]
    stamps = pd.to_datetime(df[date_col])
    if stamps.dt.tz is not None:
        # 야후는 KRX 일봉을 Asia/Seoul 자정으로 준다 — 현지 날짜를 그대로 쓴다.
        stamps = stamps.dt.tz_localize(None)
    df["Date"] = stamps.dt.date
    missing = [c for c in ("Open", "High", "Low", "Close") if c not in df.columns]
    if missing:
        raise KrIndexError("kr_index_values_invalid")
    if "Volume" not in df.columns:
        df["Volume"] = float("nan")
    out = df[["Date", "Open", "High", "Low", "Close", "Volume"]].copy()
    for column in ("Open", "High", "Low", "Close", "Volume"):
        out[column] = pd.to_numeric(out[column], errors="coerce").astype(float)
    out.insert(0, "Ticker", symbol)
    out = out.sort_values("Date").drop_duplicates("Date", keep="last").reset_index(drop=True)
    out["Amount"] = float("nan")
    out["ChangesRatio"] = out["Close"].pct_change() * 100
    out["MarketCap"] = float("nan")
    out["Dividends"] = 0.0
    out["Splits"] = 1.0
    return out[_SCHEMA_COLS]


# ══════════════════════════════════════════════════════════════════════════════
# 검증
# ══════════════════════════════════════════════════════════════════════════════

def kst_now() -> datetime:
    return datetime.now(_KST)


def last_required_session(now_kst: datetime) -> date:
    """완결성으로 요구하는 마지막 날짜(포함). 18:00 KST 전이면 어제까지."""
    today = now_kst.date()
    return today if now_kst.hour >= TODAY_REQUIRED_FROM_KST_HOUR else today - timedelta(days=1)


def required_sessions(start: date, end: date) -> list[date]:
    """[start, end] 의 KRX 거래일(달력을 모르면 평일 — krx_calendar 와 같은 규칙)."""
    if end < start:
        return []
    return krx_calendar.trading_days(start, end)


def drop_closed_rows(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """KRX 휴장일(주말 포함) 행을 빼고, 뺐으면 등락률을 다시 계산한다. 반환: (남은 df, 뺀 행 수)."""
    if df.empty:
        return df, 0
    closed = df["Date"].map(lambda day: krx_calendar.session_status(day)[0] == "closed")
    out = df[~closed].reset_index(drop=True)
    if closed.any():
        out["ChangesRatio"] = out.groupby("Ticker")["Close"].pct_change() * 100
    return out, int(closed.sum())


def validate_values(df: pd.DataFrame) -> None:
    prices = df[["Open", "High", "Low", "Close"]].astype(float)
    finite = prices.apply(lambda column: column.map(math.isfinite)).all(axis=None)
    if not finite or not (prices > 0).all(axis=None):
        raise KrIndexError("kr_index_values_invalid")
    eps = 1e-9
    body_high = prices[["Open", "Close"]].max(axis=1)
    body_low = prices[["Open", "Close"]].min(axis=1)
    if ((prices["High"] + eps < body_high) | (prices["Low"] - eps > body_low)
            | (prices["Low"] - eps > prices["High"])).any():
        raise KrIndexError("kr_index_values_invalid")
    volume = df["Volume"].astype(float)
    if (volume.dropna() < 0).any():
        raise KrIndexError("kr_index_values_invalid")


def validate_complete(df: pd.DataFrame, start: date, end: date) -> None:
    """[start, end] 의 모든 KRX 거래일에 두 지수가 모두 있어야 한다."""
    present = set(zip(df["Ticker"], df["Date"]))
    missing = [(symbol, day) for day in required_sessions(start, end) for symbol in TICKERS
               if (symbol, day) not in present]
    if missing:
        days = sorted({day for _, day in missing})
        logger.error("kr_index_incomplete", extra={"public_metrics": {
            "kr_date": days[0].isoformat(), "kr_dates": len(days)}})
        raise KrIndexError("kr_index_incomplete")


def keep_stored_sessions(raw: pd.DataFrame, start: date, end: date) -> pd.DataFrame:
    """원천에서 빠졌지만 저장본에 있는 거래일을 저장본 행으로 채우고 등락률을 다시 계산한다.

    [start, end] 에서 채울 날이 한도를 넘으면 아무것도 채우지 않는다 → validate_complete 가 실패시킨다.
    start 앞의 여유 구간은 첫날 등락률에만 쓰이므로 한도 없이 채운다.
    """
    fetch_start = start - timedelta(days=_FETCH_BUFFER_DAYS)
    present = set(zip(raw["Ticker"], raw["Date"]))
    missing = {(symbol, day) for day in required_sessions(fetch_start, end) for symbol in TICKERS} - present
    if not missing:
        return raw
    frames = [ohlc_db.load_year(MARKET, year, strict=True) for year in sorted({day.year for _, day in missing})]
    frames = [frame for frame in frames if not frame.empty]
    if not frames:
        return raw
    stored = pd.concat(frames, ignore_index=True)
    stored["Date"] = pd.to_datetime(stored["Date"]).dt.date
    kept = stored[[key in missing for key in zip(stored["Ticker"], stored["Date"])]]
    days = sorted({day for day in kept["Date"] if day >= start})
    if kept.empty or len(days) > STORED_FILL_MAX_SESSIONS:
        return raw
    if days:
        logger.warning("kr_index_stored_sessions_kept", extra={"public_metrics": {
            "kr_date": days[0].isoformat(), "kr_dates": len(days)}})
    out = pd.concat([raw, kept[_SCHEMA_COLS]], ignore_index=True)
    out = out.sort_values(["Ticker", "Date"]).reset_index(drop=True)
    out["ChangesRatio"] = out.groupby("Ticker")["Close"].pct_change() * 100
    return out


def fill_from_fallback(raw: pd.DataFrame, start: date, end: date,
                       now_kst: datetime, fallback: Optional[Fetcher] = None) -> pd.DataFrame:
    """원천과 저장본 모두에 없는 거래일을 보조 원천으로 채우고 등락률을 다시 계산한다.

    빠진 날이 아직 확정 전이거나(다음 날 06:00 KST 전의 행은 장중 값일 수 있다), 한도를 넘거나, 보조 원천이 실패하거나, 겹치는 날 종가가 어긋나면 아무것도 채우지 않는다
    → validate_complete 가 실패시킨다.
    """
    present = set(zip(raw["Ticker"], raw["Date"]))
    missing = {(symbol, day) for day in required_sessions(start, end) for symbol in TICKERS} - present
    days = sorted({day for _, day in missing})
    unsettled_from = (now_kst - timedelta(hours=FALLBACK_SETTLED_HOUR)).date()
    if not days or days[-1] >= unsettled_from or len(days) > FALLBACK_FILL_MAX_SESSIONS:
        return raw
    fallback = fallback or _fdr_history
    frames = []
    for symbol in sorted({symbol for symbol, _ in missing}):
        try:
            other = normalize(fallback(symbol, start - timedelta(days=_FETCH_BUFFER_DAYS),
                                       end + timedelta(days=1)), symbol)
        except Exception:
            logger.warning("kr_index_fallback_failed")
            return raw
        ours = raw[raw["Ticker"] == symbol].set_index("Date")["Close"].astype(float)
        theirs = other.set_index("Date")["Close"].astype(float)
        # 확정 전 날은 두 원천이 장중 값으로 다를 수 있어 대조에도 쓰지 않는다.
        common = [day for day in ours.index.intersection(theirs.index) if day < unsettled_from]
        if len(common) < FALLBACK_MIN_OVERLAP or not all(
                math.isclose(ours.at[day], theirs.at[day], rel_tol=PRICE_BASIS_REL_TOL) for day in common):
            logger.warning("kr_index_fallback_mismatch")
            return raw
        frames.append(other[[(symbol, day) in missing for day in other["Date"]]])
    logger.warning("kr_index_fallback_used", extra={"public_metrics": {
        "kr_date": days[0].isoformat(), "kr_dates": len(days)}})
    out = pd.concat([raw, *frames], ignore_index=True)
    out = out.sort_values(["Ticker", "Date"]).reset_index(drop=True)
    out["ChangesRatio"] = out.groupby("Ticker")["Close"].pct_change() * 100
    return out


def validate_basis(df: pd.DataFrame) -> int:
    """저장본과 겹치는 날짜의 종가 대조. 반환: 비교한 행 수."""
    compared = 0
    for year in sorted({day.year for day in df["Date"]}):
        stored = ohlc_db.load_year(MARKET, year, strict=True)
        if stored.empty:
            continue
        stored = stored.copy()
        stored["Date"] = pd.to_datetime(stored["Date"]).dt.date
        last_by_ticker = stored.groupby("Ticker")["Date"].max().to_dict()
        old = stored.set_index(["Ticker", "Date"])["Close"]
        new = df[df["Date"].map(lambda day: day.year == year)].set_index(["Ticker", "Date"])["Close"]
        for key in old.index.intersection(new.index):
            if key[1] >= last_by_ticker.get(key[0], date.min):
                continue   # 마지막 저장일은 사후 수정 여지가 있어 면제
            before, after = float(old.at[key]), float(new.at[key])
            compared += 1
            if not (math.isfinite(before) and math.isclose(before, after, rel_tol=PRICE_BASIS_REL_TOL)):
                logger.error("kr_index_basis_mismatch", extra={"public_metrics": {
                    "kr_date": key[1].isoformat()}})
                raise KrIndexError("kr_index_basis_mismatch")
    return compared


# ══════════════════════════════════════════════════════════════════════════════
# 수집 + 저장 + 게시
# ══════════════════════════════════════════════════════════════════════════════

def collect_range(start: date, end: date, *, upload: bool,
                  fetcher: Optional[Fetcher] = None, now_kst: Optional[datetime] = None,
                  uploader=None, keep_stored: bool = False,
                  fallback: Optional[Fetcher] = None) -> dict:
    """[start, end] 를 수집·검증·저장(·게시). 오늘 미완성 봉은 저장하지 않는다.

    반환: {"start", "end", "rows", "sessions", "years", "compared"}
    """
    now_kst = now_kst or kst_now()
    end = min(end, last_required_session(now_kst))
    if end < start:
        logger.info("kr_index_up_to_date")
        return {"start": start, "end": end, "rows": 0, "sessions": 0, "years": [], "compared": 0}

    years = list(range(start.year, end.year + 1))
    # 1) 기준본 — 실패면 아무것도 쓰지 않는다. 게시할 거면 슬롯이 Drive 에 있어야 한다.
    states = ohlc_db.ensure_year_baselines(MARKET, years, download=upload)
    if upload and any(state == "absent" for state in states.values()):
        raise KrIndexError("kr_index_slot_absent")

    # 2) 원천 — 앞쪽 여유를 두고 받아 첫날 ChangesRatio 까지 채운다.
    raw = fetch(start - timedelta(days=_FETCH_BUFFER_DAYS), end, fetcher=fetcher)
    raw, dropped = drop_closed_rows(raw)
    if dropped:
        logger.warning("kr_index_closed_rows_excluded", extra={"public_metrics": {"kr_rows_dropped": dropped}})
    if keep_stored:
        raw = keep_stored_sessions(raw, start, end)
        raw = fill_from_fallback(raw, start, end, now_kst, fallback)
    df = raw[(raw["Date"] >= start) & (raw["Date"] <= end)].reset_index(drop=True)

    # 3) 검증 — 값 · 완결성 · 기준
    if df.empty:
        if required_sessions(start, end):
            raise KrIndexError("kr_index_incomplete")
        logger.info("kr_index_up_to_date")
        return {"start": start, "end": end, "rows": 0, "sessions": 0, "years": [], "compared": 0}
    validate_values(df)
    validate_complete(df, start, end)
    compared = validate_basis(df)

    # 4) 저장 — 연도별, ohlc_db 의 원자 교체·축소 가드를 그대로 쓴다.
    written = []
    for year, part in df.groupby(df["Date"].map(lambda day: day.year)):
        ohlc_db.save_year(part.reset_index(drop=True), MARKET, int(year))
        written.append(int(year))

    # 5) 게시 — 실패하면 실패로 끝낸다(조용히 넘어가면 하류가 낡은 지수로 돈다).
    if upload:
        failed = ohlc_db.upload_years(MARKET, written, uploader=uploader)
        if failed:
            raise ohlc_db.DriveSyncError(f"{MARKET} upload failed")

    sessions = int(df["Date"].nunique())
    logger.info("kr_index_saved", extra={"public_metrics": {
        "kr_date": end.isoformat(), "kr_dates": sessions, "kr_final_rows": int(len(df))}})
    return {"start": start, "end": end, "rows": int(len(df)), "sessions": sessions,
            "years": written, "compared": compared}


def daily_start(last_saved: date) -> date:
    """증분 시작일 = 마지막 저장일 앞 DAILY_REFETCH_SESSIONS 번째 거래일(그 날 포함)."""
    day = last_saved
    seen = 0
    while True:
        if krx_calendar.session_status(day)[0] != "closed":
            seen += 1
            if seen >= DAILY_REFETCH_SESSIONS:
                return day
        day -= timedelta(days=1)


def run_daily(*, upload: bool, fetcher: Optional[Fetcher] = None,
              now_kst: Optional[datetime] = None, uploader=None,
              fallback: Optional[Fetcher] = None) -> dict:
    """증분: 마지막 저장일 앞 5거래일 ~ 오늘(18:00 KST 전이면 어제)."""
    now_kst = now_kst or kst_now()
    today = now_kst.date()
    # 연초에 작년 파일만 있는 경우까지 보려고 올해·작년 기준본을 먼저 받는다.
    years = [today.year - 1, today.year]
    ohlc_db.ensure_year_baselines(MARKET, years, download=upload)
    last_saved = ohlc_db.get_last_date(MARKET)
    if last_saved is None:
        # 백필 전이다 — 증분이 1년치를 몰래 받지 않게 멈추고 사람에게 백필을 요구한다.
        raise KrIndexError("kr_index_baseline_absent")
    return collect_range(daily_start(last_saved), today, upload=upload, fetcher=fetcher,
                         now_kst=now_kst, uploader=uploader, keep_stored=True, fallback=fallback)


def run_backfill(start: date, end: Optional[date] = None, *, upload: bool,
                 fetcher: Optional[Fetcher] = None, now_kst: Optional[datetime] = None,
                 uploader=None) -> dict:
    """1회성 백필: start ~ end(기본 오늘). 기존 행과 병합(같은 키는 새 값), 겹치는 날짜는 기준 대조."""
    now_kst = now_kst or kst_now()
    return collect_range(start, end or now_kst.date(), upload=upload, fetcher=fetcher,
                         now_kst=now_kst, uploader=uploader)
