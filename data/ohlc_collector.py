"""
data/ohlc_collector.py — US 주식/ETF 및 크립토 OHLC 수집 (yfinance)

유니버스:
  - US    : S&P500 + NASDAQ100 + DOW30 + LukePicks (동적 크롤링)
            → input/us_universe.txt 파일 있으면 해당 파일 우선 사용
  - Crypto: CoinMarketCap Top 200 (동적 크롤링)
            → input/crypto_universe.txt 파일 있으면 해당 파일 우선 사용

출력 스키마 (OHLC):   Ticker | Date | Open | High | Low | Close | Volume |
                     Amount | ChangesRatio | MarketCap | Dividends | Splits
출력 스키마 (메타):   Ticker | Market | Sector | Industry | updated_at | QuoteType
  - Market: S&P500 / NASDAQ100 / DOW30 / ETF / US / Crypto
  - Sector/Industry: Yahoo Finance .info 기반 (주 1회 수집)
"""

import logging
import math
import re
import time
from datetime import date, datetime, timedelta, timezone
from io import StringIO
from pathlib import Path
from typing import Optional

import pandas as pd
import requests

try:
    from yfinance.exceptions import YFRateLimitError
except ImportError:
    YFRateLimitError = None

logger = logging.getLogger(__name__)


class CollectionIncompleteError(RuntimeError):
    """확인하지 못한 종목/세션을 완료 커서로 인증하지 않는다."""

    def __init__(self, code: str, tickers=()):
        self.code = code
        self.tickers = tuple(sorted(set(tickers)))
        super().__init__(code)

# ── 파일 override 경로 ────────────────────────────────────────────────────────
_UNIVERSE_FILES = {
    "us":     "input/us_universe.txt",
    "crypto": "input/crypto_universe.txt",
}

# ── MANUAL 보완 목록 (동적 크롤링 실패 시 최소 보장) ─────────────────────────
_MANUAL_US = [
    "SPY", "QQQ", "IWM", "DIA", "VOO", "VTI", "ARKK",
    "XLF", "XLE", "XLK", "XLV", "XLI", "XLC", "XLRE", "XLU", "XLP", "XLB", "XLY",
    "GLD", "SLV", "TLT", "HYG", "LQD", "EEM", "EFA", "VWO", "IEMG", "VEA",
    "SOXX", "SMH", "KWEB", "MCHI", "FXI",
    "NVDA", "AAPL", "MSFT", "AMZN", "GOOGL", "META", "TSLA", "AVGO",
    "LLY", "TSM", "JPM", "V", "UNH", "XOM", "MA", "JNJ", "PG",
    "COST", "HD", "NFLX", "CRM", "AMD", "INTC", "QCOM", "AMAT",
    "PLTR", "SMCI", "ARM", "MSTR", "COIN",
]

_MANUAL_CRYPTO = [
    "BTC-USD", "ETH-USD", "BNB-USD", "SOL-USD", "XRP-USD", "DOGE-USD", "ADA-USD",
    "AVAX-USD", "TRX-USD", "LINK-USD", "DOT-USD", "MATIC-USD", "LTC-USD", "BCH-USD",
    "UNI-USD", "ATOM-USD", "XLM-USD", "FIL-USD", "HBAR-USD", "ICP-USD",
    "NEAR-USD", "APT-USD", "ARB-USD", "OP-USD", "INJ-USD", "SUI-USD",
    "FTM-USD", "ALGO-USD", "VET-USD", "STX-USD",
]

_BATCH_SIZE = 50   # yfinance rate limit 방지
_BATCH_MAX_RETRIES = 3
_RATE_LIMIT_BACKOFF_SECONDS = [30, 60, 120]
_GENERIC_RETRY_BACKOFF_SECONDS = [5, 10, 20]
_CMC_TOP_N  = 200  # CoinMarketCap 상위 N개

# Parquet 저장 스키마 (ohlc_db._SCHEMA_COLS와 동일 순서)
_EXTENDED_COLS = [
    "Ticker", "Date", "Open", "High", "Low", "Close", "Volume",
    "Amount", "ChangesRatio", "MarketCap", "Dividends", "Splits",
]

# ── ETF 판별 세트 (Market 태그용) ─────────────────────────────────────────────
_ETF_SET = {
    "SPY", "QQQ", "IWM", "DIA", "VOO", "VTI", "ARKK",
    "XLF", "XLE", "XLK", "XLV", "XLI", "XLC", "XLRE", "XLU", "XLP", "XLB", "XLY",
    "GLD", "SLV", "TLT", "HYG", "LQD", "EEM", "EFA", "VWO", "IEMG", "VEA",
    "SOXX", "SMH", "KWEB", "MCHI", "FXI", "TQQQ", "SOXL", "GRNY",
}

# ── HTTP 세션 ─────────────────────────────────────────────────────────────────
_SESSION = requests.Session()
_SESSION.headers.update({
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
})


# ══════════════════════════════════════════════════════════════════════════════
# 유니버스 동적 크롤링 — US
# ══════════════════════════════════════════════════════════════════════════════

# 끝의 거래소 접미사 — 정의는 ohlc_db.EXCHANGE_SUFFIX_RE 한 곳. save_year() 가 같은
# 규칙으로 해외 상장 종목의 미국 휴장일 행을 걸러내므로 두 판정이 어긋나면 안 된다.
from data.ohlc_db import EXCHANGE_SUFFIX_RE as _EXCHANGE_SUFFIX_RE  # noqa: E402


def _normalize_ticker(raw: str) -> str:
    """티커 정규화: 공백 제거, 대문자, 특수문자 제거, '.' → '-'.
    단 끝의 거래소 접미사는 보존한다 — 모든 '.'을 '-'로 바꾸면 `U-UN.TO`(TSX)가
    `U-UN-TO`로 야후에 나가 매일 404 → 행이 없어 매일 신규 종목으로 재백필됐다
    (2026-09-05, Mr.Stock-Market-Crawler [BUG-TICKER] 2026-05-06과 같은 결함).
    클래스 구분자(`BRK.B`→`BRK-B`)는 야후가 하이픈만 받으므로 기존대로 변환한다."""
    t = str(raw).strip().upper().replace("$", "")
    m = _EXCHANGE_SUFFIX_RE.search(t)
    suffix = m.group(0) if m else ""
    base = t[:m.start()] if m else t
    base = re.sub(r"[^A-Z0-9\-]", "", base.replace(".", "-"))
    return base + suffix


def _fetch_sp500() -> list[str]:
    try:
        resp = _SESSION.get(
            "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies", timeout=15
        )
        resp.raise_for_status()
        tables = pd.read_html(StringIO(resp.text))
        tickers = tables[0]["Symbol"].dropna().tolist()
        logger.info(f"[Universe] S&P500: {len(tickers)}종목")
        return tickers
    except Exception as e:
        logger.warning(f"[Universe] S&P500 크롤링 실패: {e}")
        return []


def _fetch_nasdaq100() -> list[str]:
    try:
        resp = _SESSION.get("https://en.wikipedia.org/wiki/Nasdaq-100", timeout=15)
        resp.raise_for_status()
        tables = pd.read_html(StringIO(resp.text))
        for t in tables:
            for col in ("Ticker", "Symbol"):
                if col in t.columns:
                    tickers = t[col].dropna().tolist()
                    logger.info(f"[Universe] NASDAQ100: {len(tickers)}종목")
                    return tickers
    except Exception as e:
        logger.warning(f"[Universe] NASDAQ100 크롤링 실패: {e}")
    return []


def _fetch_dow30() -> list[str]:
    try:
        resp = _SESSION.get(
            "https://en.wikipedia.org/wiki/Dow_Jones_Industrial_Average", timeout=15
        )
        resp.raise_for_status()
        tables = pd.read_html(StringIO(resp.text))
        for t in tables:
            if "Symbol" in t.columns:
                tickers = t["Symbol"].dropna().tolist()
                logger.info(f"[Universe] DOW30: {len(tickers)}종목")
                return tickers
    except Exception as e:
        logger.warning(f"[Universe] DOW30 크롤링 실패: {e}")
    return []


_US_CATEGORY_VALUES = {"미국", "ETF"}
_KR_TICKER_PATTERN = re.compile(r"^\d{6}\.(KS|KQ)$", re.IGNORECASE)


def _load_luke_picks_from_drive() -> list[str]:
    """
    Google Drive에서 개인 관심종목 리스트를 다운로드하여 파싱.
    GOOGLE_SERVICE_ACCOUNT_JSON + GDRIVE_LUKE_PICKS_FILE_ID 둘 다 있어야 동작.
    둘 중 하나라도 없거나 실패하면 조용히 빈 리스트 반환 (필수 기능 아님).

    "구분"(시장분류) 컬럼이 있으면 미국/ETF로 분류된 행만 추출한다
    (Portfolio_ATR_Monitor의 Portfolio.xlsx와 동일 스키마 재사용 지원).
    구분 컬럼이 없으면 단순 티커 리스트로 간주하되, "6자리숫자.KS"/".KQ"
    형식의 한국 종목 코드는 티커 값 자체로 판별해 제외한다
    (실제 사용자 파일은 구분 컬럼 없이 이 형식으로 한국 종목을 구분함).
    """
    import os

    sa_json = os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON", "")
    file_id = os.environ.get("GDRIVE_LUKE_PICKS_FILE_ID", "")
    if not sa_json or not file_id:
        return []

    try:
        import io
        import json as _json
        from google.oauth2 import service_account
        from googleapiclient.discovery import build

        creds = service_account.Credentials.from_service_account_info(
            _json.loads(sa_json),
            scopes=["https://www.googleapis.com/auth/drive.readonly"],
        )
        service = build("drive", "v3", credentials=creds, cache_discovery=False)

        meta = service.files().get(fileId=file_id, fields="mimeType").execute()
        mime = meta.get("mimeType", "")

        if mime == "application/vnd.google-apps.spreadsheet":
            raw = service.files().export(
                fileId=file_id, mimeType="text/csv"
            ).execute()
            df = pd.read_csv(io.BytesIO(raw))
        elif mime in (
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            "application/vnd.ms-excel",
        ):
            raw = service.files().get_media(fileId=file_id).execute()
            df = pd.read_excel(io.BytesIO(raw))
        else:
            raw = service.files().get_media(fileId=file_id).execute()
            df = pd.read_csv(io.StringIO(raw.decode("utf-8")), sep=None, engine="python")

        if "구분" in df.columns:
            df = df[df["구분"].astype(str).str.strip().isin(_US_CATEGORY_VALUES)]

        for col in ("Ticker", "ticker", "Symbol"):
            if col in df.columns:
                tickers = df[col].dropna().astype(str).str.strip().tolist()
                tickers = [
                    t for t in tickers
                    if t and not _KR_TICKER_PATTERN.match(t)
                ]
                logger.info(f"[Universe] Drive LukePicks: {len(tickers)}종목")
                return tickers

        logger.warning("[Universe] Drive LukePicks: Ticker 컬럼 없음")
        return []

    except Exception as e:
        logger.warning(f"[Universe] Drive LukePicks 로드 실패: {e}")
        return []


def _build_us_universe() -> list[str]:
    """S&P500 + NASDAQ100 + DOW30 + LukePicks + MANUAL → 중복 제거."""
    raw: list[str] = []
    raw.extend(_fetch_sp500())
    raw.extend(_fetch_nasdaq100())
    raw.extend(_fetch_dow30())
    raw.extend(_load_luke_picks_from_drive())
    raw.extend(_MANUAL_US)

    seen: set[str] = set()
    result: list[str] = []
    for t in raw:
        t = _normalize_ticker(t)
        if t and t not in seen:
            seen.add(t)
            result.append(t)

    logger.info(f"[Universe] US 최종: {len(result)}종목 (중복 제거 후)")
    return result


# ══════════════════════════════════════════════════════════════════════════════
# 유니버스 동적 크롤링 — Crypto (CoinMarketCap Top 200)
# ══════════════════════════════════════════════════════════════════════════════

_CMC_URL = "https://api.coinmarketcap.com/data-api/v3/cryptocurrency/listing"
_CMC_PARAMS = {
    "start": "1", "limit": str(_CMC_TOP_N),
    "sortBy": "market_cap", "sortType": "desc",
    "convert": "USD", "cryptoType": "all", "tagType": "all",
}


def _fetch_cmc_top200() -> list[str]:
    """CoinMarketCap Top 200 → yfinance 형식 티커 목록 (BTC-USD 등)."""
    try:
        sess = requests.Session()
        sess.headers.update({"User-Agent": _SESSION.headers["User-Agent"], "Accept": "application/json"})
        resp = sess.get(_CMC_URL, params=_CMC_PARAMS, timeout=30)
        resp.raise_for_status()
        data = resp.json()

        crypto_list = data.get("data", {}).get("cryptoCurrencyList", [])
        if not crypto_list:
            crypto_list = data.get("data", [])

        tickers = _cmc_items_to_tickers(crypto_list)
        logger.info(f"[Universe] CoinMarketCap Top {len(tickers)}종목")
        return tickers
    except Exception as e:
        logger.warning(f"[Universe] CoinMarketCap 크롤링 실패: {e}")
        return []


def _cmc_items_to_tickers(items, top_n: int = _CMC_TOP_N) -> list[str]:
    """CMC 목록 → yfinance 티커(`{SYMBOL}-USD`). 비ASCII 심볼(예: '币安人生')은 야후에
    존재할 수 없어 제외한다 — 남겨두면 매 실행 신규 종목으로 백필을 시도해 404/레이트리밋
    노이즈만 남긴다(2026-09-05)."""
    tickers, skipped = [], []
    for item in (items or [])[:top_n]:
        symbol = str(item.get("symbol", "") or "").upper().strip()
        if not symbol:
            continue
        if not symbol.isascii():
            skipped.append(symbol)
            continue
        tickers.append(f"{symbol}-USD")
    if skipped:
        logger.info(f"[Universe] 비ASCII 심볼 {len(skipped)}개 제외(야후 조회 불가): {skipped}")
    return tickers


def _build_crypto_universe() -> list[str]:
    """CoinMarketCap Top 200 → 실패 시 MANUAL 폴백."""
    tickers = _fetch_cmc_top200()
    if tickers:
        return tickers
    logger.warning("[Universe] CMC 실패 → MANUAL 폴백 사용")
    return list(_MANUAL_CRYPTO)


# ══════════════════════════════════════════════════════════════════════════════
# 유니버스 로드 (공개 API)
# ══════════════════════════════════════════════════════════════════════════════

def load_tickers(market: str) -> list[str]:
    """
    티커 목록 로드.
    1순위: input/{market}_universe.txt 파일 (있으면 그대로 사용)
    2순위: 동적 크롤링 (US: Wikipedia, Crypto: CoinMarketCap)
    """
    txt_path = Path(_UNIVERSE_FILES.get(market, ""))
    if txt_path.exists():
        tickers = []
        with open(txt_path, "r", encoding="utf-8") as f:
            for line in f:
                t = line.strip()
                if t and not t.startswith("#"):
                    tickers.append(t)
        if tickers:
            logger.info(f"[OhlcCollector] {market} 파일 로드: {len(tickers)}종목 ({txt_path})")
            return tickers
        logger.warning(f"[OhlcCollector] {txt_path} 비어 있음 → 동적 크롤링으로 전환")

    if market == "us":
        return _build_us_universe()
    else:
        return _build_crypto_universe()


# ══════════════════════════════════════════════════════════════════════════════
# 핵심 수집 함수
# ══════════════════════════════════════════════════════════════════════════════

def _finalize_ticker_frame(df_t: pd.DataFrame, label: str) -> Optional[pd.DataFrame]:
    """
    yfinance 원본 프레임 → 저장 스키마로 정규화.

    label은 결과 Ticker 컬럼에 기록할 이름이다. 크립토 티커 충돌 보정
    (_retry_crypto_with_search)에서 실제 조회 심볼(HYPE32196-USD)과
    저장할 이름(HYPE-USD)이 달라지므로 분리해서 받는다.
    """
    # yfinance multi.reindex_dfs는 거래소별 날짜의 합집합으로 배치를 정렬한다.
    # 이때 생긴 전체 결측 행만 제거한다. 일부 가격만 결측인 행은 아래서 거절한다.
    df_t = df_t.dropna(how="all").copy()
    if df_t.empty:
        return None
    # 저장 컬럼의 기존 Dividends=0/Splits=1 의미는 유지한다. 실제 이벤트는
    # 별도 후보 검증에 사용하며, 이력 정책 결정 없이 조정 기준을 덮지 않는다.
    actions_complete = {"Dividends", "Stock Splits"}.issubset(df_t.columns)
    action_seen = False
    if actions_complete:
        dividends = pd.to_numeric(df_t["Dividends"], errors="coerce")
        splits = pd.to_numeric(df_t["Stock Splits"], errors="coerce")
        actions_complete = bool(dividends.notna().all() and splits.notna().all())
        action_seen = bool(dividends.fillna(0).ne(0).any()
                           or (~splits.fillna(0).isin([0, 1])).any())
        if "Capital Gains" in df_t:
            gains = pd.to_numeric(df_t["Capital Gains"], errors="coerce")
            actions_complete = actions_complete and bool(gains.notna().all())
            action_seen = action_seen or bool(gains.fillna(0).ne(0).any())
    # tz 제거 및 Date 변환
    df_t = df_t.reset_index()
    date_col = df_t.columns[0]  # 'Date' or 'Datetime'
    df_t[date_col] = pd.to_datetime(df_t[date_col])
    if df_t[date_col].dt.tz is not None:
        df_t[date_col] = df_t[date_col].dt.tz_localize(None)
    df_t[date_col] = df_t[date_col].dt.date
    df_t = df_t.rename(columns={date_col: "Date"})

    # 컬럼 정규화
    df_t = df_t.rename(columns={
        "open": "Open", "high": "High", "low": "Low",
        "close": "Close", "volume": "Volume",
    })

    df_t["Ticker"] = label
    values = df_t[["Open", "High", "Low", "Close", "Volume"]].apply(pd.to_numeric, errors="coerce")
    if not values.apply(lambda column: column.map(math.isfinite)).all().all():
        raise CollectionIncompleteError("price_values_unverified", [label])
    df_t[values.columns] = values
    keep = ["Ticker", "Date", "Open", "High", "Low", "Close", "Volume"]
    df_t = df_t[[c for c in keep if c in df_t.columns]]

    # Close 유효한 행만
    df_t = df_t.dropna(subset=["Close"])
    df_t = df_t[df_t["Close"] > 0]
    if df_t.empty:
        return None

    # ── 파생 컬럼 추가 ────────────────────────────────────
    df_t = df_t.sort_values("Date").reset_index(drop=True)
    # Amount = Close × Volume (거래대금)
    df_t["Amount"] = df_t["Close"] * df_t["Volume"]
    # ChangesRatio = (Close / PrevClose - 1) × 100, 첫날 NaN
    df_t["ChangesRatio"] = df_t["Close"].pct_change() * 100
    # MarketCap: daily update 시 채워짐
    df_t["MarketCap"] = float("nan")
    # Dividends / Splits 초기값
    df_t["Dividends"] = 0.0
    df_t["Splits"]    = 1.0
    df_t.attrs["source_actions"] = {"complete": actions_complete, "observed": action_seen}
    return df_t


# ── 크립토 티커 충돌 보정 ─────────────────────────────────────────────────────
# Yahoo는 심볼이 겹치는 코인을 구분하려고 숫자 접미사를 붙인다
# (예: HYPE-USD는 존재하지 않고 HYPE32196-USD로만 조회됨).
# yf.download()는 exact match만 하므로 이런 종목은 예외도 없이 빈 응답이 되어
# failed 목록에도 안 남고 조용히 누락된다.
#
# 이 접미사는 CoinMarketCap id와 일치한다 (2026-08-12 전수 확인:
# APT21794 / GRT6719 / COMP5692 / POL28321 / PI35697 / HYPE32196 — CMC id와 6/6 일치).
# 유니버스를 CMC에서 받아오므로 id를 이미 갖고 있어 검색 없이 티커를 직접 구성할 수 있다.
_crypto_symbol_cache: dict[str, Optional[str]] = {}
_cmc_id_cache: Optional[dict[str, tuple[int, float]]] = None

# 재탐색으로 실제 데이터를 받아낸 심볼 {원래 티커: 조회 심볼}.
#
# ⚠️ 이걸 기록하지 않으면 오염이 재발한다. plain 심볼이 "최근" 시세를 안 주는
#    종목(옛 토큰이 이미 거래정지)은 프로브 단계에서 CMC id 티커로 복구되는데,
#    복구 데이터는 원래 티커명으로 라벨링되므로 CMC 가격과 일치해
#    resolve_symbol_overrides가 "교체 불필요"로 판정한다. 그런데 옛 토큰은
#    **과거에는 거래됐기 때문에** 연도별 조회에서 plain 심볼로 나가면 그 시절
#    데이터가 멀쩡히 반환되어 저장된다. UNI/COMP/APT/SUI가 정확히 이렇게 오염됐다.
_discovered_symbols: dict[str, str] = {}


def _cmc_listing() -> dict[str, tuple[int, float]]:
    """
    CMC 목록의 심볼 → (id, 현재가) 매핑. 프로세스당 1회만 조회하고 캐싱한다.

    id는 Yahoo 접미사 티커를 구성하는 데, 가격은 Yahoo가 준 데이터가 정말 그 코인의
    것인지 검증하는 데 쓴다 (resolve_symbol_overrides 참조).
    """
    global _cmc_id_cache
    if _cmc_id_cache is not None:
        return _cmc_id_cache

    listing: dict[str, tuple[int, float]] = {}
    try:
        sess = requests.Session()
        sess.headers.update({"User-Agent": _SESSION.headers["User-Agent"],
                             "Accept": "application/json"})
        resp = sess.get(_CMC_URL, params=_CMC_PARAMS, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        crypto_list = data.get("data", {}).get("cryptoCurrencyList", [])
        if not crypto_list:
            crypto_list = data.get("data", [])
        for item in crypto_list:
            symbol = str(item.get("symbol", "")).upper().strip()
            cmc_id = item.get("id")
            quotes = item.get("quotes", [])
            price = None
            if isinstance(quotes, list) and quotes:
                price = quotes[0].get("price")
            elif isinstance(quotes, dict):
                price = quotes.get("USD", {}).get("price")
            if symbol and cmc_id:
                listing[symbol] = (int(cmc_id), float(price) if price else 0.0)
        logger.info(f"[CryptoResolve] CMC 목록 {len(listing)}종목 로드 (id + 가격)")
    except Exception as e:
        logger.warning(f"[CryptoResolve] CMC 목록 조회 실패: {e}")

    _cmc_id_cache = listing
    return listing


def _cmc_symbol_id_map() -> dict[str, int]:
    """심볼 → CMC id (하위 호환용 얇은 래퍼)."""
    return {sym: cid for sym, (cid, _price) in _cmc_listing().items()}


# Yahoo가 준 가격이 CMC 가격과 이 배율 이상 어긋나면 다른 토큰으로 본다.
# 거래소 간 가격차나 조회 시점 차이는 보통 수 % 수준이라 5배는 충분히 여유 있는 값이고,
# 실제 오염 사례는 121배(ARB)~수십만 배(O, NEX)로 압도적으로 크다.
_CMC_PRICE_MISMATCH_RATIO = 5.0


def resolve_symbol_overrides(
    tickers: list[str],
    observed_prices: dict[str, float],
    listing: dict[str, tuple[int, float]] | None = None,
) -> dict[str, str]:
    """
    plain `{SYM}-USD`가 실제로 다른 토큰인 종목을 찾아 `{SYM}{CMCid}-USD`로 교체한다.

    ⚠️ 이 문제는 "데이터 없음"과 성격이 완전히 다르다. Yahoo는 심볼이 겹칠 때 CMC id
       접미사 티커를 새 코인에 배정하고 plain 심볼은 먼저 쓰던 다른 토큰에 남겨둔다.
       그래서 plain 조회는 **에러 없이 성공**하지만 완전히 다른 자산의 시세를 준다.
       누락은 시끄럽게 드러나는 반면 이건 조용히 틀려서 훨씬 위험하다.

    실측 (2026-08-13, CMC Top 200 중 13종목):
        ARB   plain $0.000629 vs 실제 Arbitrum  $0.0759  (121배)
        JUP   plain $0.000260 vs 실제 Jupiter   $0.1692  (8280배)
        AERO  plain $0.000036 vs 실제 Aerodrome $0.4112  (11538배)

    Args:
        tickers:         검사할 원래 티커 목록 ("ARB-USD" 형식)
        observed_prices: Yahoo에서 실제로 받은 최근 종가 {티커: 가격}
        listing:         CMC 심볼 → (id, 가격). 생략하면 조회한다.

    Returns:
        {원래 티커: 대체 Yahoo 심볼}. 교체가 필요 없으면 빈 dict.
    """
    if listing is None:
        listing = _cmc_listing()

    overrides: dict[str, str] = {}
    for ticker in tickers:
        observed = observed_prices.get(ticker)
        if not observed or observed <= 0:
            continue   # 조회 자체가 안 된 종목은 Search 폴백이 담당한다

        symbol = re.sub(r"-USD[T]?$", "", ticker.strip().upper())
        entry = listing.get(symbol)
        if not entry:
            continue   # CMC에 없으면 비교 기준이 없다
        cmc_id, cmc_price = entry
        if not cmc_price or cmc_price <= 0:
            continue

        ratio = max(observed, cmc_price) / min(observed, cmc_price)
        if ratio > _CMC_PRICE_MISMATCH_RATIO:
            overrides[ticker] = f"{symbol}{cmc_id}-USD"
            logger.warning(
                f"[CryptoResolve] {ticker} 가격 불일치 {ratio:,.0f}배 "
                f"(Yahoo {observed:.8g} vs CMC {cmc_price:.8g}) → {overrides[ticker]} 로 교체"
            )

    return overrides


def _search_crypto_yahoo_ticker(symbol: str) -> Optional[str]:
    """
    Yahoo Finance Search로 크립토 실제 티커 탐색 (보조 수단).

    ⚠️ 단독으로는 신뢰할 수 없다. 주식 티커와 겹치는 심볼에서는 관련도 순위에
       밀려 암호화폐가 아예 반환되지 않는다 (APT → Alpha Pro Tech/Aptiv만 나오고
       max_results를 30으로 늘려도 CRYPTOCURRENCY 결과가 0건). 오답도 나온다
       (POL 검색 결과에 Polkadot의 DOT-USD가 섞임). 그래서 CMC id 후보를 먼저
       쓰고 이 함수는 CMC 목록에 없는 종목의 폴백으로만 사용한다.

    정규식을 `^{SYMBOL}\\d*-USD$`로 제한해 위 오답이 채택되는 것을 막는다.
    """
    if symbol in _crypto_symbol_cache:
        return _crypto_symbol_cache[symbol]

    found = None
    try:
        import yfinance as yf
        for q in yf.Search(symbol, max_results=20).quotes:
            yt = str(q.get("symbol", ""))
            if re.match(rf"^{re.escape(symbol)}\d*-USD$", yt, re.IGNORECASE):
                found = yt
                break
    except Exception as e:
        logger.debug(f"[CryptoResolve] {symbol} 검색 실패: {e}")

    _crypto_symbol_cache[symbol] = found
    return found


def _retry_crypto_missing(
    missing: list[str],
    start: str,
    end: str,
    already_queried: Optional[dict[str, str]] = None,
) -> list[pd.DataFrame]:
    """
    배치 수집에서 데이터가 하나도 안 나온 크립토 티커를 대체 심볼로 재수집한다.

    후보 우선순위:
      1. {SYMBOL}{CMC_id}-USD  — 결정적 매핑, 네트워크 조회 없음
      2. yf.Search 결과        — CMC 목록에 없는 종목의 폴백

    ⚠️ 저장되는 Ticker 값은 반드시 원래 이름(HYPE-USD)을 유지해야 한다.
       parquet의 Ticker가 유니버스/워치리스트와 달라지면 소비 측
       (Trading-AI-Pipeline의 CustomChartFetcher 등)이 종목을 못 찾는다.

    Args:
        already_queried: 본 배치에서 각 티커를 실제로 어떤 심볼로 조회했는지
            ({원래 티커: 조회 심볼}). 상장 전 구간에서는 정상적으로 빈 응답이
            오는데, symbol_overrides로 이미 {SYM}{id}-USD를 조회한 뒤라면 같은
            심볼을 또 받는 것은 순수 낭비다. 백필은 연도 × 종목으로 도는 탓에
            이 낭비가 곱해지므로 여기서 걸러낸다.
    """
    import yfinance as yf

    id_map = _cmc_symbol_id_map()
    already_queried = already_queried or {}
    recovered: list[pd.DataFrame] = []

    for ticker in missing:
        original = ticker.strip().upper()
        symbol = re.sub(r"-USD[T]?$", "", original)
        tried = {already_queried.get(ticker, ticker).upper(), original}

        candidates: list[str] = []
        cmc_id = id_map.get(symbol)
        if cmc_id:
            candidates.append(f"{symbol}{cmc_id}-USD")

        for cand in candidates + ["__search__"]:
            if cand == "__search__":
                # CMC id 후보가 없거나 실패했을 때만 검색 (네트워크 절약)
                cand = _search_crypto_yahoo_ticker(symbol)
                if not cand or cand in candidates:
                    break
            if cand.upper() in tried:
                continue
            tried.add(cand.upper())

            try:
                raw = yf.download(cand, start=start, end=end, auto_adjust=True, actions=True,
                                  progress=False, threads=False)
                if raw is None or raw.empty:
                    continue
                if isinstance(raw.columns, pd.MultiIndex):
                    raw = raw.xs(cand, axis=1, level=1)
                df_t = _finalize_ticker_frame(raw.copy(), ticker)
                if df_t is not None:
                    logger.info(f"[CryptoResolve] {ticker} → {cand} 로 복구 ({len(df_t)}행)")
                    # 이후 연도 조회가 plain 심볼(옛 토큰)로 새지 않도록 기록해 둔다.
                    _discovered_symbols[ticker] = cand
                    recovered.append(df_t)
                    break
            except Exception as e:
                logger.debug(f"[CryptoResolve] {ticker}({cand}) 재수집 실패: {e}")
            finally:
                time.sleep(0.3)

    return recovered


def purge_targets(symbol_overrides: dict[str, str], failed: list[str]) -> list[str]:
    """
    저장 시 기존 행을 통째로 걷어낼 종목 목록.

    ⚠️ 반드시 좁게 잡아야 한다. 유니버스 전체를 무조건 purge하게 만들었더니
       배치 다운로드가 레이트리밋으로 실패한 종목이 기존 데이터까지 통째로
       잃었다 — 실제로 crypto 2022년이 161종목에서 33종목으로 줄었다.

    그래서 두 조건을 모두 만족하는 종목만 대상으로 한다.
      1. 심볼이 잘못됐다고 판명됨 (symbol_overrides에 있음)
         → 기존에 저장된 데이터가 다른 토큰의 것이므로 지우는 게 맞다.
      2. 이번 조회가 하드 실패하지 않음
         → 실패한 종목까지 지우면 "오염된 데이터"가 "데이터 없음"으로 바뀔 뿐이다.

    override가 없는 종목은 기존 행 단위 병합이 그대로 적용되어 데이터가 보존된다.
    """
    failed_set = {str(t).strip().upper() for t in failed}
    return [t for t in symbol_overrides if t.strip().upper() not in failed_set]


_SUSPECT_PRICE_RATIO = 2.0
"""plain 시세가 CMC 와 이만큼 넘게 어긋나면 의심한다(교체 확정은 아니다)."""
_CONFIRM_PRICE_RATIO = 1.5
"""의심 종목은 CMC id 심볼의 시세가 CMC 와 이 안으로 맞을 때만 교체한다."""


def confirm_suspect_overrides(tickers, latest, last_seen, decided, start, end,
                              listing=None, fetch=None) -> dict[str, str]:
    """5배 기준에 안 걸린 겹친 심볼을 CMC id 심볼의 실제 시세로 확인해 교체한다.

    2026-10-01 XCN-USD: plain 은 0.00104 에 고정된 죽은 토큰(09-26 이후 봉 없음), CMC 는
    0.00466 — 4.5배라 5배 기준을 통과해 매일 다른 토큰이 저장되고 커서까지 묶였다.
    기준만 낮추면 변동성 큰 코인을 오판하므로, 2배 넘게 어긋나거나 최근 봉이 끊긴
    종목만 의심하고 `{SYM}{CMCid}-USD` 가 CMC 와 1.5배 안으로 맞을 때만 교체한다.
    """
    listing = _cmc_listing() if listing is None else listing
    fetch = fetch or (lambda symbols: fetch_ohlc_range(symbols, start, end)[0])
    newest = max(last_seen.values()) if last_seen else None
    candidates = {}
    for ticker in tickers:
        if ticker in decided or ticker not in latest:
            continue
        symbol = re.sub(r"-USD[T]?$", "", ticker.strip().upper())
        entry = listing.get(symbol)
        if not entry or not entry[1] or entry[1] <= 0 or not latest[ticker] or latest[ticker] <= 0:
            continue
        ratio = max(latest[ticker], entry[1]) / min(latest[ticker], entry[1])
        stalled = newest is not None and (newest - last_seen[ticker]).days > STALE_TICKER_DAYS
        if ratio > _SUSPECT_PRICE_RATIO or stalled:
            candidates[ticker] = (f"{symbol}{entry[0]}-USD", entry[1])
    if not candidates:
        return {}
    try:
        probe = fetch([alt for alt, _ in candidates.values()])
    except Exception:
        return {}
    if probe is None or probe.empty:
        return {}
    closes = probe.sort_values("Date").groupby("Ticker")["Close"].last().to_dict()
    confirmed = {}
    for ticker, (alt, cmc_price) in candidates.items():
        close = closes.get(alt)
        if close and close > 0 and max(close, cmc_price) / min(close, cmc_price) <= _CONFIRM_PRICE_RATIO:
            confirmed[ticker] = alt
            logger.warning("[CryptoResolve] 의심 종목 교체 확인")
    return confirmed


def build_symbol_overrides(tickers: list[str], probe_days: int = 7) -> dict[str, str]:
    """
    실행 시작 시 1회 호출해 "plain 심볼이 다른 토큰인" 종목의 교체 맵을 만든다.

    최근 며칠 시세만 받아 CMC 가격과 대조한다. 과거 연도 데이터로는 비교할 수 없어
    (몇 년 전 가격과 오늘 CMC 가격은 당연히 다르다) 반드시 최신 구간으로 판정한 뒤,
    그 결과를 모든 연도 수집에 재사용해야 한다.
    """
    crypto = [t for t in tickers if t.strip().upper().endswith(("-USD", "-USDT"))]
    if not crypto:
        return {}

    end_dt = date.today() + timedelta(days=1)
    start_dt = end_dt - timedelta(days=probe_days)
    # 여기서도 _retry_crypto_missing이 그대로 동작한다. plain 심볼이 최근 시세를
    # 아예 안 주는 종목(예전 토큰이 이미 죽은 경우)은 이 단계에서 CMC id 티커로
    # 복구되고, 그 결과가 CMC 가격과 맞으므로 override 대상에서 자연히 빠진다.
    probe, _ = fetch_ohlc_range(
        crypto, start_dt.strftime("%Y-%m-%d"), end_dt.strftime("%Y-%m-%d"),
    )
    if probe.empty:
        logger.warning("[CryptoResolve] 심볼 검증용 시세를 받지 못함 — 교체 없이 진행")
        return {}

    ordered = probe.sort_values("Date")
    latest = ordered.groupby("Ticker")["Close"].last().to_dict()
    overrides = resolve_symbol_overrides(crypto, latest)
    last_seen = pd.to_datetime(ordered.groupby("Ticker")["Date"].last()).dt.date.to_dict()
    overrides.update(confirm_suspect_overrides(crypto, latest, last_seen, overrides,
                                               start_dt.strftime("%Y-%m-%d"),
                                               end_dt.strftime("%Y-%m-%d")))

    # 가격 대조로는 안 걸리지만 프로브의 재탐색이 실제로 알아낸 심볼도 합친다.
    # 이게 빠지면 옛 토큰이 거래정지된 종목(UNI/COMP/APT/SUI 등)이 연도별 조회에서
    # 다시 plain 심볼로 나가 과거 시절 데이터를 그대로 가져온다.
    promoted = {t: s for t, s in _discovered_symbols.items()
                if t in set(crypto) and t not in overrides}
    if promoted:
        logger.info(f"[CryptoResolve] 재탐색으로 알아낸 심볼 {len(promoted)}종목 추가 반영")
        overrides.update(promoted)

    logger.info(
        f"[CryptoResolve] 심볼 검증 완료: {len(latest)}종목 확인, {len(overrides)}종목 교체"
    )
    return overrides


def _within_range(frames: list[pd.DataFrame], start: str, end: str) -> list[pd.DataFrame]:
    """[start, end) 밖의 행을 버리고, 남는 행이 없는 종목은 뺀다. attrs 는 잇는다."""
    first, stop = pd.Timestamp(start).date(), pd.Timestamp(end).date()
    kept = []
    for frame in frames:
        days = pd.to_datetime(frame["Date"]).dt.date
        inside = frame[(days >= first) & (days < stop)]
        if inside.empty:
            continue
        inside = inside.reset_index(drop=True)
        inside.attrs = dict(frame.attrs)    # 불리언 색인은 attrs(배당·분할 관측)를 잃는다.
        kept.append(inside)
    return kept


def fetch_ohlc_range(
    tickers: list[str],
    start: str,
    end: str,
    symbol_overrides: Optional[dict[str, str]] = None,
) -> tuple[pd.DataFrame, list[str]]:
    """
    yfinance batch download → flat DataFrame (Ticker | Date | Open | High | Low | Close | Volume)

    - 50개씩 배치 처리 (rate limit 방지)
    - MultiIndex → flat 변환 (단일/복수 ticker 모두 처리)
    - tz 제거, 중복 제거
    - 실패 종목 로깅 후 계속
    - 크립토(-USD)는 배치에서 빈 응답이면 yf.Search로 실제 심볼 재탐색 후 재수집

    Args:
        tickers: 수집할 티커 목록
        start:   시작일 "YYYY-MM-DD"
        end:     종료일 "YYYY-MM-DD" (exclusive, yfinance 관례)
    """
    try:
        import yfinance as yf
    except ImportError:
        raise ImportError("yfinance를 설치하세요: pip install yfinance")

    try:
        from tqdm import tqdm
        batch_iter = tqdm(
            range(0, len(tickers), _BATCH_SIZE),
            desc=f"OHLC fetch {start[:7]}",
            unit="batch",
        )
    except ImportError:
        batch_iter = range(0, len(tickers), _BATCH_SIZE)

    all_rows: list[pd.DataFrame] = []
    failed: list[str] = []

    # 원래 티커 → 실제 조회에 쓸 Yahoo 심볼. 저장 라벨은 언제나 원래 티커를 쓴다
    # (parquet의 Ticker가 유니버스와 달라지면 소비 측이 종목을 못 찾는다).
    query_of = {t: (symbol_overrides or {}).get(t, t) for t in tickers}

    for i in batch_iter:
        batch = tickers[i: i + _BATCH_SIZE]
        query_batch = [query_of[t] for t in batch]
        batch_no = i // _BATCH_SIZE + 1
        total_batches = (len(tickers) + _BATCH_SIZE - 1) // _BATCH_SIZE

        logger.debug(
            f"[OhlcCollector] 배치 {batch_no}/{total_batches} "
            f"({len(batch)}종목, {start}~{end})"
        )

        raw = None
        for attempt in range(_BATCH_MAX_RETRIES + 1):
            try:
                raw = yf.download(
                    query_batch,
                    start=start,
                    end=end,
                    auto_adjust=True,
                    actions=True,
                    progress=False,
                    group_by="ticker",
                    threads=True,
                )
                break
            except Exception as e:
                is_rate_limit = (
                    YFRateLimitError is not None and isinstance(e, YFRateLimitError)
                )
                if attempt >= _BATCH_MAX_RETRIES:
                    logger.warning(
                        f"[OhlcCollector] 배치 {batch_no} 다운로드 실패 "
                        f"(재시도 {_BATCH_MAX_RETRIES}회 모두 소진): {e}"
                    )
                    failed.extend(batch)
                    raw = None
                    break
                backoff = (
                    _RATE_LIMIT_BACKOFF_SECONDS if is_rate_limit
                    else _GENERIC_RETRY_BACKOFF_SECONDS
                )[attempt]
                kind = "rate limit" if is_rate_limit else "일시적 오류"
                logger.warning(
                    f"[OhlcCollector] 배치 {batch_no} 다운로드 실패({kind}): {e} "
                    f"— {backoff}초 후 재시도 ({attempt + 1}/{_BATCH_MAX_RETRIES})"
                )
                time.sleep(backoff)

        if raw is None:
            continue

        if raw.empty:
            logger.warning(f"[OhlcCollector] 배치 {batch_no} 빈 응답")
            continue

        # ── MultiIndex / 단일 ticker 분기 처리 ──────────────────────────────
        for ticker in batch:
            try:
                # 조회는 교체된 심볼로, 저장 라벨은 원래 티커로.
                df_t = _extract_ticker_df(raw, query_of[ticker], len(query_batch))
                if df_t is None or df_t.empty:
                    continue
                df_t = _finalize_ticker_frame(df_t, ticker)
                if df_t is not None:
                    all_rows.append(df_t)
            except Exception as e:
                logger.debug(f"[OhlcCollector] {ticker} 처리 실패: {e}")
                failed.append(ticker)

        # 배치 간 딜레이 (rate limit)
        time.sleep(1.0)

    # ── 크립토 티커 충돌 보정 ────────────────────────────────────────────────
    # 배치에서 한 행도 못 받은 -USD 종목은 Yahoo 심볼 불일치(숫자 접미사) 가능성이
    # 있으므로 Search로 실제 심볼을 찾아 재수집한다. 상장 전 구간이라 정말로
    # 데이터가 없는 경우엔 Search도 빈손이라 그대로 넘어간다.
    collected = {t for df_t in all_rows for t in df_t["Ticker"].unique()}
    missing_crypto = [
        t for t in tickers
        if t not in collected and t.strip().upper().endswith(("-USD", "-USDT"))
    ]
    if missing_crypto:
        logger.info(
            f"[OhlcCollector] 크립토 빈 응답 {len(missing_crypto)}종목 → "
            f"대체 심볼 재탐색 시도: {missing_crypto[:20]}"
        )
        all_rows.extend(_retry_crypto_missing(missing_crypto, start, end,
                                               already_queried=query_of))

    # 요청 구간에 봉이 없으면 야후는 빈 응답 대신 그 직전 거래일 봉을 준다(2027-01-01 휴장일에
    # 2027년을 요청하자 46종목 모두 2026-12-31 봉). 그대로 두면 연도 파일에 다른 해 행이 섞여
    # 저장 전 검사에서 시장 전체가 실패한다 — 요청한 구간의 행만 남긴다.
    all_rows = _within_range(all_rows, start, end)

    recovered = {ticker for frame in all_rows for ticker in frame["Ticker"].unique()}
    failed = sorted(set(failed) - recovered)

    if failed:
        logger.warning(f"[OhlcCollector] 실패 종목 ({len(failed)}개): {failed[:20]}")

    if not all_rows:
        logger.warning(f"[OhlcCollector] {start}~{end} 수집 결과 없음")
        return pd.DataFrame(columns=_EXTENDED_COLS), failed

    result = pd.concat(all_rows, ignore_index=True)

    # 중복 제거
    result = result.drop_duplicates(subset=["Ticker", "Date"], keep="last")
    result = result.sort_values(["Ticker", "Date"]).reset_index(drop=True)

    # 컬럼 순서 통일
    result = result[[c for c in _EXTENDED_COLS if c in result.columns]]
    result.attrs["ohlc_request"] = {
        "provider": "yfinance", "auto_adjust": True, "actions_requested": True,
        "start": start, "end_exclusive": end,
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "actions_complete": all(frame.attrs.get("source_actions", {}).get("complete") is True
                                for frame in all_rows),
        "action_tickers": sorted({str(ticker) for frame in all_rows
            if frame.attrs.get("source_actions", {}).get("observed")
            for ticker in frame["Ticker"].unique()}),
    }

    logger.info(
        f"[OhlcCollector] 수집 완료: {start}~{end} "
        f"→ {len(result):,}행, {result['Ticker'].nunique()}종목"
    )
    return result, failed


def _extract_ticker_df(raw: pd.DataFrame, ticker: str, batch_size: int) -> Optional[pd.DataFrame]:
    """
    yfinance 응답에서 단일 ticker DataFrame 추출.
    단일 ticker / MultiIndex 양쪽 처리.
    """
    cols = raw.columns

    if batch_size == 1 and not isinstance(cols, pd.MultiIndex):
        # 단일 ticker이면서 flat 컬럼: 그대로 사용
        return raw.copy()

    # ⚠️ 배치가 1이어도 최신 yfinance는 MultiIndex 컬럼을 줄 수 있다. 예전에는
    #    batch_size == 1이면 무조건 flat이라고 보고 raw를 그대로 돌려줬는데, 그러면
    #    _finalize_ticker_frame이 'Close'를 못 찾아 그 종목이 통째로 실패한다.
    #    _BATCH_SIZE=50이라 드물어 보이지만 유니버스가 201종목이면 마지막 배치가
    #    정확히 1종목이다(크립토 유니버스가 실제로 200~202개).
    if isinstance(cols, pd.MultiIndex):
        # columns: (metric, ticker) 형태
        # level 확인
        level_0_vals = cols.get_level_values(0).unique().tolist()
        level_1_vals = cols.get_level_values(1).unique().tolist()

        if ticker in level_1_vals:
            # (metric, ticker) → xs로 추출
            try:
                df_t = raw.xs(ticker, axis=1, level=1)
                return df_t
            except Exception:
                pass

        if ticker in level_0_vals:
            # (ticker, metric) → df[ticker]
            try:
                return raw[ticker].copy()
            except Exception:
                pass

        return None

    # 단순 컬럼 (ticker가 최상위 레벨)
    if ticker in cols:
        return raw[ticker].copy()

    return None


# ══════════════════════════════════════════════════════════════════════════════
# 백필 (초기 적재)
# ══════════════════════════════════════════════════════════════════════════════

def backfill_market(
    market: str,
    start_year: int,
    end_year: int,
    tickers: Optional[list[str]] = None,
    upload: bool = True,
):
    """
    연도별 루프로 전체 기간 OHLC 백필.

    Args:
        market:     "us" 또는 "crypto"
        start_year: 수집 시작 연도 (포함)
        end_year:   수집 종료 연도 (포함)
        tickers:    None이면 load_tickers()로 자동 로드
        upload:     True면 연도별 저장 후 Drive 업로드
    """
    from data import ohlc_db

    if upload:
        ohlc_db.download_status()
        ohlc_db.download_pending()
    ohlc_db.ensure_year_baselines(market, range(start_year, end_year + 1), download=upload)

    if tickers is None:
        tickers = load_tickers(market)

    logger.info(
        f"[OhlcCollector] {market.upper()} 백필 시작: "
        f"{start_year}~{end_year}년 / {len(tickers)}종목"
    )

    # 심볼 교체 맵은 최신 시세로만 판정할 수 있으므로 연도 루프 밖에서 1회 만들어
    # 모든 연도에 재사용한다 (과거 연도 가격은 오늘 CMC 가격과 당연히 다르다).
    symbol_overrides = build_symbol_overrides(tickers)

    all_dates: list[date] = []
    original_pending = ohlc_db.load_pending()
    intent = dict(original_pending)
    intent[market] = sorted(set(original_pending.get(market, [])) | set(tickers))
    ohlc_db.publish_pending(intent, upload=upload)
    ticker_failed: set[str] = set()

    for year in range(start_year, end_year + 1):
        start_str = f"{year}-01-01"
        end_str   = f"{year + 1}-01-01"  # yfinance end is exclusive

        # ⚠️ save_year()는 "로컬 파일이 있으면" 병합하고 없으면 새로 쓴다. GHA 러너는
        # 매번 빈 상태로 시작하므로, 기존 연도 파일을 먼저 받아두지 않으면 이번에
        # 수집한 종목만 담긴 파일이 Drive를 덮어써 버린다. 실제로 2026-08-12
        # crypto 2026 복구 백필에서 유니버스(CMC Top 200)에서 빠진 종목들의 데이터가
        # 이렇게 소실됐다(197종목 → 172종목). update_market()/backfill_new_tickers()는
        # 이미 다운로드를 선행하는데 여기만 빠져 있었다.
        # 2026-08-20 us 2024 사고(899 → 727종목) 대응. download_year() 는
        # "Drive 에 없음"과 "다운로드 실패"를 모두 False 로 돌려줘 구분할 수
        # 없었다. 전자는 새로 쓰는 것이 정상이고 후자는 덮어쓰면 안 된다.
        logger.info(f"[OhlcCollector] {market.upper()} {year}년 수집 중...")
        try:
            df, failed_tickers = fetch_ohlc_range(tickers, start_str, end_str,
                                                   symbol_overrides=symbol_overrides)
        except Exception as e:
            raise ohlc_db.DriveSyncError(f"{market} {year}년 수집 실패: {type(e).__name__}") from None
        ticker_failed.update(failed_tickers)

        # ⚠️ 빈 결과라도 save_year를 건너뛰면 안 된다. "이번에 다시 받기로 한 종목인데
        # 해당 연도엔 데이터가 없다"는 것 자체가 정보이며, 기존에 저장된 잘못된 토큰
        # 데이터를 걷어내야 한다 (ARB 2022년이 정확히 이 경우 — Arbitrum은 2023년
        # 출시라 올바른 심볼에 2022년 데이터가 없는데, 옛 오염 행이 남아 있었다).
        purge = purge_targets(symbol_overrides, failed_tickers)
        ohlc_db.validate_price_basis(df, market, replace_tickers=purge)
        if df.empty:
            logger.warning(f"[OhlcCollector] {market} {year}년 데이터 없음 — 기존 행만 정리")

        ohlc_db.save_year(df, market, year, replace_tickers=purge)

        if "Date" in df.columns and not df.empty:
            all_dates.extend(df["Date"].tolist())

        if upload and (not df.empty or ohlc_db.local_path(market, year).exists()):
            failed_files = ohlc_db.upload_years(market, [year])
            if failed_files:
                raise ohlc_db.DriveSyncError(f"업로드 실패 {failed_files} — 커서/pending 유지")

    if ticker_failed:
        raise ohlc_db.DriveSyncError("백필 수집 일부 실패 — 커서/pending 유지")

    # 상태 업데이트
    if all_dates:
        last_dt  = max(all_dates)
        oldest_dt = min(all_dates)
        ticker_count = len(tickers)
        ohlc_db.publish_status(market, last_dt, ticker_count, oldest_dt, upload=upload)

    # A bounded full backfill cannot resolve older pending work outside its range.
    ohlc_db.publish_pending(original_pending, upload=upload)

    logger.info(f"[OhlcCollector] {market.upper()} 백필 완료: {start_year}~{end_year}년")


def backfill_new_tickers(
    market: str,
    start_year: int = 2020,
    upload: bool = True,
) -> list[str]:
    """
    현재 유니버스에서 아직 완전히 백필되지 않은 종목(한 번도 수집된 적 없는
    신규 종목 + 이전 실행에서 일부 연도가 실패해 pending으로 남은 종목)을 찾아
    start_year ~ 올해까지 과거 이력을 백필한다.

    "완전히 백필됨"의 기준은 하드 실패(레이트리밋 등으로 재시도까지 소진)가
    한 번도 없었는지이다. 정상적인 빈 응답(상장 전 등, 예외 없이 빈 결과)은
    실패로 치지 않으므로 pending에 남지 않는다.

    Args:
        market:     "us" 또는 "crypto"
        start_year: 백필 시작 연도 (기본 2020, ohlc-backfill 기본값과 동일)
        upload:     True면 연도별 저장 후 Drive 업로드

    Returns:
        이번에 시도한 티커 목록 (신규 + pending 재시도, 없으면 빈 리스트)
    """
    from data import ohlc_db

    if upload:
        ohlc_db.download_status()
        ohlc_db.download_pending()
    current_year = date.today().year
    ohlc_db.ensure_year_baselines(market, range(start_year, current_year + 1), download=upload)

    known = ohlc_db.list_known_tickers(market)
    pending = set(ohlc_db.load_pending().get(market, []))
    universe = load_tickers(market)
    candidates = [
        t for t in universe if t not in known or t in pending
    ]

    if not candidates:
        logger.info(f"[NewTickerBackfill] {market.upper()} 신규/미완료 종목 없음")
        return []

    new_count = len(candidates) - len(pending & set(candidates))
    retry_count = len(pending & set(candidates))
    logger.info(
        f"[NewTickerBackfill] {market.upper()} 백필 대상 {len(candidates)}개 "
        f"(신규 {new_count}개, 미완료 재시도 {retry_count}개): {candidates}"
    )

    # 최신 시세로 1회 판정 후 모든 연도에 재사용 (backfill_market과 동일한 이유).
    symbol_overrides = build_symbol_overrides(candidates)

    intent = ohlc_db.load_pending()
    intent[market] = sorted(pending | set(candidates))
    # Persist retry intent before the first upload makes candidates "known".
    ohlc_db.publish_pending(intent, upload=upload)
    all_dates: list[date] = []
    ticker_failed: set[str] = set()

    for year in range(start_year, current_year + 1):
        start_str = f"{year}-01-01"
        if year == current_year:
            end_str = (date.today() + timedelta(days=1)).strftime("%Y-%m-%d")
        else:
            end_str = f"{year + 1}-01-01"

        logger.info(
            f"[NewTickerBackfill] {market.upper()} {year}년 수집 중... "
            f"({len(candidates)}종목)"
        )
        try:
            df, failed_tickers = fetch_ohlc_range(candidates, start_str, end_str,
                                                   symbol_overrides=symbol_overrides)
        except Exception as e:
            logger.error(f"[NewTickerBackfill] {market} {year}년 수집 실패: {e}")
            ticker_failed.update(candidates)
            continue

        ticker_failed.update(failed_tickers)

        if df.empty:
            logger.warning(f"[NewTickerBackfill] {market} {year}년 데이터 없음")
            continue
        ohlc_db.validate_price_basis(df, market)

        if year == current_year:
            if market == "crypto":
                df = _enrich_crypto_marketcap(df)
            else:
                df = _enrich_us_marketcap(df)

        # 부분집합 병합 — 신규 종목은 유니버스 파일에 없는 날짜(후행일·구멍)에도
        # 행을 가지므로, 그 날짜를 연속성 게이트에서 빼지 않으면 신규 종목이
        # 나타나는 날마다 daily 가 여기서 죽는다(2026-08-31~09-04 실패 6회).
        ohlc_db.save_year(df, market, year, subset_merge=True)

        if "Date" in df.columns:
            all_dates.extend(df["Date"].tolist())

        if upload:
            failed_files = ohlc_db.upload_years(market, [year])
            if failed_files:
                raise ohlc_db.DriveSyncError(f"업로드 실패 {failed_files} — pending 유지")
    if ticker_failed:
        raise ohlc_db.DriveSyncError("신규 종목 백필 일부 실패 — pending 유지")

    if all_dates:
        status = ohlc_db.load_status()
        market_status = status.get(market, {})

        new_last = max(all_dates)
        new_oldest = min(all_dates)

        # last_updated는 update_market()의 증분 커서이며 "기존 종목 전체가 이 날짜까지
        # 수집 완료됨"을 의미한다. backfill_new_tickers()는 신규 종목이라는 부분집합만
        # 수집하므로 이 커서를 앞당길 권한이 없다. 기존 값이 있으면 절대 건드리지 않고
        # 그대로 보존하며, status.json 자체가 없는 최초 부트스트랩(신규 마켓)의 경우에만
        # 이번에 수집한 날짜로 초기값을 채운다.
        existing_last_str = market_status.get("last_updated")
        if existing_last_str:
            try:
                last_dt = datetime.strptime(existing_last_str, "%Y-%m-%d").date()
            except ValueError:
                last_dt = new_last
        else:
            last_dt = new_last

        oldest_dt = new_oldest
        existing_oldest_str = market_status.get("oldest_date")
        if existing_oldest_str:
            try:
                existing_oldest = datetime.strptime(existing_oldest_str, "%Y-%m-%d").date()
                oldest_dt = min(existing_oldest, new_oldest)
            except ValueError:
                pass

        ohlc_db.publish_status(market, last_dt, len(universe), oldest_dt, upload=upload)

    all_pending = ohlc_db.load_pending()
    all_pending[market] = sorted(pending - set(candidates))
    ohlc_db.publish_pending(all_pending, upload=upload)

    logger.info(f"[NewTickerBackfill] {market.upper()} 백필 완료: {candidates}")
    return candidates


# ══════════════════════════════════════════════════════════════════════════════
# 증분 업데이트
# ══════════════════════════════════════════════════════════════════════════════

CRYPTO_LOOKBACK_DAYS = 7
"""크립토 증분 조회가 매번 다시 받는 일수. 두 가지를 동시에 해결한다.
① [BUG-PARTIAL-CANDLE] 크립토 일봉 마감은 UTC 00:00인데 ohlc-daily 는 UTC 22:00에
   돌아 오늘 캔들이 미완성이다 — 직전일을 다시 받아 확정값으로 덮어써야 한다.
② 야후가 일봉을 늦게 내는 날이 있다 — 2026-08-31 봉은 09-01 05:26Z 조회에도 없었고
   (199종목에 종목당 2일=394행만 수신), 커서가 하루만 물려 있던 탓에 그 뒤로 다시
   조회되지 않아 Drive 파일에 영구 구멍이 됐다. 1주를 매번 다시 받으면 200종목×7일
   =1,400행 수준의 비용으로 이런 결손이 다음 실행에서 자연 치유된다.
save_year()가 (Ticker, Date) 중복을 keep="last"로 정리하므로 최신 조회분이 이긴다.
US도 직전 저장 세션을 함께 조회해 유한한 과거 가격의 조정 기준 불일치를 확인한다."""


US_LOOKBACK_DAYS = 7
"""US 증분 조회가 매번 다시 받는 일수 (DM-05, 2026-09-26).
공급자는 매일 소수 종목(실측 0.47%)을 돌려주지 않고 그 누락은 허용된다
(collection_incomplete_tolerated). 창이 직전 저장 세션 하나뿐이면 커서가 그
종목의 날짜를 지나 다시 요청되지 않아 **종목 단위 영구 구멍**이 된다 — 크립토가
2026-08-31 에 겪어 1주 창으로 고친 것과 같은 결함이다. 1주를 매번 다시 받으면
그 사이 공급자가 돌려준 봉이 (Ticker, Date) keep="last" 병합으로 채워진다.
요청 수는 같고(배치는 종목 단위) 봉 수만 5배라 비용은 미미하다. 일주일 넘게
안 오는 종목은 사실상 상장폐지다."""


def incremental_start_date(market: str, last_date: date) -> date:
    """Crypto·US 모두 최근 1주를 다시 받는다 — 늦게 나온 봉·허용된 누락의 자가 치유."""
    if market == "crypto":
        return last_date - timedelta(days=CRYPTO_LOOKBACK_DAYS - 1)
    return last_date - timedelta(days=US_LOOKBACK_DAYS - 1)


SPARSE_SESSION_MIN_PCT = 50.0
"""그 날짜를 보고한 종목 비율의 하한. 공급자가 특정 날짜를 대부분 종목에
주지 않는 일이 있다 — 2026-09-24 실측으로 US 2026-09-22 봉이 중형주 28/28 에
없고 메가캡에만 있었다(503종목 표본 12.1%). 그런 날짜는 세션이 아니라 결손이다."""

MAX_CURSOR_HOLD_DAYS = 7

STALE_TICKER_DAYS = 3
"""같은 달력군 최신 날짜보다 이만큼(달력일) 넘게 뒤처진 종목은 공급이 멈춘 것으로 보고
커서 계산에서 뺀다. 미국 연휴(최대 4일 연속 휴장)는 군 전체가 같이 쉬므로 걸리지 않는다."""
"""결손 날짜 앞에서 커서를 잡아 두는 최대 기간. 다음 실행이 다시 받게 하되,
공급자가 끝내 복구하지 않으면 수집 창이 무한히 커지므로 탈출구를 둔다.
이 기간이 지나면 그 날짜를 포기하고 전진한다(잃지만 수집은 계속된다)."""


def sparse_session_dates(frame: pd.DataFrame,
                         min_pct: float = SPARSE_SESSION_MIN_PCT,
                         market: Optional[str] = None) -> list:
    """대부분 종목에 없는 날짜 목록. 커서 상한과 게시 제외가 같은 판정을 쓴다.

    market="us" 면 미국 상장(접미사 없는) 종목이 하나도 없는 날짜는 빼고 본다 — 미국
    휴장일에 해외 거래소(.TO 등)만 열린 날이라 결손이 아니다. 그 행은 save_year 의
    drop_foreign_calendar_rows 가 게시에서 뺀다(2026-11-26 추수감사절: TSX 개장으로
    .TO 종목만 봉이 생겨 커서가 11-25 에 7일 묶였다)."""
    if frame.empty or "Date" not in frame.columns:
        return []
    days = pd.to_datetime(frame["Date"], errors="coerce").dt.date
    universe = frame["Ticker"].nunique()
    if not universe:
        return []
    counts = frame.assign(_day=days).groupby("_day")["Ticker"].nunique()
    floor = universe * min_pct / 100.0
    sparse = sorted(day for day, seen in counts.items() if seen < floor)
    if market == "us" and sparse:
        foreign = frame["Ticker"].astype(str).str.strip().str.upper().str.contains(_EXCHANGE_SUFFIX_RE)
        domestic_days = set(days[~foreign])
        sparse = [day for day in sparse if day in domestic_days]
    return sparse


def _incremental_cursor(frame: pd.DataFrame, tickers: list[str], failed: list[str],
                        last_date: date, market: str) -> date:
    from data import ohlc_db

    if frame.empty:
        raise CollectionIncompleteError("empty_unverified", tickers)
    required = set(tickers)
    collected = set(frame["Ticker"])
    if collected - required:
        raise CollectionIncompleteError("collection_unexpected_ticker")
    # 공급자는 매일 소수 종목을 돌려주지 않는다 — US 실측이 1,058 요청 중 1,053
    # 수집(0.47%)이라 "전부 수집" 은 만족한 적 없는 조건이다. 검증까지 끝난 행을
    # 버리는 대신 커서만 검증된 집합 기준으로 잡아, 못 받은 종목의 날짜는
    # 게시하지 않으면서 받은 종목은 정상 게시한다. 다만 대량 누락은 수집 자체의
    # 고장이므로 연도 파일 축소 가드와 같은 임계로 중단한다.
    missing = (required - collected) | set(failed)
    verified = required - missing
    tolerated = len(required) * ohlc_db.TICKER_SHRINK_TOLERANCE_PCT / 100.0
    if not verified or len(missing) > tolerated:
        raise CollectionIncompleteError("collection_incomplete", missing)
    if missing:
        # 공개 로그는 메시지를 검토된 이벤트 이름으로만 남긴다(PublicFormatter).
        # 종목 수·목록은 값이라 artifact 에 싣지 않는다.
        logger.warning("collection_incomplete_tolerated")
    dates = pd.to_datetime(frame["Date"], errors="raise").dt.date
    if dates.isna().any() or frame.assign(Date=dates).duplicated(["Ticker", "Date"]).any():
        raise CollectionIncompleteError("collection_invalid_dates")
    by_ticker = {ticker: set(dates[frame["Ticker"] == ticker]) for ticker in verified}
    # 서로 다른 거래소의 휴장일을 강제로 일치시키지 않는다. 동일 달력군의
    # 첫~마지막 반환일 내부 구멍도 휴장/정지라고 추정하지 않고 보류한다.
    groups = {}
    for ticker in verified:
        suffix = _EXCHANGE_SUFFIX_RE.search(ticker) if market == "us" else None
        group = suffix.group(0) if suffix else market
        groups.setdefault(group, []).append(ticker)
    holed = set()
    for cohort in groups.values():
        observed_dates = set().union(*(by_ticker[t] for t in cohort))
        for ticker in cohort:
            present = by_ticker[ticker]
            if any(min(present) <= day <= max(present) and day not in present
                   for day in observed_dates):
                holed.add(ticker)
    if holed:
        # 구멍이 있는 종목은 커서를 확정해 주지 못하므로 기준에서 뺀다. 하지만
        # 개수로 잡을 죽이지는 않는다 — 그 날짜를 **통째로** 못 받은 종목은 이미
        # 위에서 허용하므로, 일부라도 받은 종목을 더 엄하게 다루면 계약이 서로
        # 어긋난다. 대량 고장은 위의 collection_incomplete·empty_unverified 가
        # 이미 잡고, 여기서 임계를 하나 더 두면 **공개 로그가 값을 싣지 않아
        # 맞출 수가 없다**(2026-09-24 두 번 연속 이 게이트에서 멈췄다).
        # 남는 종목이 하나도 없을 때만 수집 자체의 고장으로 본다.
        for ticker in holed:
            by_ticker.pop(ticker, None)
        if not by_ticker:
            raise CollectionIncompleteError("session_unverified", sorted(holed))
        logger.warning("session_unverified_tolerated")
    # 공급이 멈춘 종목(야후가 며칠째 새 봉을 안 주는 종목)은 커서를 정하지 못한다.
    # 그대로 두면 그 종목의 마지막 날짜에 커서가 영영 묶이고 재조회 창이 매일 넓어진다
    # (2026-10-01 실측: XCN-USD 가 09-27 에 멈춰 크립토 커서가 나흘째 09-27). 같은 달력군의
    # 최신 날짜보다 STALE_TICKER_DAYS 넘게 뒤처진 종목만 커서 계산에서 뺀다 — 그 종목 행은
    # 그대로 게시되고, 군 전체가 늦은 날은 군 최신 날짜 기준이라 영향이 없다.
    stale = set()
    for cohort in groups.values():
        present = [t for t in cohort if t in by_ticker]
        if not present:
            continue
        newest = max(max(by_ticker[t]) for t in present)
        stale |= {t for t in present if (newest - max(by_ticker[t])).days > STALE_TICKER_DAYS}
    if stale and len(stale) < len(by_ticker):
        for ticker in stale:
            by_ticker.pop(ticker, None)
        logger.warning("stale_ticker_excluded")
    # 일부 종목만 최근 날짜까지 왔다고 공통 max 커서를 앞당기지 않는다.
    cursor = max(last_date, min(max(days) for days in by_ticker.values()))
    # 공급자가 대부분 종목에 주지 않은 날짜를 커서가 지나가면 그 날짜는 다시
    # 요청되지 않아 영구 결손이 된다. 그 앞에서 멈춰 다음 실행이 다시 받게 한다.
    # 커서가 이미 지나간(게시했거나 포기한) 날짜는 여기서 다시 붙잡지 않는다 — 재조회
    # 창이 1주라 포기한 결손 날짜가 매일 창 안에 남는데, 그때마다 붙잡으면 커서가
    # 그 자리에 영영 멈춘다. 그 날짜는 공급자가 채워 주면 병합으로 들어오고,
    # 여전히 희소하면 게시에서만 빠진다(sparse_session_excluded).
    sparse = [day for day in sparse_session_dates(frame, market=market) if last_date < day <= cursor]
    if sparse:
        if (date.today() - last_date).days <= MAX_CURSOR_HOLD_DAYS:
            logger.warning("cursor_held_for_sparse_session")
            return max(last_date, min(sparse) - timedelta(days=1))
        # 탈출구 — 공급자가 끝내 복구하지 않으면 창이 무한히 커진다.
        # 그 날짜는 잃지만 수집은 계속되는 편이 낫다.
        logger.warning("sparse_session_abandoned")
    return cursor


# ══════════════════════════════════════════════════════════════════════════════
# 이벤트 종목 전체 재수집 (DM-04, 사용자 결정 2026-09-26)
# ══════════════════════════════════════════════════════════════════════════════
# 증분은 auto_adjust=True 라 배당·분할이 있으면 yfinance 가 과거 봉을 소급 재조정한다.
# 그 종목의 새 행은 새 기준, 파일에 남은 과거 행은 옛 기준이라 이력 안에서 기준이
# 갈라진다(하류 MA·ATR·수익률이 조용히 틀어진다). 저장 스키마는 그대로 두고, 그날
# 액션이 관측된 종목만 전체 이력을 다시 받아 연도 파일에서 **그 종목 행만** 교체한다.
#
# 원칙
#   · 목록은 먼저 게시한다 — action_tickers 는 수집 결과 attrs 에만 있고 parquet 에는
#     남지 않아, 재수집이 중간에 죽으면 다음 실행은 그 종목을 알 수 없다. pending 파일의
#     "{market}:rebase" 키에 둔다(SA 는 Drive 에 새 파일을 못 만든다 — 같은 파일을 쓴다).
#   · 종목 단위로 전부 받은 뒤에 교체한다 — 한 연도라도 비거나 크게 줄어든 종목은 어느
#     연도도 건드리지 않고 다음 날로 미룬다(옛 기준 이력이 "데이터 없음" 으로 바뀌면 안 된다).
#   · 교체는 기존 행을 먼저 걷어내므로 save_year 의 시총 보존이 닿지 않는다 — 여기서 잇는다.
#   · 커서(last_updated)는 건드리지 않는다. 증분 게시 뒤에 돈다.
REBASE_START_YEAR = 2020
REBASE_KEEP_RATIO = 0.9     # 새 이력 행 수가 기존의 이 비율에 못 미치면 그 종목은 미룬다


def rebase_pending_key(market: str) -> str:
    return f"{market}:rebase"


def rebase_safe_targets(targets, frames_by_year: dict, existing_by_year: dict,
                        failed) -> tuple[list[str], list[str]]:
    """모든 연도를 받은 뒤 종목별로 교체해도 되는지 판정한다 — (교체, 보류)."""
    failed_set = {str(t).strip().upper() for t in failed}

    def count(df, ticker):
        if df is None or df.empty or "Ticker" not in df:
            return 0
        return int((df["Ticker"].astype(str).str.strip().str.upper() == ticker).sum())

    safe, deferred = [], []
    for ticker in targets:
        if ticker in failed_set:
            deferred.append(ticker)
            continue
        ok = True
        for year in existing_by_year:
            before = count(existing_by_year.get(year), ticker)
            after = count(frames_by_year.get(year), ticker)
            if before and (after == 0 or after < before * REBASE_KEEP_RATIO):
                ok = False
                break
        (safe if ok else deferred).append(ticker)
    return safe, deferred


def rebase_action_tickers(market: str, action_tickers, *, start_year: Optional[int] = None,
                          upload: bool = True) -> dict:
    """배당·분할이 관측된 종목의 전체 이력을 다시 받아 연도 파일에서 그 종목 행만 교체한다.

    Returns {"targets", "replaced", "deferred"}. 하드 실패(레이트리밋 등)가 있으면
    목록을 남긴 채 CollectionIncompleteError("rebase_incomplete") 로 끝나 알림이 울린다.
    빈 응답·축소로 미룬 종목은 rebase_deferred 로만 남기고 다음 실행이 다시 시도한다.
    """
    from data import ohlc_db

    key = rebase_pending_key(market)
    if upload:
        ohlc_db.download_pending()
    pending = ohlc_db.load_pending()
    targets = sorted({str(t).strip().upper() for t in list(pending.get(key, [])) + list(action_tickers or [])
                      if str(t).strip()})
    if not targets:
        return {"targets": [], "replaced": [], "deferred": []}

    pending[key] = targets
    ohlc_db.publish_pending(pending, upload=upload)
    logger.info("rebase_started")
    logger.info(f"[Rebase] {market.upper()} 재수집 대상 {len(targets)}종목")

    current_year = date.today().year
    start_year = REBASE_START_YEAR if start_year is None else start_year
    states = ohlc_db.ensure_year_baselines(market, range(start_year, current_year + 1), download=upload)
    # 연도 파일이 없는 해(absent)에는 옛 기준 행도 없다 — 받지도, 새 파일을 만들지도 않는다
    # (SA 는 Drive 에 새 파일을 못 만들어 업로드가 매일 실패하게 된다).
    years = [year for year, state in sorted(states.items()) if state == "ok"]
    symbol_overrides = build_symbol_overrides(targets)

    frames_by_year, existing_by_year, hard_failed = {}, {}, set()
    for year in years:
        start_str = f"{year}-01-01"
        end_str = (f"{year + 1}-01-01" if year < current_year
                   else (date.today() + timedelta(days=1)).strftime("%Y-%m-%d"))
        try:
            df, failed = fetch_ohlc_range(targets, start_str, end_str, symbol_overrides=symbol_overrides)
        except Exception as e:
            raise ohlc_db.DriveSyncError(f"{market} {year}년 재수집 실패: {type(e).__name__}") from None
        hard_failed.update(str(t).strip().upper() for t in failed)
        frames_by_year[year] = df
        existing_by_year[year] = ohlc_db.load_year(market, year, strict=True)

    safe, deferred = rebase_safe_targets(targets, frames_by_year, existing_by_year, hard_failed)
    for year in years:
        df = frames_by_year[year]
        existing = existing_by_year[year]
        if df.empty or not safe:
            continue
        mask = df["Ticker"].astype(str).str.strip().str.upper().isin(safe)
        subset = df[mask].reset_index(drop=True)
        if subset.empty:
            continue
        attrs = dict(df.attrs)
        subset["Date"] = pd.to_datetime(subset["Date"]).dt.date     # save_year 와 같은 키 표현
        if not existing.empty:
            kept = existing[existing["Ticker"].astype(str).str.strip().str.upper().isin(safe)].copy()
            kept["Date"] = pd.to_datetime(kept["Date"]).dt.date
            subset = ohlc_db._preserve_missing_marketcap(kept, subset)
        subset.attrs = attrs
        ohlc_db.validate_price_basis(subset, market, replace_tickers=safe)
        ohlc_db.save_year(subset, market, year, replace_tickers=safe)
        if upload:
            failed_files = ohlc_db.upload_years(market, [year])
            if failed_files:
                raise ohlc_db.DriveSyncError(f"업로드 실패 {failed_files} — 재수집 목록 유지")

    pending = ohlc_db.load_pending()
    if deferred:
        pending[key] = sorted(deferred)
    else:
        pending.pop(key, None)
    ohlc_db.publish_pending(pending, upload=upload)
    if deferred:
        logger.warning("rebase_deferred")
        logger.warning(f"[Rebase] {market.upper()} 보류 {len(deferred)}종목 (빈 응답·축소·실패) — 다음 실행에 재시도")
    if hard_failed:
        raise CollectionIncompleteError("rebase_incomplete", hard_failed)
    logger.info("rebase_completed")
    logger.info(f"[Rebase] {market.upper()} 교체 {len(safe)}종목 / 보류 {len(deferred)}종목")
    return {"targets": targets, "replaced": safe, "deferred": sorted(deferred)}


def update_market(
    market: str,
    tickers: Optional[list[str]] = None,
    upload: bool = True,
):
    """
    마지막 업데이트 이후 데이터를 증분 수집.

    1. Drive에서 db_status.json 다운로드
    2. last_date 파싱 (없으면 오늘 - 1년)
    3. US는 마지막 저장일, Crypto는 그로부터 6일 전부터 오늘까지 조회
    4. start >= end 이면 "이미 최신" 로그 후 반환
    5. 현재 연도 parquet을 Drive에서 다운로드 (로컬에 없으면)
    6. fetch_ohlc_range 수집
    7. append_rows + Drive 업로드
    8. update_status 갱신
    """
    from data import ohlc_db

    if tickers is None:
        tickers = load_tickers(market)
    if not tickers:
        raise CollectionIncompleteError("empty_universe")

    # 1. Drive에서 status 다운로드
    if upload:
        ohlc_db.download_status()

    # 2. last_date 파싱
    status = ohlc_db.load_status()
    market_status = status.get(market, {})
    last_date_str = market_status.get("last_updated")

    if last_date_str:
        try:
            last_date = datetime.strptime(last_date_str, "%Y-%m-%d").date()
        except ValueError:
            logger.warning(f"[OhlcCollector] last_updated 파싱 실패: {last_date_str} → 1년 전 사용")
            last_date = date.today() - timedelta(days=365)
    else:
        last_date = date.today() - timedelta(days=365)
        logger.info(f"[OhlcCollector] {market} status 없음 → 기준일: {last_date}")

    # 3. 수집 범위
    start_date = incremental_start_date(market, last_date)
    end_date   = date.today() + timedelta(days=1)  # yfinance end는 exclusive이므로 +1

    # 4. 이미 최신이면 종료
    if start_date >= end_date:
        logger.info(
            f"[OhlcCollector] {market.upper()} 이미 최신 상태 "
            f"(last={last_date}, today={end_date})"
        )
        return

    start_str = start_date.strftime("%Y-%m-%d")
    end_str   = end_date.strftime("%Y-%m-%d")

    logger.info(
        f"[OhlcCollector] {market.upper()} 증분 업데이트: "
        f"{start_str} ~ {end_str} / {len(tickers)}종목"
    )

    # yfinance's end is exclusive; crypto lookback may cross the year boundary.
    expected_years = set(range(start_date.year, (end_date - timedelta(days=1)).year + 1))
    ohlc_db.ensure_year_baselines(market, expected_years, download=upload)

    # 6. 수집
    try:
        new_df, failed = fetch_ohlc_range(tickers, start_str, end_str,
                                      symbol_overrides=build_symbol_overrides(tickers))
    except Exception:
        raise CollectionIncompleteError("collection_failed") from None
    actual_last = _incremental_cursor(new_df, tickers, failed, last_date, market)
    # 커서가 멈춰 선 그 날짜를 게시하면 일자별 커버리지 연속성 게이트가 막는다
    # (그 게이트는 제대로 동작하는 것이다 — 12% 짜리 날짜를 파일에 넣지 않는다).
    # 커서 판정과 같은 기준으로 그 날짜 행만 빼고 나머지는 정상 게시한다.
    sparse = set(sparse_session_dates(new_df, market=market))
    if sparse:
        keep = ~pd.to_datetime(new_df["Date"], errors="coerce").dt.date.isin(sparse)
        attrs = dict(new_df.attrs)          # 불리언 색인은 attrs 를 잃는다 —
        new_df = new_df[keep].reset_index(drop=True)
        new_df.attrs.update(attrs)          # 잃으면 가격 기준 검증이 통째로 꺼진다.
        logger.warning("sparse_session_excluded")
        if new_df.empty:
            raise CollectionIncompleteError("empty_unverified", tickers)
    if market == "us":
        # 미국 휴장일에 해외 상장 종목만 있는 행 — 커서 판정은 휴장일로 넘겼으니 게시 전에 뺀다.
        # (save_year 도 빼지만, 그 전에 시총 보강이 헛돌고 새해 첫 행이면 빈 연도 업로드가 실패한다.)
        kept, dropped = ohlc_db.drop_foreign_calendar_rows(new_df)
        if not dropped.empty:
            attrs = dict(new_df.attrs)
            new_df = kept.reset_index(drop=True)
            new_df.attrs.update(attrs)
            logger.warning("foreign_calendar_rows_excluded")
            if new_df.empty:
                raise CollectionIncompleteError("empty_unverified", tickers)
    ohlc_db.validate_price_basis(new_df, market)
    # 배당·분할이 관측된 종목 — 게시가 끝난 뒤 rebase_action_tickers 가 전체 이력을
    # 다시 받아 교체한다(DM-04). attrs 는 아래 보강·저장에서 사라지므로 여기서 잡는다.
    action_tickers = sorted(str(t).strip().upper() for t in
                            (new_df.attrs.get("ohlc_request") or {}).get("action_tickers") or ())

    # 6-b. MarketCap 보강
    if market == "crypto":
        new_df = _enrich_crypto_marketcap(new_df)
    else:
        new_df = _enrich_us_marketcap(new_df)

    # 7. append + 업로드
    actual_years = set(pd.to_datetime(new_df["Date"]).dt.year)
    ohlc_db.ensure_year_baselines(market, actual_years - expected_years, download=upload)
    updated_years = ohlc_db.append_rows(new_df, market)
    if upload and updated_years:
        failed_files = ohlc_db.upload_years(market, updated_years)
        if failed_files:
            # 커서를 전진시키지 않는다 — 다음 실행이 같은 날짜를 다시 수집한다(D-02).
            raise ohlc_db.DriveSyncError(f"업로드 실패 {failed_files} — 상태를 갱신하지 않고 중단한다")

    # 8. 상태 갱신
    if "Date" in new_df.columns:
        actual_oldest_str = market_status.get("oldest_date")
        actual_oldest: Optional[date] = None
        if actual_oldest_str:
            try:
                actual_oldest = datetime.strptime(actual_oldest_str, "%Y-%m-%d").date()
            except ValueError:
                pass
        ohlc_db.publish_status(market, actual_last, len(tickers), actual_oldest, upload=upload)

    logger.info(f"[OhlcCollector] {market.upper()} 수신 후보 게시 완료 (공통 관측 커서: {actual_last})")
    return action_tickers


# ══════════════════════════════════════════════════════════════════════════════
# MarketCap 보강 헬퍼
# ══════════════════════════════════════════════════════════════════════════════

def _enrich_us_marketcap(df: pd.DataFrame) -> pd.DataFrame:
    """
    US 주식: 수집된 new_df의 각 Ticker에 대해
    yf.Ticker(t).fast_info.market_cap으로 오늘 MarketCap 채우기.
    실패 시 NaN, 에러 로깅 후 계속. 종목당 0.1초 sleep.
    """
    mask = pd.to_datetime(df["Date"]).dt.date == datetime.now(timezone.utc).date()
    if not mask.any():
        return df  # 현재 시총을 지난 세션의 값으로 소급하지 않는다.
    try:
        import yfinance as yf
    except ImportError:
        return df

    try:
        from tqdm import tqdm
    except ImportError:
        tqdm = None

    df = df.copy()
    if "MarketCap" not in df.columns:
        df["MarketCap"] = float("nan")

    tickers = df["Ticker"].unique().tolist()
    logger.info(f"[OhlcCollector] US MarketCap 보강 시작: {len(tickers)}종목")

    ticker_iter = tqdm(tickers, desc="MarketCap(US)", unit="ticker") if tqdm else tickers
    cap_map: dict[str, float] = {}

    for t in ticker_iter:
        try:
            mc = yf.Ticker(t).fast_info.market_cap
            cap_map[t] = float(mc) if mc is not None else float("nan")
        except Exception as e:
            logger.debug(f"[OhlcCollector] {t} MarketCap 조회 실패: {e}")
            cap_map[t] = float("nan")
        time.sleep(0.1)

    df.loc[mask, "MarketCap"] = df.loc[mask, "Ticker"].map(cap_map)

    filled = mask.sum()
    logger.info(f"[OhlcCollector] US MarketCap 보강 완료: {filled}행 채움")
    return df


def _enrich_crypto_marketcap(df: pd.DataFrame) -> pd.DataFrame:
    """
    Crypto: CoinMarketCap에서 현재 시가총액 수집하여 채우기.
    실패 시 NaN, 에러 로깅 후 계속.
    """
    df = df.copy()
    if "MarketCap" not in df.columns:
        df["MarketCap"] = float("nan")
    mask = pd.to_datetime(df["Date"]).dt.date == datetime.now(timezone.utc).date()
    if not mask.any():
        return df

    try:
        sess = requests.Session()
        sess.headers.update({
            "User-Agent": _SESSION.headers["User-Agent"],
            "Accept": "application/json",
        })
        resp = sess.get(_CMC_URL, params=_CMC_PARAMS, timeout=30)
        resp.raise_for_status()
        data = resp.json()

        crypto_list = data.get("data", {}).get("cryptoCurrencyList", [])
        if not crypto_list:
            crypto_list = data.get("data", [])

        cap_map: dict[str, float] = {}
        for item in crypto_list:
            symbol = item.get("symbol", "").upper().strip()
            if not symbol:
                continue
            ticker_key = f"{symbol}-USD"
            # CMC quotes 구조: {"USD": {"price": ..., "marketCap": ...}}
            quotes = item.get("quotes", [])
            mc = None
            if isinstance(quotes, list) and quotes:
                mc = quotes[0].get("marketCap")
            elif isinstance(quotes, dict):
                mc = quotes.get("USD", {}).get("marketCap")
            if mc is None:
                mc = item.get("market_cap")
            cap_map[ticker_key] = float(mc) if mc is not None else float("nan")

        logger.info(f"[OhlcCollector] CMC MarketCap 수집: {len(cap_map)}종목")

        df.loc[mask, "MarketCap"] = df.loc[mask, "Ticker"].map(cap_map)
        filled = mask.sum()
        logger.info(f"[OhlcCollector] Crypto MarketCap 보강 완료: {filled}행 채움")

    except Exception as e:
        logger.error(f"[OhlcCollector] CMC MarketCap 수집 실패: {e}")

    return df


# ══════════════════════════════════════════════════════════════════════════════
# 종목 메타데이터 수집 (주 1회 — Sector / Industry / Market 태그)
# ══════════════════════════════════════════════════════════════════════════════

# 섹터가 없는 것이 정상인 종류 — 야후 quoteType 기준. 이 밖(주식이거나 종류를 모름)에서
# Sector/Industry 가 비면 "관측 못 함" 이다: .info 가 일부 필드만 주는 응답이 있어(DM-10)
# 그대로 저장하면 기존 값을 "" 로 덮고 updated_at 까지 새로 찍힌다.
_SECTORLESS_QUOTE_TYPES = {"ETF", "MUTUALFUND", "INDEX", "CRYPTOCURRENCY", "CURRENCY",
                           "FUTURE", "OPTION"}


def collect_sector_meta(market: str) -> pd.DataFrame:
    """
    US/Crypto 종목 메타데이터 수집 (주 1회 실행 권장).

    US:
      - 유니버스 전체 조회 → Market 태그 부여 (ETF / DOW30 / S&P500 / NASDAQ100 / US)
      - yf.Ticker(t).info 로 Sector / Industry 수집 (종목당 0.15초 sleep)

    Crypto:
      - 유니버스 전체 → Market="Crypto", Sector/Industry 빈 값

    Returns:
      DataFrame: Ticker | Market | Sector | Industry | updated_at | QuoteType
    """
    try:
        import yfinance as yf
    except ImportError:
        raise ImportError("yfinance를 설치하세요: pip install yfinance")

    from datetime import datetime as _dt
    updated_at = _dt.utcnow().strftime("%Y-%m-%dT%H:%M:%S")

    # ── Crypto ────────────────────────────────────────────────────────────────
    if market == "crypto":
        tickers = load_tickers("crypto")
        rows = [
            {"Ticker": t, "Market": "Crypto", "Sector": "", "Industry": "", "updated_at": updated_at,
             "QuoteType": ""}
            for t in tickers
        ]
        df = pd.DataFrame(rows)
        logger.info(f"[SectorMeta] Crypto 메타 완료: {len(df)}종목")
        return df

    # ── US ────────────────────────────────────────────────────────────────────
    # 유니버스별 세트 구성 (Market 태그 우선순위: ETF > DOW30 > S&P500 > NASDAQ100 > US)
    sp500  = set(_fetch_sp500())
    nasdaq = set(_fetch_nasdaq100())
    dow30  = set(_fetch_dow30())
    all_tickers = load_tickers("us")

    def _tag_market(t: str) -> str:
        if t in _ETF_SET:  return "ETF"
        if t in dow30:     return "DOW30"
        if t in sp500:     return "S&P500"
        if t in nasdaq:    return "NASDAQ100"
        return "US"

    try:
        from tqdm import tqdm
        ticker_iter = tqdm(all_tickers, desc="SectorMeta(US)", unit="ticker")
    except ImportError:
        ticker_iter = all_tickers

    rows = []
    failed_fields = {}
    logger.info(f"[SectorMeta] US Sector/Industry 수집 시작: {len(all_tickers)}종목")

    for i, t in enumerate(ticker_iter, 1):
        sector, industry, quote_type_out = "", "", ""
        try:
            info = yf.Ticker(t).info
            # 폐기·오류 종목(HTTP 404)에 yfinance 는 예외도 빈 dict 도 아닌
            # {'trailingPegRatio': None} 을 돌려준다 — `not info` 로는 못 잡는다.
            # 종목 신원 증거가 있어야 관측으로 인정한다(정상 응답엔 둘 중 하나가 있다).
            if not isinstance(info, dict) or not ({"symbol", "quoteType"} & set(info)):
                raise ValueError("sector_info_unverified")
            failed = []
            fields = {}
            quote_type = info.get("quoteType")
            sectorless_ok = isinstance(quote_type, str) and quote_type.upper() in _SECTORLESS_QUOTE_TYPES
            quote_type_out = quote_type.strip().upper() if isinstance(quote_type, str) else ""
            for source, target in [("sector", "Sector"), ("industry", "Industry")]:
                value = info.get(source, "")
                if value is None:
                    value = ""
                if not isinstance(value, str):
                    failed.append(target)
                    value = ""
                elif not value.strip() and not sectorless_ok:
                    # 주식(또는 종류 미상)의 빈 섹터는 관측이 아니다 — 기존 값을 지킨다.
                    failed.append(target)
                    value = ""
                fields[source] = value
            sector, industry = fields["sector"], fields["industry"]
            if failed:
                failed_fields[t] = failed
        except Exception:
            failed_fields[t] = ["Sector", "Industry", "QuoteType"]
            logger.debug("[SectorMeta] info_unverified")

        rows.append({
            "Ticker":     t,
            "Market":     _tag_market(t),
            "Sector":     sector,
            "Industry":   industry,
            "updated_at": updated_at,
            "QuoteType":  quote_type_out,
        })

        if i % 100 == 0:
            logger.info(f"[SectorMeta] 진행: {i}/{len(all_tickers)}")
        time.sleep(0.15)

    df = pd.DataFrame(rows)
    df.attrs["sector_failed_fields"] = failed_fields
    logger.info(f"[SectorMeta] US 메타 완료: {len(df)}종목")
    return df
