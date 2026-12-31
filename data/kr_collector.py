"""
data/kr_collector.py — KR 시장 OHLC+시총 수집

수집 전략:
  [daily]   고정 FDR 캐시의 같은 날짜 CSV 한 번 (KOSPI + KOSDAQ + KONEX)
              → 원천 세션 날짜 스냅샷: OHLCV + Marcap + Rank + Market 포함
              → marcap 스키마 그대로 사용

  [backfill] yfinance .KS/.KQ 배치 수집
              → 과거 OHLCV 후보 (Marcap/Stocks/Rank 결측, 원천 기준 미확인 시 게시 보류)
              → pykrx 전종목 엔드포인트는 GHA 환경에서 차단됨 → yfinance 우회

출력 스키마 (marcap 표준):
  Code | Name | Close | Dept | ChangeCode | Changes | ChangesRatio |
  Volume | Amount | Open | High | Low | Marcap | Stocks |
  Market | MarketId | Rank | Date
"""

import logging
import io
import json
import re
import time
from datetime import date, datetime, timedelta
from importlib.metadata import version
from typing import Optional

import pandas as pd
import requests

import config
from data import krx_calendar

logger = logging.getLogger(__name__)

_SUFFIX_MAP = {"KOSPI": ".KS", "KOSDAQ": ".KQ", "KOSDAQ GLOBAL": ".KQ", "KONEX": ".KQ"}
_MARKETID_MAP = {"KOSPI": "STK", "KOSDAQ": "KSQ", "KOSDAQ GLOBAL": "KSQ", "KONEX": "KNX"}
_BATCH_SIZE = 100


# ══════════════════════════════════════════════════════════════════════════════
# [1] Daily — FDR StockListing (당일 스냅샷)
# ══════════════════════════════════════════════════════════════════════════════

class KrCollectionError(RuntimeError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _response_bytes(get, url: str, headers: dict, limit: int) -> bytes:
    with get(url, headers=headers, timeout=(5, 20), stream=True, allow_redirects=False) as response:
        if 300 <= response.status_code < 400:
            raise KrCollectionError("kr_source_redirected")  # 주소가 옮겨졌다 — 재시도로 풀리지 않는다
        if response.status_code != 200:
            raise KrCollectionError("kr_source_failed")
        body = bytearray()
        for chunk in response.iter_content(65536):
            body.extend(chunk)
            if len(body) > limit:
                raise KrCollectionError("kr_source_too_large")
        if not body:
            raise KrCollectionError("empty_unverified")
        return bytes(body)


def snapshot_source_date(frame: pd.DataFrame) -> date:
    """같은 응답으로 선택한 원천 일자와 실제 행 일자가 일치하는지 검증한다."""
    proof = frame.attrs.get("krx_snapshot")
    if (not isinstance(proof, dict) or set(proof) != {"version", "provider", "source_date"}
            or type(proof["version"]) is not int or proof["version"] != 1
            or proof["provider"] != "fdr_krx_cache" or frame.empty):
        raise KrCollectionError("source_date_unverified")
    try:
        text = proof["source_date"]
        if not isinstance(text, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
            raise ValueError()
        day = date.fromisoformat(text)
        dates = pd.to_datetime(frame["Date"], errors="raise").dt.date
        if dates.isna().any() or not dates.eq(day).all():
            raise ValueError()
        return day
    except (ValueError, KeyError, TypeError, AttributeError):
        raise KrCollectionError("source_date_unverified") from None


def read_krx_snapshot(*, request_get=None) -> pd.DataFrame:
    """FDR 0.9.202의 날짜 선택→그 날짜 CSV 경로를 사용하고 날짜를 보존한다.

    StockListing이 날짜 응답을 두 번 받고 attrs에서 날짜를 버리는 부분만
    작은 adapter로 바꾼다. 별도의 '현재 날짜' 재조회나 상류 함수 패치는 없다.
    """
    try:
        if version("finance-datareader") != "0.9.202":
            raise KrCollectionError("fdr_version_unverified")
        get = request_get or requests.get
        headers = {"User-Agent": "Mozilla/5.0", "Referer":
            "https://data.krx.co.kr/contents/MDC/MDI/outerLoader/index.cmd"}
        # KRX 가 http 를 https 로 301 하고 아래 호출은 리다이렉트를 따르지 않는다(2026-10-29~).
        url = ("https://data.krx.co.kr/comm/bldAttendant/executeForResourceBundle.cmd"
               "?baseName=krx.mdc.i18n.component&key=B128.bld")
        raw = _response_bytes(get, url, headers, 1024 * 1024)
        payload = json.loads(raw)
        selected = payload["result"]["output"][0]["max_work_dt"]
        if not isinstance(selected, str) or not re.fullmatch(r"[0-9]{8}", selected):
            raise KrCollectionError("source_date_unverified")
        source_day = datetime.strptime(selected, "%Y%m%d").date()
        return _read_cached_session(get, source_day, headers)
    except KrCollectionError:
        raise
    except Exception:
        raise KrCollectionError("kr_source_failed") from None


def _read_cached_session(get, source_day: date, headers: dict) -> pd.DataFrame:
    csv_url = ("https://raw.githubusercontent.com/FinanceData/fdr_krx_data_cache/"
               f"refs/heads/master/data/listing/krx/{source_day.isoformat()}.csv")
    body = _response_bytes(get, csv_url, headers, 16 * 1024 * 1024)
    frame = pd.read_csv(io.BytesIO(body), index_col=0,
        dtype={"Code": str, "Dept": str, "ChangeCode": str, "MarketId": str}).reset_index(drop=True)
    required = {"Code", "MarketId", "Open", "High", "Low", "Close", "Volume", "Marcap", "Stocks"}
    if frame.empty or not required.issubset(frame) or frame.columns.has_duplicates:
        raise KrCollectionError("kr_snapshot_invalid")
    if (frame["Code"].isna().any() or frame["Code"].duplicated().any()
            or not frame["Code"].str.fullmatch(r"[0-9A-Z]{6}").all()
            or not frame["MarketId"].isin(["STK", "KSQ", "KNX"]).all()):
        raise KrCollectionError("kr_snapshot_invalid")
    if "Date" in frame and not pd.to_datetime(frame["Date"]).dt.date.eq(source_day).all():
        raise KrCollectionError("source_date_unverified")
    frame["Date"] = pd.Timestamp(source_day)
    frame.attrs["krx_snapshot"] = {"version": 1, "provider": "fdr_krx_cache",
                                     "source_date": source_day.isoformat()}
    snapshot_source_date(frame)
    return frame


_SESSION_VALUE_COLS = ("Open", "High", "Low", "Close", "Volume", "Marcap")


def _require_session_values(frame: pd.DataFrame) -> None:
    """장 전·휴장 파일(값이 빈 스냅숏)이 아닌지 본다 — 장중본은 걸러내지 못한다(공식 정정이 다음 날 고침).

    시총이 0보다 큰 행이 90% 이상이고 가격·거래량·시총 칸의 값이 전부 숫자여야 한다.

    원천 캐시는 장 전에 그날 파일을 먼저 올린다(종목·상장주식수만, 가격 칸 '-'·시총 빈칸).
    2026-12-03 은 장 마감 뒤 갱신이 없어 23:00 kr-daily 가 이 장 전 파일을 받았고, 종목 수
    게이트(2,880/2,879)는 통과한 뒤 parquet 변환에서 '-' 로 ArrowInvalid → 원인 코드 없는
    operation_failed 로 끝났다. 여기서 typed 오류로 바꿔 검증 폴백 경로로 보낸다.
    """
    if (pd.to_numeric(frame["Marcap"], errors="coerce") > 0).mean() < 0.9:
        raise KrCollectionError("kr_snapshot_invalid")
    for column in _SESSION_VALUE_COLS:
        values = frame[column]
        if (pd.to_numeric(values, errors="coerce").isna() & values.notna()).any():
            raise KrCollectionError("kr_snapshot_invalid")


def read_krx_session(day: date, *, request_get=None) -> pd.DataFrame:
    """이미 지난 거래일의 최종 캐시. KRX 날짜 조회 없이 그날 파일을 바로 읽는다.

    주말·휴장일 파일은 종목만 있고 시총이 전부 비어 있어 세션으로 받지 않는다. CSV 에 날짜 열이
    없어 source_date 는 파일명의 자기 선언이다 — 실제 검증은 호출자의 달력과 이 시총 검사다.
    """
    try:
        if version("finance-datareader") != "0.9.202":
            raise KrCollectionError("fdr_version_unverified")
        frame = _read_cached_session(request_get or requests.get, day, {"User-Agent": "Mozilla/5.0"})
        _require_session_values(frame)
        return frame
    except KrCollectionError:
        raise
    except Exception:
        raise KrCollectionError("kr_source_failed") from None


def validate_price_basis(frame: pd.DataFrame):
    """KR Yahoo 후보는 FDR 저장본과 종목별로 대조된 것만 저장한다.

    2026-09-22 계약은 provider=yfinance 를 무조건 보류했다 — 그러자 09-08 에 만든
    자가 치유(FDR 장애일의 전량 폴백·다음날 갭 백필)가 거래일에도 항상 exit 1 이 됐다.
    이제 컬렉터가 원시가(auto_adjust=False)로 받아 직전 공통 세션 종가를 FDR 저장본과
    종목별로 대조하고(verify_against_reference), 일치한 종목만 verified=True 로 표시한다.
    대조 안 된 프레임은 예전처럼 보류한다.
    """
    basis = frame.attrs.get("kr_price_basis", {})
    if basis.get("provider") == "yfinance":
        if basis.get("verified") is not True or frame.empty:
            raise KrCollectionError("price_basis_unverified")
        # 검증된 Yahoo 후보는 FDR 원천 일자 증명(krx_snapshot)이 없다 — 여러 날짜(갭 백필)일 수
        # 있으므로 날짜가 모두 유효한지만 본다. 종목별 가격 대조는 verify_against_reference 가 했다.
        dates = pd.to_datetime(frame["Date"], errors="coerce")
        if dates.isna().any():
            raise KrCollectionError("price_basis_unverified")
        return
    snapshot_source_date(frame)


# ── yfinance 후보의 가격 기준 검증 ─────────────────────────────────
_VERIFY_LOOKBACK_DAYS = 10   # 조회 창을 앞으로 넓혀 직전 공통 세션(대조용)을 함께 받는다


def krx_tick_size(price: float) -> float:
    """KRX 호가 단위(2023-01 개편). 원시가 대조의 허용 오차로 쓴다."""
    if price < 2_000:
        return 1.0
    if price < 5_000:
        return 5.0
    if price < 20_000:
        return 10.0
    if price < 50_000:
        return 50.0
    if price < 200_000:
        return 100.0
    if price < 500_000:
        return 500.0
    return 1_000.0


def verify_against_reference(frame: pd.DataFrame, reference: Optional[pd.DataFrame],
                             keep_from: Optional[date] = None) -> pd.DataFrame:
    """yfinance 원시가 프레임을 FDR 저장본(reference: Code·Date·Close)과 종목별로 대조한다.

    - 종목의 겹치는 (Code, Date) 종가가 **전부** 1호가 안이면 그 종목을 채택한다.
    - 하나라도 어긋나면(rejected) 또는 겹치는 세션이 없으면(unmatched) 그 종목은 보류한다.
    - keep_from 이 있으면 그 날짜 이상의 행만 남긴다(대조용으로 받은 과거 세션 제거).
    reference 가 없으면 대조하지 못한 것이므로 verified=False 로 돌려준다(저장 보류).
    """
    basis = dict(frame.attrs.get("kr_price_basis", {}))
    if frame.empty:
        return frame
    work = frame.copy()
    work["Date"] = pd.to_datetime(work["Date"])
    work["Code"] = work["Code"].astype(str).str.zfill(6)
    if reference is None or reference.empty or not {"Code", "Date", "Close"}.issubset(reference.columns):
        logger.warning("[KrCollector] 가격 기준 대조 불가 — 저장본 없음 (후보 보류)")
        out = work if keep_from is None else work[work["Date"].dt.date >= keep_from]
        out = out.reset_index(drop=True)
        out.attrs["kr_price_basis"] = {**basis, "verified": False, "reason": "reference_unavailable"}
        return out
    ref = reference[["Code", "Date", "Close"]].copy()
    ref["Date"] = pd.to_datetime(ref["Date"])
    ref["Code"] = ref["Code"].astype(str).str.zfill(6)
    ref = ref.dropna(subset=["Close"]).drop_duplicates(subset=["Code", "Date"], keep="last")
    joined = work.merge(ref.rename(columns={"Close": "_ref_close"}), on=["Code", "Date"], how="inner")
    verified, rejected = set(), set()
    for code, group in joined.groupby("Code"):
        diff = (group["Close"].astype(float) - group["_ref_close"].astype(float)).abs()
        tol = group["_ref_close"].astype(float).map(krx_tick_size) + 1e-6
        (verified if bool((diff <= tol).all()) else rejected).add(code)
    all_codes = set(work["Code"])
    unmatched = all_codes - verified - rejected
    out = work[work["Code"].isin(verified)]
    if keep_from is not None:
        out = out[out["Date"].dt.date >= keep_from]
    out = out.reset_index(drop=True)
    out.attrs["kr_price_basis"] = {**basis, "verified": True, "reference_provider": "fdr_krx_cache",
                                   "codes_verified": len(verified), "codes_rejected": len(rejected),
                                   "codes_unmatched": len(unmatched)}
    logger.info(f"[KrCollector] 가격 기준 대조: 일치 {len(verified)} / 불일치 {len(rejected)} / "
                f"대조 불가 {len(unmatched)} 종목 → {len(out)}행 채택")
    if rejected:
        logger.warning("price_basis_mismatch_tolerated")
    return out


def collect_daily() -> pd.DataFrame:
    """한 원천 응답의 세 시장을 합친다. 지난 세션을 today로 바꾸지 않는다.

    장 전·마감 전 파일(가격 '-'·시총 빈칸)은 kr_snapshot_invalid — 호출자가 검증 폴백으로 간다.
    read_krx_snapshot 자체는 재무 경로가 휴장일 빈 스냅숏을 직접 다루므로 건드리지 않는다.
    """
    frame = read_krx_snapshot()
    _require_session_values(frame)
    return _normalized_snapshot(frame)


def collect_session(day: date) -> pd.DataFrame:
    """지난 거래일 하나를 당일 수집과 같은 형태·같은 원천 증명으로 돌려준다."""
    return _normalized_snapshot(read_krx_session(day))


def _normalized_snapshot(frame: pd.DataFrame) -> pd.DataFrame:
    proof = dict(frame.attrs["krx_snapshot"])
    if "ChagesRatio" in frame:
        if "ChangesRatio" in frame:
            frame = frame.drop(columns=["ChagesRatio"])
        else:
            frame = frame.rename(columns={"ChagesRatio": "ChangesRatio"})
    frame["Market"] = frame["MarketId"].map({"STK": "KOSPI", "KSQ": "KOSDAQ", "KNX": "KONEX"})
    frame["Marcap"] = pd.to_numeric(frame["Marcap"], errors="raise")
    frame["Rank"] = frame.groupby("Market")["Marcap"].rank(ascending=False, method="min").astype("Int64")
    result = _normalize_schema(frame)
    result.attrs["krx_snapshot"] = proof
    snapshot_source_date(result)
    logger.info("[KrCollector] 원천 세션 스냅샷 수신: %s / %s종목", proof["source_date"], len(result))
    return result


# ══════════════════════════════════════════════════════════════════════════════
# [1b] Daily 보완 — FDR StockListing 누락 종목 yfinance fallback
# ══════════════════════════════════════════════════════════════════════════════

def collect_missing_today(
    missing_codes: list[str],
    code_meta: dict[str, dict],
    target_date: Optional[date] = None,
    reference: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """
    FDR StockListing 누락 종목을 yfinance로 보완 수집 (당일 단일 거래일).

    매매정지·관리종목·일시 누락 등으로 FDR 스냅샷에서 빠진 종목 중
    yfinance에 당일 거래 데이터가 있는 종목을 marcap 스키마로 반환.

    Args:
        missing_codes: 6자리 종목코드 리스트
        code_meta: {code: {"Name": ..., "Market": ...}} (직전 parquet에서 추출)
        target_date: 수집 대상 거래일 (기본 today)

    Returns:
        marcap 스키마 DataFrame (Marcap/Rank=NaN)
    """
    return _collect_yfinance_day(missing_codes, code_meta, target_date, "누락 종목 보완",
                                 reference=reference)


def collect_daily_fallback(
    code_meta: dict[str, dict],
    target_date: Optional[date] = None,
    reference: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """
    FDR StockListing이 통째로 죽었을 때 당일 **전종목** 스냅샷을 yfinance로 수집.

    2026-09-08 사고: FDR의 StockListing은 KRX가 아니라 제3자 GitHub 캐시
    저장소의 날짜별 CSV를 읽는다. 그 저장소가 그날치를 안 올리면 세 시장 전부
    404가 나고 수집이 0건이 된다. 종목 목록·이름·시장 구분은 이미 받아둔
    parquet에 다 들어있으므로, 그걸 code_meta로 넘겨 당일 시세만 yfinance로
    받아오면 하루를 통째로 잃지 않는다.

    보완(collect_missing_today)과 기계적으로 같은 경로지만 대상이 전종목이라
    로그 문구를 구분한다 — 사후에 로그만 보고 "그날 FDR이 죽어서 폴백으로
    받은 날"임을 알 수 있어야 한다.

    Args:
        code_meta: {code: {"Name": ..., "Market": ...}} (직전 parquet에서 추출)
        target_date: 수집 대상 거래일 (기본 today)

    Returns:
        marcap 스키마 DataFrame (Marcap/Rank=NaN — yfinance에 시총 정보 없음)
    """
    return _collect_yfinance_day(sorted(code_meta), code_meta, target_date,
                                 "FDR 폴백 전종목", reference=reference)


def _collect_yfinance_day(
    codes: list[str],
    code_meta: dict[str, dict],
    target_date: Optional[date],
    label: str,
    reference: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """
    지정한 종목들의 **단일 거래일** 시세를 yfinance로 수집 (marcap 스키마).

    collect_missing_today(일부 종목)와 collect_daily_fallback(전종목)이 공유한다.
    label은 로그 문구에만 쓰인다 — 어느 경로로 받은 데이터인지 로그로 구분한다.
    """
    missing_codes = list(codes)
    if not missing_codes:
        return pd.DataFrame()

    try:
        import yfinance as yf
    except ImportError:
        raise ImportError("yfinance를 설치하세요: pip install yfinance")

    tgt = target_date or date.today()
    # yfinance는 end exclusive. 창을 앞으로 넓혀 직전 공통 세션도 받는다 — 그 세션의
    # 종가를 FDR 저장본과 대조해야 이 후보를 저장할 수 있다(verify_against_reference).
    start_str = (tgt - timedelta(days=_VERIFY_LOOKBACK_DAYS)).strftime("%Y-%m-%d")
    end_str = (tgt + timedelta(days=1)).strftime("%Y-%m-%d")

    # yf_ticker 구성 (메타 없으면 KOSPI(.KS) 기본)
    yf_tickers = []
    code_by_yf = {}
    for code in missing_codes:
        meta = code_meta.get(code, {})
        market = meta.get("Market") or "KOSPI"
        suffix = _SUFFIX_MAP.get(market, ".KS")
        yf_t = f"{code}{suffix}"
        yf_tickers.append(yf_t)
        code_by_yf[yf_t] = code

    logger.info(
        f"[KrCollector] {label} yfinance 수집: {len(yf_tickers)}종목 "
        f"({tgt})"
    )

    all_rows = []
    for i in range(0, len(yf_tickers), _BATCH_SIZE):
        batch = yf_tickers[i: i + _BATCH_SIZE]
        try:
            raw = yf.download(
                batch,
                start=start_str,
                end=end_str,
                auto_adjust=False,   # 원시가 — FDR 저장본과 같은 기준으로 대조한다
                progress=False,
                group_by="ticker",
                threads=True,
            )
        except Exception as e:
            logger.warning(f"[KrCollector] 보완 배치 다운로드 실패: {e}")
            time.sleep(1.0)
            continue

        if raw is None or raw.empty:
            continue

        for yf_t in batch:
            try:
                df_t = _extract_ticker(raw, yf_t, len(batch))
                if df_t is None or df_t.empty:
                    continue

                code = code_by_yf[yf_t]
                meta = code_meta.get(code, {})
                name = meta.get("Name", "")
                market = meta.get("Market") or "KOSPI"

                df_t = df_t.reset_index()
                df_t["Date"] = pd.to_datetime(df_t["Date"])
                if df_t["Date"].dt.tz is not None:
                    df_t["Date"] = df_t["Date"].dt.tz_localize(None)

                # 대상일 이후 행은 버린다. 그 이전(대조용 직전 세션)은 검증 뒤에 떼어 낸다.
                df_t = df_t[df_t["Date"].dt.date <= tgt]
                if df_t.empty or not (df_t["Date"].dt.date == tgt).any():
                    continue

                df_t["Code"] = code
                df_t["Name"] = name
                df_t["Market"] = market
                df_t["MarketId"] = _MARKETID_MAP.get(market, "STK")
                df_t["Dept"] = None
                df_t["ChangeCode"] = None
                df_t["Changes"] = float("nan")
                df_t["ChangesRatio"] = float("nan")
                df_t["Amount"] = df_t["Close"] * df_t["Volume"]
                df_t["Marcap"] = float("nan")
                df_t["Stocks"] = pd.NA
                df_t["Rank"] = pd.NA

                df_t = df_t.dropna(subset=["Close"])
                df_t = df_t[df_t["Close"] > 0]
                if df_t.empty:
                    continue
                all_rows.append(_normalize_schema(df_t))

            except Exception as e:
                logger.debug(f"[KrCollector] {yf_t} 보완 스킵: {type(e).__name__}: {e}")

        time.sleep(0.5)

    if not all_rows:
        logger.info(f"[KrCollector] {label}: 유효 결과 없음 (상장폐지·휴장 추정)")
        return pd.DataFrame()

    result = pd.concat(all_rows, ignore_index=True)
    result = result.drop_duplicates(subset=["Code", "Date"], keep="last")
    result.attrs["kr_price_basis"] = {"provider": "yfinance", "auto_adjust": False}
    result = verify_against_reference(result, reference, keep_from=tgt)
    logger.info(f"[KrCollector] {label} 완료: {len(result)}종목")
    return result


# ══════════════════════════════════════════════════════════════════════════════
# [2] Backfill — yfinance (과거 OHLCV)
# ══════════════════════════════════════════════════════════════════════════════

def collect_backfill(start_date: str, end_date: str,
                     fallback_meta: Optional[dict[str, dict]] = None,
                     reference: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """
    yfinance로 과거 기간 전종목 OHLCV 수집.
    - FDR StockListing으로 현재 종목 목록 확보 (Code + Name + Market)
    - yfinance .KS/.KQ 배치 수집 (100종목씩)
    - Marcap / Rank = NaN (과거 시총 정보 없음)

    ⚠️ 시세는 yfinance에서 오지만 **종목 목록은 FDR에서 온다.** 그래서 FDR이
       죽으면 이 폴백 경로도 함께 죽는다 — 2026-09-08에는 "오늘 못 받아도 내일
       갭 backfill이 메운다"는 자가 치유가 같은 404로 막혀 있었다.
       fallback_meta를 넘기면 기존 parquet의 종목 목록으로 대신 돈다.

    Args:
        start_date: "YYYY-MM-DD"
        end_date:   "YYYY-MM-DD" (포함)
        fallback_meta: {code: {"Name": ..., "Market": ...}} — FDR이 종목 목록을
            한 시장도 못 줄 때 쓸 대체 유니버스. None이면 기존대로 중단한다.
    """
    try:
        import yfinance as yf
        import FinanceDataReader as fdr
    except ImportError as e:
        raise ImportError(f"필요 라이브러리 미설치: {e}")

    # 날짜 유효성 검증
    try:
        start_dt_obj = datetime.strptime(start_date, "%Y-%m-%d")
        end_dt_obj   = datetime.strptime(end_date,   "%Y-%m-%d")
    except ValueError as e:
        logger.error(f"[KrCollector] 날짜 형식 오류: {e}  (YYYY-MM-DD 형식 필요)")
        return pd.DataFrame()

    if start_dt_obj > end_dt_obj:
        logger.error(f"[KrCollector] start_date({start_date}) > end_date({end_date}) → 종료")
        return pd.DataFrame()

    # 종목 목록 확보
    universe = _build_universe(fdr, fallback_meta=fallback_meta)
    if universe.empty:
        logger.error("[KrCollector] 종목 목록 없음 → backfill 중단")
        return pd.DataFrame()

    logger.info(
        f"[KrCollector] backfill 시작: {start_date} ~ {end_date} / "
        f"{len(universe)}종목"
    )

    # yfinance end는 exclusive. 시작은 앞으로 넓혀 직전 공통 세션(대조용)을 함께 받는다.
    end_dt = end_dt_obj + timedelta(days=1)
    end_str = end_dt.strftime("%Y-%m-%d")
    fetch_start = (start_dt_obj - timedelta(days=_VERIFY_LOOKBACK_DAYS)).strftime("%Y-%m-%d")

    all_rows = []
    tickers_yf = universe["yf_ticker"].tolist()
    total_batches = (len(tickers_yf) + _BATCH_SIZE - 1) // _BATCH_SIZE

    for i in range(0, len(tickers_yf), _BATCH_SIZE):
        batch_yf = tickers_yf[i: i + _BATCH_SIZE]
        batch_no = i // _BATCH_SIZE + 1
        logger.info(f"[KrCollector] 배치 {batch_no}/{total_batches} ({len(batch_yf)}종목)")

        try:
            raw = yf.download(
                batch_yf,
                start=fetch_start,
                end=end_str,
                auto_adjust=False,   # 원시가 — FDR 저장본과 같은 기준으로 대조한다
                progress=False,
                group_by="ticker",
                threads=True,
            )
        except Exception as e:
            logger.warning(f"[KrCollector] 배치 {batch_no} 다운로드 실패: {e}")
            time.sleep(2.0)
            continue

        if raw is None or raw.empty:
            logger.debug(f"[KrCollector] 배치 {batch_no} 빈 응답 (전체 상장폐지 또는 해당 기간 데이터 없음)")
            continue

        for yf_t in batch_yf:
            try:
                df_t = _extract_ticker(raw, yf_t, len(batch_yf))
                if df_t is None or df_t.empty:
                    continue

                code = yf_t.split(".")[0]
                meta = universe[universe["Code"] == code]
                name = meta["Name"].iloc[0] if not meta.empty else ""
                market = meta["Market"].iloc[0] if not meta.empty else "KOSPI"

                df_t = df_t.reset_index()
                df_t["Date"] = pd.to_datetime(df_t["Date"])
                if df_t["Date"].dt.tz is not None:
                    df_t["Date"] = df_t["Date"].dt.tz_localize(None)
                # 야후가 휴장일에 준 봉은 등락률을 재기 전에 버린다. 달력을 모르는 날은 둔다.
                closed = df_t["Date"].map(lambda d: krx_calendar.session_status(d.date())[0] == "closed")
                df_t = df_t[~closed].reset_index(drop=True)
                if df_t.empty:
                    continue

                df_t = df_t.rename(columns={
                    "Open": "Open", "High": "High", "Low": "Low",
                    "Close": "Close", "Volume": "Volume",
                })

                df_t["Code"] = code
                df_t["Name"] = name
                df_t["Market"] = market
                df_t["MarketId"] = _MARKETID_MAP.get(market, "STK")

                # marcap 스키마에서 yfinance로 채울 수 없는 컬럼 → NaN/None
                df_t["Dept"] = None
                df_t["ChangeCode"] = None
                df_t["Changes"] = df_t["Close"].diff()
                df_t["ChangesRatio"] = df_t["Close"].pct_change(fill_method=None) * 100
                df_t["Amount"] = df_t["Close"] * df_t["Volume"]
                df_t["Marcap"] = float("nan")
                df_t["Stocks"] = pd.NA
                df_t["Rank"] = pd.NA

                df_t = df_t.dropna(subset=["Close"])
                df_t = df_t[df_t["Close"] > 0]
                all_rows.append(_normalize_schema(df_t))

            except Exception as e:
                # yfinance가 Yahoo Finance로부터 유효하지 않은 날짜(예: 2026-00-01)를
                # 받아오는 경우 ValueError 발생 → 상장폐지/데이터 없음으로 간주하고 스킵
                logger.debug(f"[KrCollector] {yf_t} 스킵: {type(e).__name__}: {e}")

        time.sleep(1.0)

    if not all_rows:
        logger.warning(f"[KrCollector] backfill 수집 결과 없음: {start_date}~{end_date}")
        return pd.DataFrame()

    result = pd.concat(all_rows, ignore_index=True)
    result = result.drop_duplicates(subset=["Code", "Date"], keep="last")
    result = result.sort_values(["Date", "Code"]).reset_index(drop=True)
    result.attrs["kr_price_basis"] = {"provider": "yfinance", "auto_adjust": False}
    result = verify_against_reference(result, reference, keep_from=start_dt_obj.date())
    if result.empty:
        logger.warning(f"[KrCollector] backfill 대조 통과 종목 없음: {start_date}~{end_date}")
        return result

    logger.info(
        f"[KrCollector] backfill 완료: {len(result):,}행 "
        f"/ {result['Code'].nunique()}종목 "
        f"/ {result['Date'].dt.date.nunique()}거래일"
    )
    return result


# ══════════════════════════════════════════════════════════════════════════════
# 헬퍼
# ══════════════════════════════════════════════════════════════════════════════

def _build_universe(fdr, fallback_meta: Optional[dict[str, dict]] = None) -> pd.DataFrame:
    """
    KOSPI + KOSDAQ + KONEX 종목 목록 → Code / Name / Market / yf_ticker.

    ⚠️ FDR StockListing이 죽으면(2026-09-08의 상류 캐시 404) 이 함수도 함께
       죽어서, yfinance 백필이라는 폴백 경로 자체가 성립하지 않았다. 종목
       목록은 이미 받아둔 parquet에 들어있으므로 fallback_meta로 넘기면
       FDR 없이도 유니버스를 만든다.

    Args:
        fdr: FinanceDataReader 모듈 (테스트에서 스텁 주입)
        fallback_meta: {code: {"Name": ..., "Market": ...}} — FDR이 한 시장도
            못 주면 이걸로 유니버스를 만든다. None이면 기존대로 빈 결과.
    """
    frames = []
    for market in ["KOSPI", "KOSDAQ", "KONEX"]:
        try:
            df = fdr.StockListing(market)
            if df is None or df.empty:
                continue
            df = df.copy()
            df = df.loc[:, ~df.columns.str.startswith("Unnamed")]
            code_col = "Code" if "Code" in df.columns else df.columns[0]
            name_col = "Name" if "Name" in df.columns else df.columns[1]
            sub = df[[code_col, name_col]].rename(columns={code_col: "Code", name_col: "Name"})
            sub["Code"] = sub["Code"].astype(str).str.zfill(6)
            sub["Market"] = market
            sub["yf_ticker"] = sub["Code"] + _SUFFIX_MAP.get(market, ".KS")
            frames.append(sub)
        except Exception as e:
            logger.warning(f"[KrCollector] {market} 종목 목록 실패: {e}")

    if not frames:
        if not fallback_meta:
            return pd.DataFrame()
        logger.warning(
            f"[KrCollector] FDR 종목 목록 전멸 → 기존 parquet에서 유니버스 구성 "
            f"({len(fallback_meta)}종목)"
        )
        fb = pd.DataFrame(
            [
                {
                    "Code": str(code).zfill(6),
                    "Name": (meta or {}).get("Name", "") or "",
                    "Market": (meta or {}).get("Market") or "KOSPI",
                }
                for code, meta in sorted(fallback_meta.items())
            ]
        )
        fb["yf_ticker"] = fb["Code"] + fb["Market"].map(
            lambda m: _SUFFIX_MAP.get(m, ".KS")
        )
        return fb

    universe = pd.concat(frames, ignore_index=True)
    universe = universe.drop_duplicates(subset=["Code"]).reset_index(drop=True)
    logger.info(f"[KrCollector] 유니버스 구성: {len(universe)}종목")
    return universe


def _extract_ticker(raw: pd.DataFrame, ticker: str, batch_size: int) -> Optional[pd.DataFrame]:
    """yfinance MultiIndex 응답에서 단일 ticker 추출."""
    if batch_size == 1 and not isinstance(raw.columns, pd.MultiIndex):
        return raw.copy()

    cols = raw.columns
    if isinstance(cols, pd.MultiIndex):
        level_1 = cols.get_level_values(1).unique().tolist()
        level_0 = cols.get_level_values(0).unique().tolist()
        if ticker in level_1:
            try:
                return raw.xs(ticker, axis=1, level=1)
            except Exception:
                pass
        if ticker in level_0:
            try:
                return raw[ticker].copy()
            except Exception:
                pass
        return None

    if ticker in cols:
        return raw[ticker].copy()
    return None


def _normalize_schema(df: pd.DataFrame) -> pd.DataFrame:
    """컬럼을 marcap 표준 스키마로 정렬. 없는 컬럼은 NaN으로 채움."""
    from data.kr_db import SCHEMA_COLS
    for col in SCHEMA_COLS:
        if col not in df.columns:
            df[col] = None
    for col in ("Stocks", "Rank"):
        df[col] = pd.to_numeric(df[col], errors="raise").astype("Int64")
    return df[SCHEMA_COLS].copy()
