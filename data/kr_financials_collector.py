# -*- coding: utf-8 -*-
"""
data/kr_financials_collector.py — KR 분기 재무 수집 (섹터리더 2단계 KR, 스펙 §A)

DART 주요계정 API(OpenDartReader.finstate)에서 보고서별 '누적' 손익을 뽑아
차분으로 분기화하고, EPS는 당기순이익 ÷ 상장주식수(marcap Stocks)로 근사한다.
결측은 절대 0으로 채우지 않는다(섹터리뷰 판정불가 원칙).
"""
import logging
import math
from datetime import date
from typing import Optional

import pandas as pd

logger = logging.getLogger(__name__)

# 분기 → DART 보고서 코드 (1Q/반기/3Q/사업보고서)
REPORT_CODES = {1: "11013", 2: "11012", 3: "11014", 4: "11011"}

# 손익계산서 계정명 변형 (기존 data/collector.py 매핑에서 발췌·보강)
ACCOUNT_MAP = {
    "Revenue":         ["매출액", "영업수익", "수익(매출액)"],
    "OperatingIncome": ["영업이익", "영업이익(손실)"],
    "NetIncome":       ["당기순이익", "당기순이익(손실)", "분기순이익", "반기순이익"],
}

# 분기 차분에 필요한 보고서 키: Q1=1Q누적 / Q2=반기−1Q / Q3=3Q−반기 / Q4=연간−3Q
_QUARTER_DEPS = {1: {1}, 2: {1, 2}, 3: {2, 3}, 4: {3, 4}}


def _parse_amount(v) -> Optional[float]:
    """DART 금액 문자열('1,234' / '-56') → float. 빈값·비수치 → None."""
    s = str(v if v is not None else "").strip().replace(",", "")
    if not s or s == "-":
        return None
    try:
        val = float(s)
    except ValueError:
        return None
    return None if val != val else val   # NaN check (NaN != NaN is True)


def extract_cumulative_accounts(df) -> Optional[dict]:
    """finstate 응답 df → 누적 손익 dict. 손익계산서(sj_div IS/CIS) 행만 사용.
    thstrm_add_amount(분기보고서의 누적)가 있으면 우선, 없으면 thstrm_amount
    (반기·사업보고서는 thstrm_amount가 누적/연간) — 이 규칙 하나로 전 보고서 커버."""
    if df is None or len(df) == 0 or "sj_div" not in df.columns:
        return None
    rows = df[df["sj_div"].isin(["IS", "CIS"])]
    if rows.empty:
        return None
    names = rows["account_nm"].astype(str).str.strip()
    out = {}
    for field, variants in ACCOUNT_MAP.items():
        val = None
        for kw in variants:
            hit = rows[names == kw]
            if not hit.empty:
                r = hit.iloc[0]
                val = _parse_amount(r.get("thstrm_add_amount"))
                if val is None:
                    val = _parse_amount(r.get("thstrm_amount"))
                break
        out[field] = val
    return out


def derive_quarters(cums: dict) -> dict:
    """보고서별 누적 dict({1:1Q,2:반기,3:3Q,4:연간}, 각각 dict|None) → 분기값.
    계정별 독립 차분 — 필요한 두 값 중 하나라도 결측이면 그 분기·그 계정은 None."""
    def get(report_key: int, field: str):
        d = cums.get(report_key)
        return d.get(field) if d else None

    out = {}
    for q in (1, 2, 3, 4):
        row = {}
        for field in ACCOUNT_MAP:
            if q == 1:
                row[field] = get(1, field)
            else:
                cur, prev = get(q, field), get(q - 1, field)
                row[field] = (cur - prev) if (cur is not None and prev is not None) else None
        out[q] = row
    return out


def build_universe(marcap_df: pd.DataFrame, top_n: int = 1000) -> pd.DataFrame:
    """최신 유효 시총 스냅샷 상위 N. attrs에 원천 후보 날짜·종목 수를 남긴다.

    이 함수만으로 원천의 최신 세션을 증명하지 않는다. 수집 호출자는 별도 확인한다.
    """
    if marcap_df is None or marcap_df.empty or "Date" not in marcap_df.columns:
        return pd.DataFrame(columns=["Code", "Stocks"])
    from data.financials_db import FinancialsStateError
    if not {"Code", "Marcap", "Stocks"}.issubset(marcap_df.columns):
        raise FinancialsStateError("universe_unverified")
    frame = marcap_df.copy()
    try:
        frame["Date"] = pd.to_datetime(frame["Date"], errors="raise")
        if frame["Date"].isna().any() or frame["Date"].dt.tz is not None:
            raise ValueError()
    except Exception:
        raise FinancialsStateError("universe_unverified") from None
    for field in ("Marcap", "Stocks"):
        if frame[field].map(lambda value: isinstance(value, bool)).any():
            raise FinancialsStateError("universe_unverified")
        frame[field] = pd.to_numeric(frame[field], errors="coerce")
    # OHLC 전용 0/결측 행은 시총 스냅샷이 아니다.
    valid = frame["Marcap"].map(lambda v: pd.notna(v) and math.isfinite(v) and v > 0)
    if not valid.any():
        return pd.DataFrame(columns=["Code", "Stocks"])
    source_date = frame.loc[valid, "Date"].max()
    latest = frame[frame["Date"] == source_date].copy()
    latest["Code"] = latest["Code"].astype(str).str.strip().str.zfill(6)
    # 보통주만 — KRX 종목코드 끝자리 0 = 보통주, 5/7/9 = 우선주, 영문 포함 = 특수코드.
    # 우선주·특수코드는 발행사 corp_code 가 없어 DART 조회가 매 실행 실패만 남긴다
    # (첫 수집 34종목 전부 이 부류, 2026-09-03). 시총 상위 N 도 보통주 기준으로 센다.
    latest = latest[latest["Code"].str.fullmatch(r"[0-9]{5}0")]
    if latest["Code"].duplicated().any():
        raise FinancialsStateError("universe_unverified")
    latest = latest[latest["Marcap"].map(lambda v: pd.notna(v) and math.isfinite(v) and v > 0)]
    latest = latest.sort_values("Marcap", ascending=False).head(top_n)
    # 시총 상위 N 중 주식 수 미확인 종목을 빼서 다른 유니버스로 바꾸지 않는다.
    if not latest["Stocks"].map(lambda v: pd.notna(v) and math.isfinite(v) and v > 0).all():
        raise FinancialsStateError("universe_unverified")
    result = latest[["Code", "Stocks"]].reset_index(drop=True)
    result.attrs.update(source_date=source_date.date(),
                        latest_known_date=frame["Date"].max().date(), valid_count=len(result))
    return result


def compute_eps(net_income, stocks) -> Optional[float]:
    """근사 EPS = 분기 당기순이익 ÷ 상장주식수 (스펙 A-1 명시 근사)."""
    try:
        ni, st = float(net_income), float(stocks)
    except (TypeError, ValueError):
        return None
    if ni != ni or st != st:   # NaN check
        return None
    if st <= 0:
        return None
    return ni / st


def required_reports(existing_quarters: set, target_quarters: set) -> set:
    """이미 저장된 분기를 빼고, 부족한 분기의 차분에 필요한 보고서 키 집합."""
    needed = set()
    for q in target_quarters - set(existing_quarters):
        needed |= _QUARTER_DEPS[q]
    return needed


# 정기보고서 법정 제출기한 (12월 결산 기준, 자본시장법 §160·§159):
#   1분기보고서 5/15 · 반기보고서 8/14 · 3분기보고서 11/14 · 사업보고서 익년 3/31
# (연도 오프셋, 월, 일). 기한이 주말이면 실제로는 다음 영업일까지 밀리지만 매월 1일 실행에는 영향 없다.
_REPORT_DEADLINES = {1: (0, 5, 15), 2: (0, 8, 14), 3: (0, 11, 14), 4: (1, 3, 31)}


def report_deadline(year: int, report_key: int) -> date:
    """`year` 사업연도 보고서(키 1~4 = REPORT_CODES)의 법정 제출기한."""
    dy, m, d = _REPORT_DEADLINES[report_key]
    return date(year + dy, m, d)


def target_quarters(year: int, today: date) -> set:
    """공시 달력 게이트(2026-09-14) — 오늘 기준으로 차분에 필요한 보고서가 **전부** 법정 기한을 지난 분기만.

    실측: 09-04 실행이 아직 공시되지 않은 3Q·사업보고서를 1,000종목 × 3회(반기 포함) 헛호출해
    KR 단계만 70분이 걸렸고, 이 비용은 미공시 보고서가 남아 있는 한 매달 반복된다(사업보고서 뒤엔
    다음 연도 4개가 전부 미공시). 기한 당일은 아직 제출 중이라 다음 날부터 묻는다. 늦게 공시한 회사·
    3월 결산 법인은 저장될 때까지 매달 재시도되므로(증분 스킵과 독립) 놓치지 않는다.
    """
    available = {rk for rk in REPORT_CODES if today > report_deadline(year, rk)}
    return {q for q, deps in _QUARTER_DEPS.items() if deps <= available}


def quarter_period_date(year: int, quarter: int) -> date:
    """12월 결산 가정 — 분기말 달력일."""
    return {1: date(year, 3, 31), 2: date(year, 6, 30),
            3: date(year, 9, 30), 4: date(year, 12, 31)}[quarter]


# ══════════════════════════════════════════════════════════════════════════
# 수집 오케스트레이션 (I/O)
# ══════════════════════════════════════════════════════════════════════════
import time

_SLEEP_SEC = 0.15   # DART 한도(분당 1,000) 대비 보수적. 크롤링용 DELAY_API와 별개


def _get_dart():
    """OpenDartReader 인스턴스 (data/collector.py:320 동일 3줄 — 레거시 모듈 import 회피용 복제).
    인스턴스 생성 시 corp_code 매핑을 1회 다운로드한다."""
    import OpenDartReader
    import config
    if not config.DART_API_KEY:
        raise ValueError("DART_API_KEY가 설정되지 않았습니다.")
    import inspect
    if inspect.isclass(OpenDartReader):
        return OpenDartReader(config.DART_API_KEY)
    return OpenDartReader.OpenDartReader(config.DART_API_KEY)


_DART_ATTEMPTS = 3
_DART_RETRY_SEC = 30


def _connect_dart():
    """`_get_dart` 를 일시 장애에 한해 재시도한다(30초·60초 대기, 최대 3회).
    GHA→DART corpCode 다운로드가 한 번 끊긴 것만으로 월 1회 KR 수집 전체가
    실패했다(2026-10-01 run 36837485902, 5분 뒤 재실행은 성공)."""
    for attempt in range(1, _DART_ATTEMPTS + 1):
        try:
            return _get_dart()
        except Exception as e:
            if attempt == _DART_ATTEMPTS:
                raise
            logger.warning("[KrFinancials] dart_connect_retry attempt=%d (%s)", attempt, type(e).__name__)
            time.sleep(_DART_RETRY_SEC * attempt)


def _fetch_report(dart, code: str, year: int, reprt_code: str):
    """finstate 1회 호출 — 응답은 CFS·OFS 행이 함께 오며 fs_div '컬럼'으로 구분된다
    (OpenDartReader.finstate는 fs_div '인자'를 받지 않는다 — 최종 리뷰에서 실증).
    CFS(연결) 행 우선, 없으면 OFS(개별) 행. 둘 다 없으면 None."""
    df = dart.finstate(code, year, reprt_code=reprt_code)
    time.sleep(_SLEEP_SEC)
    if df is None or len(df) == 0:
        return None
    if "fs_div" in df.columns:
        for fs in ("CFS", "OFS"):
            sub = df[df["fs_div"] == fs]
            if len(sub) > 0:
                return sub
        return None
    return df


def _kst_now():
    """장 전 판정용 현재 KST 시각(테스트에서 교체)."""
    from datetime import datetime
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo("Asia/Seoul"))


def _load_verified_universe(top_n, snap, *, upload, uploader=None):
    """연도 기준본 전체 확인 → 유효 시총 날짜 → 동일 원천 최신 날짜 대조."""
    from datetime import timedelta
    from data import financials_db, kr_db, krx_calendar
    from data.kr_collector import read_krx_snapshot, snapshot_source_date

    years = [snap.year - 1, snap.year]
    try:
        states = kr_db.ensure_year_baselines(years, download=upload, uploader=uploader)
        if any(states.get(y) not in {"ok", "absent"} for y in years):
            raise ValueError()
        frames = [kr_db.load_year(y, strict=True) for y in years]
        populated = [f for f in frames if not f.empty]
        universe = build_universe(pd.concat(populated, ignore_index=True), top_n) if populated else pd.DataFrame()
        source_date = universe.attrs.get("source_date")
        if universe.empty or source_date is None or source_date > snap:
            raise ValueError()
        # 전년도 기준본은 그 뒤 실행일까지 거래일이 없을 때만 최신 세션이다(1월 1일 정기 실행).
        # 그 밖의 연초는 오래된 Stocks의 허용 정책을 새로 추정하지 않는다.
        # 마지막 저장일로 본다 — 12-30 이 폴백일이어도 아래 DM-11 경로가 그날 스냅숏으로 고를 수 있다.
        latest_known = universe.attrs["latest_known_date"]
        if source_date.year != snap.year and krx_calendar.trading_days(latest_known + timedelta(days=1), snap):
            raise ValueError()
        # 마지막 저장일이 야후 폴백일(Marcap 결측)이면 기준본은 그 세션을 증명하지 못한다(DM-11).
        # 같은 원천의 그날 이후 스냅숏만 증명할 수 있으므로 그보다 오래된 스냅숏은 거절하고,
        # 아래 더 새로운 스냅숏 경로가 기준본 대신 그 스냅숏으로 고른다.
        observed = read_krx_snapshot()
        observed_date = snapshot_source_date(observed)
        if observed_date < max(source_date, latest_known):
            raise ValueError()
        # 원천 캐시는 05시 KST 에 그날 파일을 만들고 기준본은 23시 KST kr-daily 에서야 따라잡는다.
        # 평일 낮 실행은 늘 하루 앞선 스냅숏을 보므로, 더 새로우면 같은 원천의 그 스냅숏으로 고른다
        # (2026-10-01 universe_unverified). 오래된 기준본으로 고르지 않는다는 원칙은 그대로다.
        if observed_date > source_date:
            live = build_universe(observed, top_n)
            # 주말·휴장일 스냅숏은 시총이 전부 비어 있다(2026-11-01 일요일 실측). 기준본 뒤로
            # 거래일이 없을 때만 기준본이 최신 세션이므로 그대로 쓴다.
            if live.empty:
                if not krx_calendar.trading_days(source_date + timedelta(days=1), observed_date):
                    return universe
                # 평일 장 전 스냅숏도 시총이 전부 비어 있다(2026-12-01 10:34 KST, 04시판 2,880행 Marcap·
                # Volume 0건 — 15:24 에 마감값으로 갱신). 기준본 뒤 거래일이 아직 열리지 않은 오늘 하루뿐이고
                # 기준본 마지막 날이 시총까지 있는 세션일 때만 그 세션을 최신으로 본다.
                # 장 마감(15:30 KST) 뒤의 빈 스냅숏은 장 전이 아니라 상류 갱신 실패다 — 종전대로 거절.
                now = _kst_now()
                pre_open = (observed_date == snap == now.date() and now.hour * 60 + now.minute < 15 * 60 + 30
                            and latest_known == source_date
                            and not krx_calendar.trading_days(source_date + timedelta(days=1),
                                                              observed_date - timedelta(days=1)))
                if pre_open:
                    return universe
            universe = live
            source_date = universe.attrs.get("source_date")
            if universe.empty or source_date != observed_date or source_date > snap:
                raise ValueError()
        return universe
    except Exception:
        raise financials_db.FinancialsStateError("universe_unverified") from None


def collect_kr_financials(top_n: int = 1000, upload: bool = True,
                          dart=None, years: list | None = None,
                          today: date | None = None):
    """KR 시총 상위 top_n 종목의 분기 재무 수집 (스펙 §A).

    1. marcap 최신 스냅샷 → 유니버스 (kr_db.download_year + load_year)
    2. ensure_drive_baseline('kr', financials만) — failed면 중단
    3. 종목별: 기존 분기 확인 → 공시 기한이 지난 분기(`target_quarters`) 중 부족한 것의
       필요 보고서만 DART 조회 → 누적 차분 → EPS
    4. 50종목마다 중간 저장·업로드 (US 수집기와 동일 패턴)
    `today` 는 테스트용 주입(기본 오늘) — 공시 달력 게이트와 SnapDate 에 쓴다.
    """
    from datetime import date as _date
    from data import financials_db, kr_db

    try:
        from tqdm import tqdm as _tqdm
    except ImportError:
        _tqdm = None

    snap = today or _date.today()
    years = years or [snap.year - 1, snap.year]

    # ── Drive 베이스라인 (kr financials만) ──
    uploader = financials_db.ensure_drive_baseline("kr", kinds=("financials",)) if upload else None
    if not upload:
        financials_db.ensure_local_baseline("kr", kinds=("financials",))

    # ── 기존 저장 분기 (증분 스킵 기준) ──
    existing: dict[str, set] = {}
    for y in years:
        df_y = financials_db.load_financials_year("kr", y)
        if df_y.empty or "Ticker" not in df_y.columns:
            continue
        for _, r in df_y.iterrows():
            existing.setdefault(str(r["Ticker"]).zfill(6), set()).add((int(r["Year"]), int(r["Quarter"])))

    universe = _load_verified_universe(top_n, snap, upload=upload, uploader=uploader)
    stocks_map = dict(zip(universe["Code"], universe["Stocks"]))
    logger.info("[KrFinancials] source_date=%s valid_count=%d",
                universe.attrs["source_date"], universe.attrs["valid_count"])
    targets = {y: target_quarters(y, snap) for y in years}
    for y in years:
        logger.info(f"[KrFinancials] {y}년 목표 분기 {sorted(targets[y]) or '없음'} (공시 기한 기준 {snap})")
    rows: list[dict] = []
    failed: list[str] = []
    asked: set[str] = set()   # DART 에 물어본 종목
    collected = 0             # 값이 있어 저장한 분기 수
    published = set()
    codes = list(universe["Code"])
    if dart is None and any(required_reports(
            {q for yy, q in existing.get(code, set()) if yy == y}, targets[y])
            for code in codes for y in years):
        try:
            dart = _connect_dart()
        except Exception:
            raise financials_db.FinancialsStateError("financials_dart_unavailable") from None
    it = _tqdm(codes, desc="KR Financials", unit="종목") if _tqdm else codes

    def _flush():
        nonlocal rows
        if not rows:
            return
        df = pd.DataFrame(rows)
        financials_db.save_financials(df, "kr")
        if upload:
            ys = sorted({r["Year"] for r in rows})
            financials_db.upload_financials("kr", ys, uploader=uploader)
            published.update(ys)
        rows = []

    for idx, code in enumerate(it, start=1):
        try:
            for y in years:
                # 목표 분기: 공시 기한이 지난 분기만(2026-09-14 이전엔 4개 전부 시도해 미공시 보고서를 매달 헛호출)
                have = {q for (yy, q) in existing.get(code, set()) if yy == y}
                need_reports = required_reports(have, targets[y])
                if not need_reports:
                    continue
                asked.add(code)
                cums = {}
                for rk in sorted(need_reports):
                    df_r = _fetch_report(dart, code, y, REPORT_CODES[rk])
                    cums[rk] = extract_cumulative_accounts(df_r)
                quarters = derive_quarters(cums)
                for q, vals in quarters.items():
                    if q in have:
                        continue
                    if all(v is None for v in vals.values()):
                        continue   # 아무 값도 없는 분기는 저장하지 않음 (미공시)
                    rows.append({
                        "Ticker": code,
                        "PeriodDate": quarter_period_date(y, q),
                        "Year": y, "Quarter": q,
                        "Revenue": vals["Revenue"],
                        "OperatingIncome": vals["OperatingIncome"],
                        "NetIncome": vals["NetIncome"],
                        "DilutedEPS": compute_eps(vals["NetIncome"], stocks_map.get(code)),
                        "SnapDate": snap,
                    })
                    collected += 1
        except Exception as e:
            logger.warning("[KrFinancials] financials_fetch_failed (%s)", type(e).__name__)
            failed.append(code)

        if idx % 50 == 0:
            _flush()
            logger.info(f"[KrFinancials] 진행 {idx}/{len(codes)}")

    _flush()
    if upload:
        financials_db.publish_local_baseline("kr", kinds=("financials",), uploader=uploader,
                                             published={"financials": published})
    if failed:
        logger.warning(f"[KrFinancials] 실패 {len(failed)}종목: {failed[:20]}")
    logger.info(f"[KrFinancials] 완료: {len(codes) - len(failed)}/{len(codes)}종목")

    # 실패율 90% 이상 → 파이프라인 자체 결함으로 간주하고 워크플로우를 실패로 종료한다.
    # int(len(codes)*0.9)로 내림하면 소규모 유니버스(예: 2종목)에서 문턱이 1로 무너져
    # 50% 실패에도 오탐 — 정수 내림 없이 비율 그대로 비교한다(최종 리뷰 시정).
    if codes and len(failed) >= len(codes) * 0.9:
        raise RuntimeError(
            f"[KrFinancials] 실패율 과다({len(failed)}/{len(codes)}) — "
            f"수집 파이프라인 자체 결함 가능성. 워크플로우를 실패로 종료한다"
        )
    # OpenDartReader 는 한도 초과·키 오류에도 예외 없이 빈 표를 준다. 유니버스 절반 이상을 물었는데
    # 한 분기도 못 받았으면 장애다. 새 분기가 없는 달에 늦은 몇 종목만 묻고 비는 것은 정상이다.
    if not collected and asked and len(asked) >= len(codes) * 0.5:
        raise financials_db.FinancialsStateError("financials_collection_empty")
    return {"source_date": universe.attrs["source_date"].isoformat(),
            "valid_count": len(codes), "failed_count": len(failed)}
