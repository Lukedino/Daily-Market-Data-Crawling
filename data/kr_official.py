"""
data/kr_official.py — KR 잠정 일봉을 공식 일봉으로 정정한다 (2026-10-10).

배경
  kr-daily 의 1순위 원천(FDR 캐시 `fdr_krx_data_cache/listing/krx/{날짜}.csv`)은 원천 일자의
  마감 후 최종 제공본을 받지만, 그 최종본이 KRX 공식 일봉과 다른 날이 많다 — 2026년
  실측(공통 키 530,200행)에서 종가 11만 행·거래량 11만 행이 공식값과 달랐고, 거래량은
  다른 경우 100% 우리 쪽이 적었다(9~10월 종가 35~55%·거래량 52~54% 불일치).
  그래서 당일은 기존 원천으로 받고, 뒤늦게 게시되는 공식 일봉으로 정정한다.

원천 (2026-12-30 교체)
  처음 쓰던 `FinanceData/marcap` 연도 파일이 사라져 공공데이터포털의 금융위원회_주식시세정보
  (공공누리 1유형, 출처표시)로 바꿨다. 하루치씩 받는 API 라 연도 파일과 다른 점이 셋 있다.
  - 휴장일과 미게시일이 똑같이 0건이다. 0건을 휴장으로 읽지 않고 KRX 달력(krx_calendar)으로
    가른다. 거래일인데 0건이면 아직 게시 전이고, 그 뒤 날짜가 있으면 결손(kr_official_gap)이다.
  - 자동 경로는 확정 경계 다음 날부터와 최근 확정분 며칠만 다시 묻는다. 넓은 구간은 수동 kr-settle.
  - 소속부·등락 구분·순위가 없다. 저장값을 두거나 크롤러 정의로 만든다(MEASURED 주석).
  인증키가 요청 주소에 들어간다. 주소·예외 원문·응답 본문은 로그에도 예외 연쇄에도 싣지 않는다.

정책
  - 당일 데이터는 기존 원천으로 **잠정** 수집한다(시각·하류 일정 그대로).
  - 게시 직전마다 공식 원천이 **실제로 제공한 날짜**의 측정값(OHLCV·거래대금·전일대비·등락률·
    시총·상장주식수)을 공식값으로 바꾸고 빠진 종목·날짜를 복구한다. 지연을 고정 일수로 가정하지 않는다.
  - 하한 `config.KR_OFFICIAL_SETTLE_FROM` 이전 날짜는 건드리지 않는다.
  - 같은 입력이면 두 번째 실행에서 쓰기가 0건이다(멱등). 공식이 비운 측정값은 기존 값을 둔다.
  - 확정 경계(`kr_official_through`)는 거래일이 **빠짐없이** 확인된 날까지만 나아가고 뒤로 가지 않는다.
  - 경계와 최근 정정 이력은 parquet 스키마 메타데이터에 남긴다(열 무변경 — 서비스 계정은
    Drive 에 새 파일을 못 만든다). 하류는 `kr_official_through` 이후를 잠정으로 본다.
"""
import json
import logging
import math
import re
import time
from datetime import date, datetime, timedelta, timezone
from typing import Optional
from urllib.parse import unquote

import numpy as np
import pandas as pd
import requests

import config
from data import kr_db, krx_calendar
from data.kr_collector import KrCollectionError, _normalize_schema

logger = logging.getLogger(__name__)

OFFICIAL_URL = "https://apis.data.go.kr/1160100/GetStockSecuritiesInfoService_V3/getStockPriceInfo_V3"
PAGE_ROWS, MAX_PAGES = 1000, 10     # 하루 약 2,900행 = 3쪽
MAX_BODY_BYTES = 8 * 1024 * 1024
RETRY_WAITS = (3, 10)               # 일시 오류·초당 제한(23) 뒤 기다리는 초 = 한 쪽을 최대 3번
CALL_GAP_SECONDS = 0.1
# 자동 경로가 다시 묻는 범위: 최근 확정 5거래일 + 경계 뒤 오래된 순서로 최대 30거래일.
AUTO_RECHECK_SESSIONS, AUTO_PENDING_SESSIONS = 5, 30
# (호출 상한, 초 상한). 자동 정정은 업로드 앞에서 돌므로 원천이 느려도 잠정 게시를 막지 않게 끊는다.
AUTO_LIMITS, FULL_LIMITS = (200, 480), (2000, 3600)
# 하루 종목 수가 이웃 날과 시장별로 이만큼 넘게 다르면 받지 않는다(2026 실측 최대 1.9%, KONEX).
COUNT_TOLERANCE_PCT = 5.0
# 저장본에 거래가 있는데 공식에 없는 종목이 시장별로 이만큼 넘으면 덜 게시된 날로 본다. 2026-12 실측 16일은 0건.
MISSING_TRADED_PCT = 1.0
# 외부 원천이 저장본을 대량으로 바꾸려 하면 정정하지 않는다. 2026 일괄 정정 실측의 날짜별 최대
# 비율은 3.4%(1월, 조정가→원가) — 그 몇 배인 20% 를 넘는 날이 하나라도 있으면 원천 이상으로 본다.
CLOSE_SHIFT_PCT = 5.0
MAX_SHIFTED_SHARE_PCT = 20.0
STALE_AFTER_SESSIONS = 10          # 공식 확정이 우리 최신일보다 거래일 10개 넘게 뒤처지면 알린다
SETTLEMENT_LOG_LIMIT = 30          # parquet 메타데이터에 남기는 최근 정정 기록 수

META_THROUGH = b"kr_official_through"
META_SOURCE = b"kr_official_source"
META_LOG = b"kr_settlement_log"
SOURCE_NAME = "data.go.kr/GetStockSecuritiesInfoService_V3"

_REQUIRED = {"Code", "Date", "Open", "High", "Low", "Close", "Volume", "Amount",
             "Marcap", "Stocks", "MarketId"}
_NON_NEGATIVE = ("Open", "High", "Low", "Close", "Volume", "Amount", "Marcap", "Stocks")
_COMPARE = [c for c in kr_db.SCHEMA_COLS if c not in ("Code", "Date")]

# 열별 정정 정책 — 측정값만 공식으로 바꾸고 나머지는 저장값을 두거나 크롤러 정의로 만든다.
# 분류·파생 열을 원천마다 다르게 가져오면 정정된 날과 잠정인 날의 기준이 섞인다.
#
# 측정값 — KRX 공식 일봉의 같은 양(등락률도 둘 다 round(전일대비/전일종가*100, 2), 99.9%).
MEASURED = ["Open", "High", "Low", "Close", "Volume", "Amount", "Changes", "ChangesRatio",
            "Marcap", "Stocks"]
# 같은 개념 — 기존 값이 있으면 두고, 비었을 때만 공식으로 채운다(소속부 Dept 는 원천에 없어 늘 저장값).
FILL_ONLY = ["Name", "Dept", "MarketId"]
# 크롤러 정의로 다시 만드는 열:
#   Market     MarketId → KOSPI/KOSDAQ/KONEX.
#   ChangeCode 크롤러(KRX 원천)는 1상승·2하락·3보합·4상한·5하한·0거래없음, 공식 원천에는 없다.
#              기존 코드의 방향이 공식 전일대비 부호와 맞으면 둔다(상한·하한 보존), 아니면 1/2/3.
#   Rank       **시장 안** 시총 순위. 정정된 시총으로 같은 날·같은 시장 안에서 다시 매긴다.
_MARKET_BY_ID = {"STK": "KOSPI", "KSQ": "KOSDAQ", "KNX": "KONEX"}
_MARKET_ID = {name: market_id for market_id, name in _MARKET_BY_ID.items()}
_FIELDS = {"Open": "mkp", "High": "hipr", "Low": "lopr", "Close": "clpr", "Volume": "trqu",
           "Amount": "trPrc", "Changes": "vs", "ChangesRatio": "fltRt", "Marcap": "mrktTotAmt",
           "Stocks": "lstgStCnt"}
_KEY_CODES = {"20", "21", "30", "31", "32"}      # 접근 거부·키 정지·미등록·만료·미등록 IP
_RETRY_CODES = {"1", "2", "4", "5", "23"}        # 원천 내부 오류·시간 초과·초당 호출 제한
_DIRECTION = {"1": 1, "4": 1, "2": -1, "5": -1, "3": 0, "0": 0}
_BASE_CODE = {1.0: "1", -1.0: "2", 0.0: "3"}
# kr_db._merge_year 가 비어 들어오면 기존 값을 남기는 열(ohlc_only=False 기준).
_MERGE_PRESERVED = ("Name", "Dept", "ChangeCode", "Market", "MarketId", "Marcap", "Stocks",
                    "Rank", "Amount")
_ZERO_PRESERVED = {"Marcap", "Stocks", "Rank"}


class OfficialAbsent(Exception):
    """물어본 날이 모두 아직 게시 전이다(연초 등). 실패가 아니다."""


class OfficialKeyAbsent(OfficialAbsent):
    """인증키가 등록되지 않았다. 자동 경로는 정정만 건너뛰고(지연은 kr_official_stale 이 알린다),
    수동 kr-settle 은 실패한다."""


class _Refused(Exception):
    """그 날을 받지 않는다. 고정 코드만 든다 — 주소·원문을 담지 않는다."""

    def __init__(self, code: str, *, retry=False):
        self.code, self.retry = code, retry
        super().__init__(code)


class OfficialStale(KrCollectionError):
    """공식 확정이 지나치게 늦다 — 잠정 거래일이 STALE_AFTER_SESSIONS 를 넘었다."""

    def __init__(self):
        super().__init__("kr_official_stale")


def _today() -> date:
    return datetime.now(timezone(timedelta(hours=9))).date()


class _Client:
    """호출 수와 시간을 세면서 한 쪽씩 받는다."""

    def __init__(self, key, get, max_calls, max_seconds):
        self._key = unquote(key) if "%" in key else key     # 포털은 인코딩된 키와 원래 키를 둘 다 준다
        self._get, self._calls_left = get, max_calls
        self._deadline = time.monotonic() + max_seconds

    def _receive(self, day, page):
        """(HTTP 상태, 본문) 또는 None. 예외 원문에는 키가 든 주소가 있어 여기서 버린다."""
        params = {"serviceKey": self._key, "resultType": "json", "numOfRows": PAGE_ROWS,
                  "pageNo": page, "basDt": f"{day:%Y%m%d}"}
        try:
            with self._get(OFFICIAL_URL, params=params, headers={"User-Agent": "Mozilla/5.0"},
                           timeout=(5, 30), stream=True, allow_redirects=False) as response:
                body = bytearray()
                for chunk in response.iter_content(1 << 16):
                    body.extend(chunk)
                    if len(body) > MAX_BODY_BYTES or time.monotonic() > self._deadline:
                        return None
                return response.status_code, bytes(body)
        except Exception:
            return None

    def _once(self, day, page):
        if self._calls_left <= 0 or time.monotonic() > self._deadline:
            raise _Refused("kr_official_unavailable")
        self._calls_left -= 1
        time.sleep(CALL_GAP_SECONDS)
        received = self._receive(day, page)
        if received is None:
            raise _Refused("kr_official_unavailable", retry=True)
        status, body = received
        code, rows, total = _parse(body)
        if status in (401, 403) or code in _KEY_CODES:
            raise _Refused("kr_official_key_rejected")
        if status != 200:
            raise _Refused("kr_official_unavailable", retry=status == 429 or status >= 500)
        if code is None:
            raise _Refused("kr_official_invalid")
        if code == "3" and not rows and total == 0:          # NODATA
            return [], 0
        if code == "3":                                      # 자료가 없다면서 건수나 행이 있다
            raise _Refused("kr_official_invalid")
        if code != "0":
            raise _Refused("kr_official_unavailable", retry=code in _RETRY_CODES)
        if rows is None:
            raise _Refused("kr_official_invalid")
        return rows, total

    def page(self, day, page):
        for wait in RETRY_WAITS:
            try:
                return self._once(day, page)
            except _Refused as refused:
                if not refused.retry:
                    raise
            time.sleep(wait)
        return self._once(day, page)


def _parse(body: bytes):
    """(결과코드, 행 목록, 전체 건수). 코드를 못 읽으면 None, 성공 응답의 모양이 틀리면 행이 None."""
    try:
        data = json.loads(body)
        data = data.get("response", data)
        code = str(int(data["header"]["resultCode"]))
    except Exception:
        # 키·한도 오류는 HTTP 200 에 XML 로 오기도 한다.
        found = re.search(rb"<(?:returnReasonCode|resultCode)>\s*(\d{1,4})\s*<", body)
        return (str(int(found.group(1))) if found else None), None, 0
    rows, total = None, 0
    try:
        items = data["body"].get("items") or {}
        rows = items.get("item") or [] if isinstance(items, dict) else items
        rows = [rows] if isinstance(rows, dict) else rows
        total = int(data["body"]["totalCount"])
        if total < 0 or not isinstance(rows, list):
            raise ValueError
        return code, rows, total
    except Exception:
        return code, rows if code == "3" else None, total


def _number(value):
    """빈 칸과 '-' 는 None. 읽을 수 없거나 유한하지 않으면 ValueError."""
    text = str("" if value is None else value).replace(",", "").strip()
    if text in ("", "-"):
        return None
    number = float(text)
    if not math.isfinite(number):
        raise ValueError
    return number


def _day_frame(rows: list, day: date) -> Optional[pd.DataFrame]:
    """포털 행을 저장 스키마로 옮긴다. 날짜·필드·시장·값이 하나라도 틀리면 None(그날 거절)."""
    try:
        if any(str(row["basDt"]) != f"{day:%Y%m%d}" for row in rows):
            return None
        codes = [str(row["srtnCd"]).strip() for row in rows]
        frame = pd.DataFrame({
            "Code": [c[1:] if len(c) == 7 and c[0] == "A" else c for c in codes],
            "Name": [str(row["itmsNm"]).strip() or None for row in rows],
            "Market": [str(row["mrktCtg"]).strip() for row in rows],
            "Date": pd.Timestamp(day),
            **{column: pd.Series([_number(row[field]) for row in rows], dtype="float64")
               for column, field in _FIELDS.items()},
        })
        frame["MarketId"] = frame["Market"].map(_MARKET_ID)
        # 한 열이 넓게 비면 저장값(잠정)이 그대로 남은 채 확정으로 표시된다.
        if (frame[list(_FIELDS)].isna().mean() * 100 > COUNT_TOLERANCE_PCT).any():
            return None
        return validate_official(frame, day.year)
    except Exception:
        return None


def _day(client: _Client, day: date) -> Optional[pd.DataFrame]:
    """하루 전체. 0건이면 None. 받는 사이 전체 건수가 바뀌거나 행이 모자라면 그날을 거절한다."""
    rows, total = client.page(day, 1)
    if not rows and total == 0:
        return None
    for page in range(2, min(math.ceil(total / PAGE_ROWS), MAX_PAGES) + 1):
        more, again = client.page(day, page)
        if again != total:
            raise _Refused("kr_official_invalid")
        rows = rows + more
    frame = _day_frame(rows, day) if len(rows) == total else None
    if frame is None:
        raise _Refused("kr_official_invalid")
    return frame


def _usual_counts(stored: pd.DataFrame, day: date) -> dict:
    """저장본에서 그날 가까운 거래일들의 시장별 종목 수(중앙값)."""
    counts = {market: kr_db.coverage_baseline(kr_db.session_counts(rows), day)
              for market, rows in stored.groupby("Market")}
    return {market: count for market, count in counts.items() if count}


def _count_is_usual(frame: pd.DataFrame, usual: dict) -> bool:
    now = frame["Market"].value_counts().to_dict()
    return bool(usual) and all(
        abs(now.get(market, 0) - usual.get(market, 0)) * 100 <= usual.get(market, 0) * COUNT_TOLERANCE_PCT
        for market in usual.keys() | now.keys())


def _is_complete(frame: pd.DataFrame, previous: Optional[pd.DataFrame], stored: pd.DataFrame,
                 day: date) -> bool:
    """덜 게시된 날이 아닌가. 직전에 받은 날만 보면 조금씩 줄어드는 응답이 이어져 통과하므로
    저장본의 이웃 날과도 비교하고, 그날 저장본에서 거래된 종목이 공식에 빠졌는지도 본다."""
    usual = _usual_counts(stored, day)
    if not _count_is_usual(frame, usual):
        return False
    if previous is not None and not _count_is_usual(frame, previous["Market"].value_counts().to_dict()):
        return False
    traded = stored[stored["Date"].eq(pd.Timestamp(day)) & pd.to_numeric(stored["Volume"], errors="coerce").gt(0)]
    missing = traded.loc[~traded["Code"].astype(str).isin(frame["Code"]), "Market"].value_counts()
    return all(count * 100 <= usual.get(market, 0) * MISSING_TRADED_PCT for market, count in missing.items())


def fetch_official_days(year: int, *, days, stored: pd.DataFrame, confirmed=None, limits=FULL_LIMITS,
                        request_get=None) -> pd.DataFrame:
    """days(오름차순)를 하루씩 받아, 앞에서부터 거래일이 빠짐없이 이어진 만큼만 돌려준다.

    중간에 멈추면 이유를 attrs["stopped"] 에 고정 코드로 남긴다. 그 앞까지는 온전한 날들이다.
    한 날도 못 받았으면 그 코드로 실패하고, 모두 게시 전이면 OfficialAbsent.
    confirmed(이미 확정된 경계)까지의 거래일이 0건이면 원천이 이상한 것이다(게시 전일 수 없다).
    """
    key = config.DATA_GO_KR_SERVICE_KEY.strip()
    if not key:
        raise OfficialKeyAbsent()
    client = _Client(key, request_get or requests.get, *limits)
    frames, waiting, stopped = [], False, None
    for day in days:
        try:
            frame = _day(client, day)
            if frame is None:
                if krx_calendar.session_status(day)[0] == "closed":
                    continue                                 # 휴장일 확인용으로 물은 날(drop_dates)
                if confirmed is not None and pd.Timestamp(day) <= confirmed:
                    raise _Refused("kr_official_gap")
                waiting = True
                continue
            if waiting:                                      # 뒤 날짜는 있는데 앞 거래일이 비었다
                raise _Refused("kr_official_gap")
            if not _is_complete(frame, frames[-1] if frames else None, stored, day):
                raise _Refused("kr_official_invalid")
            frames.append(frame)
        except _Refused as refused:
            stopped = refused.code
        if stopped:
            logger.error("kr_official_failed", extra={
                "failure_code": stopped, "public_metrics": {"kr_date": day.isoformat()}})
            break
    if not frames:
        if stopped:
            raise KrCollectionError(stopped)
        raise OfficialAbsent()
    official = pd.concat(frames, ignore_index=True)
    if stopped:
        official.attrs["stopped"] = stopped
    return official


def _days_to_ask(year: int, floor, through, *, full: bool, drops=(), keys=()) -> list:
    """원천에 물을 날짜. 자동(full=False)은 최근 확정분 며칠과 경계 뒤, 수동은 하한부터 전부."""
    first = max(pd.Timestamp(year, 1, 1), pd.Timestamp(floor))
    last = min(date(year, 12, 31), _today())
    if full:
        # 상장 전 행은 '그 종목이 공식에 처음 나타난 날' 이 근거라 연초부터 봐야 성립한다.
        start = pd.Timestamp(year, 1, 1) if keys else min([first, *drops])
        return sorted({*krx_calendar.trading_days(start.date(), last), *(d.date() for d in drops)})
    if through is None:
        return krx_calendar.trading_days(first.date(), last)[:AUTO_PENDING_SESSIONS]
    recheck = krx_calendar.trading_days(first.date(), through.date())[-AUTO_RECHECK_SESSIONS:]
    after = max(first, through + pd.Timedelta(days=1))
    return recheck + krx_calendar.trading_days(after.date(), last)[:AUTO_PENDING_SESSIONS]


def _confirmed_through(year: int, through, official: pd.DataFrame, settle_from):
    """새 확정 경계. 기존 경계 다음 거래일부터 빠짐없이 이어진 날까지만 나아간다.

    수동 실행이 경계보다 한참 뒤에서 시작하면 그 사이가 비므로 경계는 그대로다. 삭제 근거를
    보려고 하한보다 앞까지 받은 날(drop_dates·drop_keys)은 정정하지 않았으므로 세지 않는다.
    """
    first = (through + pd.Timedelta(days=1) if through is not None
             else max(pd.Timestamp(year, 1, 1), pd.Timestamp(config.KR_OFFICIAL_SETTLE_FROM)))
    have = set(official.loc[official["Date"] >= pd.Timestamp(settle_from), "Date"])
    if not have:
        return through
    for day in krx_calendar.trading_days(first.date(), max(have).date()):
        if pd.Timestamp(day) not in have:
            break
        through = pd.Timestamp(day)
    return through


def without_confirmed_dates(frame: pd.DataFrame) -> pd.DataFrame:
    """공식으로 확정된 날짜의 행을 뺀다 — yfinance 백필이 확정분을 덮지 않게.

    자동 정정은 최근 며칠만 다시 보므로, 오래된 확정일을 덮으면 되돌릴 실행이 없다.
    """
    dates = pd.to_datetime(frame["Date"])
    confirmed = pd.Series(False, index=frame.index)
    for year in dates.dt.year.unique():
        through = official_through(int(year))
        if through is not None:
            confirmed |= dates.dt.year.eq(year) & dates.le(through) & dates.ge(
                pd.Timestamp(config.KR_OFFICIAL_SETTLE_FROM))
    if confirmed.any():
        logger.warning("kr_official_dates_kept", extra={"public_metrics": {
            "kr_dates": int(dates[confirmed].nunique())}})
    return frame[~confirmed]


def validate_official(frame: pd.DataFrame, year: int) -> pd.DataFrame:
    """공식 프레임의 형식·연도·키·값 범위를 확인하고 저장 스키마로 맞춘다."""
    try:
        if frame.empty or frame.columns.has_duplicates or not _REQUIRED.issubset(frame.columns):
            raise ValueError
        work = frame.copy()
        work["Code"] = work["Code"].astype(str)
        if not work["Code"].str.fullmatch(r"[0-9A-Z]{6}").all():
            raise ValueError
        dates = pd.to_datetime(work["Date"], errors="coerce")
        if dates.isna().any() or not dates.dt.year.eq(year).all():
            raise ValueError
        work["Date"] = dates.dt.normalize()
        if work.duplicated(["Code", "Date"]).any():
            raise ValueError
        if not work["MarketId"].isin(["STK", "KSQ", "KNX"]).all():
            raise ValueError
        for column in _NON_NEGATIVE:
            values = pd.to_numeric(work[column], errors="coerce")
            present = values.dropna()
            if not present.map(math.isfinite).all() or (present < 0).any():
                raise ValueError
            work[column] = values
        if work["Close"].isna().any():
            raise ValueError
        if (work["Volume"].gt(0) & work["High"].lt(work["Low"])).any():
            raise ValueError
        return _normalize_schema(work)
    except Exception:
        raise KrCollectionError("kr_official_invalid") from None


def _same(a: pd.Series, b: pd.Series) -> pd.Series:
    both_missing = a.isna() & b.isna()
    an, bn = pd.to_numeric(a, errors="coerce"), pd.to_numeric(b, errors="coerce")
    numeric = an.notna() & bn.notna()
    equal_number = numeric & (an == bn)
    equal_text = ~numeric & a.notna() & b.notna() & (a.astype(str) == b.astype(str))
    return (both_missing | equal_number | equal_text).fillna(False).astype(bool)


def plan_settlement(stored: pd.DataFrame, official: pd.DataFrame, *, settle_from):
    """공식 제공 날짜(하한 이후)의 저장본을 열별 정책대로 만든 행과 비교해, 달라지는 행만 돌려준다.

    반환: (쓸 행, 보고 dict). 하한 이전 날짜와 공식이 제공하지 않은 날짜는 대상이 아니다.
    공식에 없는 우리 쪽 종목 행은 지우지 않는다(순위 재계산엔 참여한다).
    """
    floor = pd.Timestamp(settle_from)
    report = {"official_through": None, "dates": 0, "rows_added": 0, "rows_replaced": 0,
              "fields": {}, "changed_dates": []}
    empty = official.iloc[0:0].reindex(columns=kr_db.SCHEMA_COLS)
    if official.empty:
        return empty, report
    report["official_through"] = pd.Timestamp(official["Date"].max())
    window = official[official["Date"] >= floor]
    if window.empty:
        return empty, report
    report["dates"] = int(window["Date"].nunique())

    mine = stored.reindex(columns=kr_db.SCHEMA_COLS).copy()
    if not mine.empty:
        mine["Date"] = pd.to_datetime(mine["Date"])
        mine["Code"] = mine["Code"].astype(str)
    mine = mine[mine["Date"].isin(set(window["Date"]))]

    joined = window.merge(mine, on=["Code", "Date"], how="left", suffixes=("", "_s"))
    _require_plausible(joined)
    target = pd.DataFrame({"Code": joined["Code"], "Date": joined["Date"]})
    for column in MEASURED:
        target[column] = joined[column].where(joined[column].notna(), joined[f"{column}_s"])
    for column in FILL_ONLY:
        target[column] = joined[f"{column}_s"].where(joined[f"{column}_s"].notna(), joined[column])
    target["Market"] = joined["Market_s"].where(joined["Market_s"].notna(),
                                                target["MarketId"].map(_MARKET_BY_ID))
    sign = np.sign(pd.to_numeric(target["Changes"], errors="coerce"))
    stored_code = joined["ChangeCode_s"].astype("string")
    consistent = stored_code.notna() & stored_code.map(_DIRECTION).eq(sign).fillna(False).astype(bool)
    target["ChangeCode"] = stored_code.where(consistent, sign.map(_BASE_CODE)).astype("object")

    # 공식에 없는 우리 종목 행도 그날 순위 계산에 넣는다(값은 그대로).
    keys = window[["Code", "Date"]].assign(_official=True)
    extra = mine.merge(keys, on=["Code", "Date"], how="left")
    extra = extra[extra["_official"].isna()].drop(columns="_official")
    columns = [c for c in kr_db.SCHEMA_COLS if c != "Rank"]          # 순위는 아래에서 매긴다
    parts = [target.reindex(columns=columns)] + ([extra[columns]] if not extra.empty else [])
    day_rows = pd.concat(parts, ignore_index=True)
    marcap = pd.to_numeric(day_rows["Marcap"], errors="coerce")
    day_rows["Rank"] = (marcap.groupby([day_rows["Date"], day_rows["Market"]])
                        .rank(ascending=False, method="min").astype("Int64"))
    day_rows = day_rows[kr_db.SCHEMA_COLS]

    compared = day_rows.merge(mine, on=["Code", "Date"], how="left", suffixes=("", "_s"),
                              indicator=True)
    # 저장 계층(kr_db._merge_year)은 들어오는 값이 비었으면(시총·주식수·순위는 0 도) 기존
    # 값을 남긴다. 비교도 "실제로 저장될 값" 으로 해야 멱등이다 — 시총이 없어 순위를 못
    # 매기는 종목(실측 0132G0)이 매 실행 다시 쓰이던 것을 막는다.
    for column in _MERGE_PRESERVED:
        kept = compared[column].isna()
        if column in _ZERO_PRESERVED:
            kept |= pd.to_numeric(compared[column], errors="coerce").eq(0)
        compared[column] = compared[column].where(~kept.fillna(False), compared[f"{column}_s"])
    added = compared["_merge"].eq("left_only")
    changed = pd.Series(False, index=compared.index)
    for column in _COMPARE:
        differs = ~_same(compared[column], compared[f"{column}_s"]) & ~added
        report["fields"][column] = int(differs.sum())
        changed |= differs
    write = compared.loc[added | changed, kr_db.SCHEMA_COLS].reset_index(drop=True)
    report["rows_added"] = int(added.sum())
    report["rows_replaced"] = int((changed & ~added).sum())
    report["changed_dates"] = sorted({d.date().isoformat() for d in write["Date"]})
    return write, report


def _require_plausible(joined: pd.DataFrame) -> None:
    """공식 종가가 저장 종가와 5% 넘게 다른 행이 한 날짜의 20% 를 넘으면 정정하지 않는다.

    정상적인 정정(잠정→공식, 조정가→원가)은 날짜마다 몇 %에 그친다. 그보다 훨씬 넓게 바뀌면
    외부 원천의 오염·형식 변경을 의심해 저장본을 지키고 typed 실패로 드러낸다.
    """
    stored = pd.to_numeric(joined["Close_s"], errors="coerce")
    official = pd.to_numeric(joined["Close"], errors="coerce")
    both = stored.gt(0) & official.notna()
    if not both.any():
        return
    shifted = ((official / stored - 1).abs() * 100 >= CLOSE_SHIFT_PCT) & both
    per_day = shifted.groupby(joined["Date"]).sum() * 100 / both.groupby(joined["Date"]).sum()
    worst = per_day[per_day > MAX_SHIFTED_SHARE_PCT]
    if not worst.empty:
        logger.error("kr_official_failed", extra={"public_metrics": {
            "kr_date": worst.index[0].date().isoformat(), "kr_ratio_pct": float(worst.iloc[0])}})
        raise KrCollectionError("kr_official_invalid")


def _iso(day) -> Optional[str]:
    return None if day is None else day.date().isoformat()


def _metadata(previous: dict, report: dict) -> dict:
    """parquet 스키마 메타데이터 — 공식 확정 경계와 최근 정정 기록(열은 그대로)."""
    log = []
    raw = previous.get(META_LOG)
    if raw:
        try:
            log = json.loads(raw.decode("utf-8"))
        except Exception:
            log = []
    if report["rows_added"] or report["rows_replaced"] or report.get("rows_dropped"):
        log.append({
            "at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "official_through": _iso(report["official_through"]),
            "rows_added": report["rows_added"], "rows_replaced": report["rows_replaced"],
            "first_date": report["changed_dates"][0] if report["changed_dates"] else None,
            "last_date": report["changed_dates"][-1] if report["changed_dates"] else None,
            "fields": {k: v for k, v in report["fields"].items() if v},
            **({"rows_dropped": report["rows_dropped"], "dropped_dates": report["dropped_dates"],
                "dropped_keys": report.get("dropped_keys", [])}
               if report.get("rows_dropped") else {}),
        })
    through = _iso(report["official_through"])
    return {**({META_THROUGH: through.encode()} if through else {}),
            META_SOURCE: SOURCE_NAME.encode(),
            META_LOG: json.dumps(log[-SETTLEMENT_LOG_LIMIT:], ensure_ascii=True).encode()}


def official_through(year: int) -> Optional[pd.Timestamp]:
    """저장본 메타데이터의 공식 확정 경계. 기록이 없으면 None."""
    value = kr_db.file_metadata(year).get(META_THROUGH)
    try:
        return pd.Timestamp(value.decode()) if value else None
    except Exception:
        return None


CLOSED_COPY_MIN_PCT = 99.0          # 휴장일 행을 직전 거래일 종가 복사로 볼 최소 일치율


def verify_closed_sessions(stored: pd.DataFrame, official: pd.DataFrame, dates) -> list:
    """삭제하려는 날짜가 정말 '휴장일에 직전 거래일을 복사한 행' 인지 확인한다.

    모두 만족해야 한다(하나라도 어긋나면 kr_closed_session_unverified, 아무것도 안 씀):
      - KRX 달력(data.krx_calendar, holidays XKRX — 수집기와 같은 출처)이 휴장으로 판정
      - 공식 원천에 그 날짜를 직접 물어 0건이고, 그 **뒤** 거래일은 게시돼 있음(게시 지연과 구분).
        settle_year 가 그 날짜를 물을 날에 넣고, 받기는 순서대로 멈추므로 뒤 날짜가 있으면 이미 물은 것이다
      - 저장본에 그 날짜 행이 있고, 직전 저장 거래일과 공통 종목 종가가 99% 이상 같음
    공식에 없다는 이유만으로는 지우지 않는다. 반환: 날짜별 근거.
    """
    drops = sorted({pd.Timestamp(d).normalize() for d in dates})
    through = pd.Timestamp(official["Date"].max()) if not official.empty else None
    sessions = sorted(set(stored["Date"]) - set(drops))
    evidence = []
    for day in drops:
        status, reason = krx_calendar.session_status(day.date())
        rows = stored[stored["Date"] == day]
        previous = [d for d in sessions if d < day]
        if (status != "closed" or rows.empty or through is None or day >= through
                or official["Date"].eq(day).any() or not previous):
            raise KrCollectionError("kr_closed_session_unverified")
        prev_day = previous[-1]
        pair = rows[["Code", "Close", "Volume"]].merge(
            stored.loc[stored["Date"] == prev_day, ["Code", "Close", "Volume"]], on="Code",
            suffixes=("", "_prev"))
        close_pct = float(_same(pair["Close"], pair["Close_prev"]).mean() * 100) if len(pair) else 0.0
        volume_pct = float(_same(pair["Volume"], pair["Volume_prev"]).mean() * 100) if len(pair) else 0.0
        if len(pair) < 0.9 * len(rows) or close_pct < CLOSED_COPY_MIN_PCT:
            raise KrCollectionError("kr_closed_session_unverified")
        evidence.append({"date": day.date().isoformat(), "calendar": reason, "rows": int(len(rows)),
                         "previous_session": prev_day.date().isoformat(),
                         "close_match_pct": round(close_pct, 2), "volume_match_pct": round(volume_pct, 2)})
    return evidence


def verify_prelisting_keys(stored: pd.DataFrame, official: pd.DataFrame, keys) -> list:
    """명시한 (종목, 날짜) 행이 '상장 전에 들어간 무거래 행' 인지 확인한다(일반 규칙 아님).

    모두 만족해야 한다(하나라도 어긋나면 kr_prelisting_row_unverified, 아무것도 안 씀):
      - 저장본에 그 키가 정확히 1행 있고 거래량이 0(또는 비어 있음)
      - 공식이 그 날짜를 게시했는데(다른 종목 행 있음) 그 종목 행은 없음
      - 그 종목이 공식에 그 날짜 **이후** 처음 나타남. 연초부터 빠짐없이 받아야 성립한다(_days_to_ask)
    상장일 자체의 근거(KIND 상장법인 목록 등)는 실행 보고서에 남긴다. 반환: 키별 근거.
    """
    evidence = []
    for code, day in sorted({(str(c), pd.Timestamp(d).normalize()) for c, d in keys}):
        rows = stored[(stored["Code"].astype(str) == code) & (stored["Date"] == day)]
        listed = official.loc[official["Code"].astype(str) == code, "Date"]
        volume = pd.to_numeric(rows["Volume"], errors="coerce") if len(rows) == 1 else None
        if (len(rows) != 1 or not (volume.isna() | volume.eq(0)).all()
                or not official["Date"].eq(day).any() or listed.empty or listed.min() <= day):
            raise KrCollectionError("kr_prelisting_row_unverified")
        evidence.append({"code": code, "date": day.date().isoformat(),
                         "official_first_date": listed.min().date().isoformat(),
                         "stored_volume": None if volume.isna().all() else float(volume.iloc[0])})
    return evidence


def reconcile(final: pd.DataFrame, official: pd.DataFrame, *, settle_from) -> dict:
    """정정 결과와 공식 파일의 날짜·종목 집합까지 대조한다(공통 행 OHLCV 비교만으로 끝내지 않는다).

    대상 범위 = 하한 ~ 공식 확정 경계. 범위 밖(경계 이후 잠정 날짜)은 세지 않는다.
    """
    keys = ["Code", "Date"]
    values = ["Open", "High", "Low", "Close", "Volume"]
    floor = pd.Timestamp(settle_from)
    through = pd.Timestamp(official["Date"].max())
    window = official[official["Date"] >= floor]
    mine = final[(final["Date"] >= floor) & (final["Date"] <= through)]
    joined = window[keys + values].merge(mine[keys + values], on=keys, how="outer",
                                         suffixes=("_o", ""), indicator=True)
    both = joined[joined["_merge"] == "both"]
    ordered = final.sort_values(["Date", "Code"], kind="mergesort").index.equals(final.index)
    return {
        "official_through": through.date().isoformat(),
        "missing_dates": sorted(d.date().isoformat() for d in set(window["Date"]) - set(mine["Date"])),
        "extra_dates": sorted(d.date().isoformat() for d in set(mine["Date"]) - set(window["Date"])),
        "missing_rows": int((joined["_merge"] == "left_only").sum()),
        "extra_rows": int((joined["_merge"] == "right_only").sum()),
        "duplicate_keys": int(final.duplicated(keys).sum()),
        "sorted_by_date_code": bool(ordered),
        "ohlcv_mismatch": {c: int((~_same(both[f"{c}_o"], both[c])).sum()) for c in values},
        "final_rows": int(len(final)),
    }


def settle_year(year: int, *, settle_from, official: Optional[pd.DataFrame] = None,
                fetch=None, apply: bool = True, full: bool = True, max_seconds=None,
                drop_dates=(), drop_keys=()) -> dict:
    """저장본 한 연도를 공식값으로 정정한다. 공식이 아직 게시한 날이 없으면 아무것도 쓰지 않는다.

    full=False(자동 경로)는 최근 확정분 며칠과 경계 뒤만, True(수동)는 하한부터 전부 묻는다.
    max_seconds 는 받기 시간 상한을 줄인다(자동 경로가 두 연도를 정정할 때 나눠 쓴다).
    받다가 멈추면 그 앞까지 정정하고 report["stopped"] 에 코드를 남긴다 — 호출자가 실패로 알린다.
    `config.KR_OFFICIAL_MIN_YEAR` 이전 연도는 건드리지 않는다. 마감 연도(올해가 아닌 해)는
    바뀐 행이 있을 때만 쓴다 — 메타데이터만 바꾸려고 파일을 다시 쓰면 바이트가 달라진다.
    apply=False 는 계획만 한다: 받기·검증·휴장일 확인·정정 계획·대량 변경 방어·종목 범위
    게이트를 운영 쓰기와 **같은 경로**(kr_db.preview_year)로 거친 뒤 파일은 쓰지 않는다.
    drop_dates 는 verify_closed_sessions 를 통과한 날짜만, 정정과 **한 번의 원자 쓰기**로 지운다.
    drop_keys 는 verify_prelisting_keys 를 통과한 (종목, 날짜) 만 같은 쓰기로 지운다.
    """
    if year < config.KR_OFFICIAL_MIN_YEAR:
        return {"year": year, "absent": False, "written": False, "skipped": "closed_year"}
    stored = kr_db.load_year(year, strict=True)
    through = official_through(year)
    drops = sorted({pd.Timestamp(d).normalize() for d in drop_dates})
    keys = sorted({(str(c), pd.Timestamp(d).normalize()) for c, d in drop_keys})
    if official is None:
        fetch = fetch or fetch_official_days         # 호출 시점에 찾는다(대역 주입이 먹도록)
        days = _days_to_ask(year, settle_from, through, full=full, drops=drops, keys=keys)
        calls, seconds = FULL_LIMITS if full else AUTO_LIMITS
        try:
            official = fetch(year, days=days, stored=stored, confirmed=through,
                             limits=(calls, seconds if max_seconds is None else max_seconds))
        except OfficialAbsent as absent:
            key_absent = isinstance(absent, OfficialKeyAbsent)
            logger.warning("kr_official_key_absent" if key_absent else "kr_official_absent")
            return {"year": year, "absent": True, "written": False, "key_absent": key_absent}
    stopped = official.attrs.get("stopped")
    evidence = verify_closed_sessions(stored, official, drops) if drops else []
    key_evidence = verify_prelisting_keys(stored, official, keys) if keys else []
    pairs = pd.Series(list(zip(stored["Code"].astype(str), stored["Date"])), index=stored.index)
    dropped = stored["Date"].isin(drops) | pairs.isin(set(keys))
    rows, report = plan_settlement(stored[~dropped], official, settle_from=settle_from)
    report.update({"year": year, "absent": False, "written": False, "applied": apply, "stopped": stopped,
                   "rows_dropped": int(dropped.sum()),
                   "dropped_dates": [d.date().isoformat() for d in drops],
                   "closed_sessions": evidence, "prelisting_keys": key_evidence,
                   "dropped_keys": [f"{c}:{d.date().isoformat()}" for c, d in keys],
                   "rows_before": int(len(stored))})
    if official.empty:
        return report
    # 대조도 받은 구간 안에서만 한다 — 묻지 않은 날을 '초과 날짜' 로 세지 않게.
    compare_from = max(pd.Timestamp(settle_from), official["Date"].min())
    report["official_through"] = _confirmed_through(year, through, official, settle_from)
    open_year = year >= datetime.now(timezone.utc).year
    target = rows if not rows.empty else stored.iloc[0:0]
    metrics = {"kr_official_through": _iso(report["official_through"]),
               "kr_dates": report["dates"], "kr_rows_added": report["rows_added"],
               "kr_rows_replaced": report["rows_replaced"], "kr_rows_dropped": report["rows_dropped"],
               "kr_source": "official_datago"}
    if not apply:
        final = kr_db.preview_year(target, year, drop_dates=drops, drop_keys=keys)
        report["reconcile"] = reconcile(final, official, settle_from=compare_from)
        logger.info("kr_official_planned", extra={"public_metrics": {
            **metrics, "kr_final_rows": report["reconcile"]["final_rows"]}})
        return report
    if not rows.empty or drops or keys or (open_year and through != report["official_through"]):
        # 쓸 행이 없어도 경계가 앞으로 갔으면 메타데이터만 갱신한다(같은 데이터를 다시 쓰는 비용).
        kr_db.save_year(target, year, file_metadata=_metadata(kr_db.file_metadata(year), report),
                        drop_dates=drops, drop_keys=keys)
        report["written"] = True
    if drops or keys:
        logger.warning("kr_closed_sessions_dropped", extra={"public_metrics": {
            "kr_rows_dropped": report["rows_dropped"]}})
    report["reconcile"] = reconcile(kr_db.load_year(year, strict=True), official, settle_from=compare_from)
    logger.info("kr_official_settled", extra={"public_metrics": {
        **metrics, "kr_final_rows": report["reconcile"]["final_rows"]}})
    return report


def provisional_sessions(year: int, *, settle_from, through=None) -> int:
    """하한 이후 저장 거래일 중 공식 확정 경계 뒤에 남은(=아직 잠정인) 거래일 수.

    하한 이전은 이 정책의 대상이 아니라 세지 않는다(첫 배포 때 과거 이력이 '지연'으로
    잡히지 않게). through 는 이번 실행이 확인한 경계 — 마감 연도는 값이 모두 같으면 파일을 다시
    쓰지 않아 메타데이터의 경계가 뒤처져 있을 수 있다. 없으면 메타데이터를 본다.
    """
    counts = kr_db.session_counts(kr_db.load_year(year, strict=True))
    dates = counts.index[counts.index >= pd.Timestamp(settle_from)]
    through = through if through is not None else official_through(year)
    return int(len(dates) if through is None else (dates > through).sum())
