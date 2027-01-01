"""
data/kr_official.py — KR 잠정 일봉을 공식 일봉으로 정정한다 (2026-10-10).

배경
  kr-daily 의 1순위 원천(FDR 캐시 `fdr_krx_data_cache/listing/krx/{날짜}.csv`)은 원천 일자의
  마감 후 최종 제공본을 받지만, 그 최종본이 KRX 공식 일봉과 다른 날이 많다 — 2026년
  실측(공통 키 530,200행)에서 종가 11만 행·거래량 11만 행이 공식값과 달랐고, 거래량은
  다른 경우 100% 우리 쪽이 적었다(9~10월 종가 35~55%·거래량 52~54% 불일치).
  `FinanceData/marcap` 연도 파일과 yfinance 원시가는 서로 독립인데 종가·거래량이
  정확히 일치했다(대형주 표본 38/42, 10-01 폴백 234/234) — 이것을 공식값으로 쓴다.
  marcap 은 원천 일자 뒤 약 하루~이틀 늦게 게시되므로 당일 수집 원천으로는 못 쓴다.

예비 원천 (2026-12-30)
  marcap 이 12-11~12-28 동안 404 로 사라져 정정이 멈춘 적이 있다. 1순위는 그대로 marcap 이고, 아래
  두 경우에만 공공데이터포털의 금융위원회_주식시세정보(공공누리 1유형, 출처표시)로 확정 경계 **다음
  날부터** 채운다: marcap 이 404 이거나, 받았지만 저장된 최신 거래일(연도를 가리지 않는다)보다
  3거래일 넘게 뒤처졌을 때.
  - marcap 이 검증에서 거절되면(오염 의심) 넘어가지 않고 실패로 드러낸다. 네트워크 장애도 같다 —
    대개 다음 실행에 풀리고, marcap 이 어디까지 왔는지 모르는 채로 원천을 바꿀 이유가 없다.
  - 인증키가 없으면 예비는 없는 것과 같다(예비를 만들기 전 동작 그대로).
  - 포털은 이미 확정된 날을 다시 묻지 않는다. marcap 이 돌아와 그 날까지 오면 marcap 값이 이긴다.
    그래서 두 원천이 값을 번갈아 덮어쓰지 않는다. 대신 이미 확정된 행은 잠정 수집이 덮지 못하게
    지키고(without_confirmed), 경계는 실제로 대조한 날이 이어진 데까지만 올린다.
  - 휴장일과 미게시일이 똑같이 0건이라 KRX 달력으로 가르고, 빠짐없이 이어진 날까지만 받는다.
  - 인증키가 요청 주소에 들어간다. 주소·예외 원문·응답 본문은 로그에도 예외 연쇄에도 싣지 않는다.

정책
  - 당일 데이터는 기존 원천으로 **잠정** 수집한다(시각·하류 일정 그대로).
  - 게시 직전마다 marcap 이 **실제로 제공한 날짜**를 읽어, 그 날짜의 측정값(OHLCV·거래대금·
    전일대비·등락률·시총·상장주식수)을 공식값으로 바꾸고 빠진 종목·날짜를 복구한다. 분류·파생
    열(Market·ChangeCode·Rank)은 marcap 과 정의가 달라 크롤러 정의로 다시 만든다(MEASURED 주석).
    지연을 고정 일수로 가정하지 않는다.
  - 하한 `config.KR_OFFICIAL_SETTLE_FROM` 이전 날짜는 건드리지 않는다 — 그 이전 이력의
    일괄 정정은 별도 승인을 받아 `--mode kr-settle --start-date` 로 실행한다.
  - 같은 입력이면 두 번째 실행에서 쓰기가 0건이다(멱등). 공식이 비운 측정값은 기존 값을 둔다.
  - 잠정 수집이 공식 날짜를 건드려도 같은 실행의 정정이 게시 전에 되돌린다.
  - 공식 확정 경계와 최근 정정 이력은 parquet 스키마 메타데이터에 남긴다(열 무변경 —
    서비스 계정은 Drive 에 새 파일을 못 만든다). 하류는 `kr_official_through` 이후를 잠정으로 본다.
"""
import io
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
import pyarrow.parquet as pq
import requests

import config
from data import kr_db, krx_calendar
from data.kr_collector import KrCollectionError, _normalize_schema

logger = logging.getLogger(__name__)

OFFICIAL_URL = ("https://raw.githubusercontent.com/FinanceData/marcap/"
                "master/data/marcap-{year}.parquet")
OFFICIAL_MAX_BYTES = 128 * 1024 * 1024
OFFICIAL_MAX_ROWS = 2_000_000      # 한 해 약 70만 행 — 압축을 푼 뒤 커지는 파일은 읽기 전에 거절
# 예비 원천(공공데이터포털) — 하루치씩 받는다.
PORTAL_URL = "https://apis.data.go.kr/1160100/GetStockSecuritiesInfoService_V3/getStockPriceInfo_V3"
FALLBACK_AFTER_SESSIONS = 3         # marcap 이 최신 거래일보다 이만큼 넘게 뒤처지면 예비로 채운다
# 아래 셋은 한 실행의 합계다(두 연도를 정정해도 나눠 쓴다) — 정정이 당일 게시 앞에서 돈다.
PORTAL_MAX_SESSIONS = 30            # 묻는 거래일 상한. 밀렸으면 오래된 날부터 나눠 받는다
PORTAL_MAX_CALLS = 200
PORTAL_MAX_SECONDS = 480
PAGE_ROWS, MAX_PAGES = 1000, 10     # 하루 약 2,900행 = 3쪽
MAX_BODY_BYTES = 8 * 1024 * 1024
RETRY_WAITS = (3, 10)               # 일시 오류·초당 제한(23) 뒤 기다리는 초 = 한 쪽을 최대 3번
CALL_GAP_SECONDS = 0.1
# 하루 종목 수가 이웃 날과 시장별로 이만큼 넘게 다르면 받지 않는다(2026 실측 최대 1.9%, KONEX).
COUNT_TOLERANCE_PCT = 5.0
# 저장본에 거래가 있는데 공식에 없거나 거래량이 빈 종목이 시장별로 이만큼 넘으면 덜 게시된 날로 본다.
# 2026-12 실측 16일은 빠진 종목 0건. 한도 안에서 빠진 행은 잠정값으로 남고 로그에 건수를 남긴다.
MISSING_TRADED_PCT = 1.0
# 외부 원천이 저장본을 대량으로 바꾸려 하면 정정하지 않는다. 2026 일괄 정정 실측의 날짜별 최대
# 비율은 3.4%(1월, 조정가→원가) — 그 몇 배인 20% 를 넘는 날이 하나라도 있으면 원천 이상으로 본다.
CLOSE_SHIFT_PCT = 5.0
MAX_SHIFTED_SHARE_PCT = 20.0
STALE_AFTER_SESSIONS = 10          # 공식 확정이 우리 최신일보다 거래일 10개 넘게 뒤처지면 알린다
SETTLEMENT_LOG_LIMIT = 30          # parquet 메타데이터에 남기는 최근 정정 기록 수

META_THROUGH, META_SOURCE = kr_db.META_THROUGH, kr_db.META_SOURCE
META_LOG = b"kr_settlement_log"
SOURCE_NAME = "FinanceData/marcap"
PORTAL_SOURCE_NAME = "data.go.kr/GetStockSecuritiesInfoService_V3"

_REQUIRED = {"Code", "Date", "Open", "High", "Low", "Close", "Volume", "Amount",
             "Marcap", "Stocks", "MarketId"}
_NON_NEGATIVE = ("Open", "High", "Low", "Close", "Volume", "Amount", "Marcap", "Stocks")
_COMPARE = [c for c in kr_db.SCHEMA_COLS if c not in ("Code", "Date")]

# 열별 정정 정책 — 2026 실데이터 대조(2026-10-10)로 정했다. marcap 은 측정값은 KRX 공식과
# 같지만 분류·파생 열의 **정의가 크롤러와 다르다**. 그 열을 그대로 가져오면 정정된 날과
# 잠정인 날의 기준이 섞이므로, 측정값만 공식으로 바꾸고 나머지는 크롤러 정의로 만든다.
#
# 측정값 — KRX 공식 일봉의 같은 양(등락률도 둘 다 round(전일대비/전일종가*100, 2), 99.9%).
MEASURED = ["Open", "High", "Low", "Close", "Volume", "Amount", "Changes", "ChangesRatio",
            "Marcap", "Stocks"]
# 같은 개념 — 기존 값이 있으면 두고, 비었을 때만 공식으로 채운다(1~3월 yfinance 행의 빈 칸).
FILL_ONLY = ["Name", "Dept", "MarketId"]
# 크롤러 정의로 다시 만드는 열:
#   Market     크롤러는 MarketId → KOSPI/KOSDAQ/KONEX. marcap 은 KOSDAQ GLOBAL 을 따로 둔다.
#   ChangeCode 크롤러(KRX 원천)는 1상승·2하락·3보합·4상한·5하한·0거래없음, marcap 은 1·2·3 뿐.
#              기존 코드의 방향이 공식 전일대비 부호와 맞으면 둔다(상한·하한 보존), 아니면 1/2/3.
#   Rank       크롤러는 **시장 안** 시총 순위, marcap 은 **전 시장 통합** 순위(가격이 같은 날도
#              1.5% 일치). 정정된 시총으로 같은 날·같은 시장 안에서 다시 매긴다.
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
    """그 연도의 공식 파일이 아직 없다(연초). 예비 원천도 게시한 날이 없다. 실패가 아니다."""


class _Refused(Exception):
    """그 날을 받지 않는다. 고정 코드만 든다 — 주소·원문을 담지 않는다."""

    def __init__(self, code: str, *, retry=False):
        self.code, self.retry = code, retry
        super().__init__(code)


class OfficialStale(KrCollectionError):
    """공식 확정이 지나치게 늦다 — 잠정 거래일이 STALE_AFTER_SESSIONS 를 넘었다."""

    def __init__(self):
        super().__init__("kr_official_stale")


def fetch_official_year(year: int, *, request_get=None) -> pd.DataFrame:
    """marcap 연도 파일을 받아 검증·정규화한다. 없으면 OfficialAbsent, 그 밖의 실패는 typed 오류."""
    get = request_get or requests.get
    try:
        with get(OFFICIAL_URL.format(year=year), headers={"User-Agent": "Mozilla/5.0"},
                 timeout=(5, 60), stream=True, allow_redirects=False) as response:
            if response.status_code == 404:
                raise OfficialAbsent()
            if response.status_code != 200:
                raise KrCollectionError("kr_official_unavailable")
            body = bytearray()
            for chunk in response.iter_content(1 << 20):
                body.extend(chunk)
                if len(body) > OFFICIAL_MAX_BYTES:
                    raise KrCollectionError("kr_official_invalid")
    except (OfficialAbsent, KrCollectionError):
        raise
    except Exception:
        raise KrCollectionError("kr_official_unavailable") from None
    if not body:
        raise KrCollectionError("kr_official_unavailable")
    try:
        if pq.ParquetFile(io.BytesIO(bytes(body))).metadata.num_rows > OFFICIAL_MAX_ROWS:
            raise ValueError
        frame = pd.read_parquet(io.BytesIO(bytes(body)))
    except Exception:
        raise KrCollectionError("kr_official_invalid") from None
    return validate_official(frame, year)


def fetch_once():
    """한 실행 안에서 연도 파일을 한 번만 받는 fetch. 실패도 기억했다가 같은 오류를 낸다."""
    seen = {}

    def fetch(year):
        if year not in seen:
            try:
                seen[year] = fetch_official_year(year)
            except (OfficialAbsent, KrCollectionError) as error:
                seen[year] = error
        if isinstance(seen[year], Exception):
            raise seen[year]
        return seen[year]
    return fetch


def _today() -> date:
    return datetime.now(timezone(timedelta(hours=9))).date()


class Budget:
    """한 실행이 포털에 쓸 수 있는 거래일·호출·시간. 정정하는 연도들이 함께 쓴다."""

    def __init__(self):
        self.sessions, self.calls = PORTAL_MAX_SESSIONS, PORTAL_MAX_CALLS
        self._deadline = time.monotonic() + PORTAL_MAX_SECONDS

    def seconds(self) -> float:
        return self._deadline - time.monotonic()

    def wait(self, seconds) -> None:
        """기한 안에 끝날 기다림만 한다."""
        if self.seconds() <= seconds:
            raise _Refused("kr_official_unavailable")
        time.sleep(seconds)


class _Client:
    """호출 수와 시간을 세면서 한 쪽씩 받는다."""

    def __init__(self, key, get, budget):
        self._key = unquote(key) if "%" in key else key     # 포털은 인코딩된 키와 원래 키를 둘 다 준다
        self._get, self._budget = get, budget

    def _receive(self, day, page):
        """(HTTP 상태, 본문) 또는 None. 예외 원문에는 키가 든 주소가 있어 여기서 버린다."""
        params = {"serviceKey": self._key, "resultType": "json", "numOfRows": PAGE_ROWS,
                  "pageNo": page, "basDt": f"{day:%Y%m%d}"}
        left = max(0.1, self._budget.seconds())
        try:
            with self._get(PORTAL_URL, params=params, headers={"User-Agent": "Mozilla/5.0"},
                           timeout=(min(5, left), min(30, left)), stream=True, allow_redirects=False) as response:
                body = bytearray()
                for chunk in response.iter_content(1 << 16):
                    body.extend(chunk)
                    if len(body) > MAX_BODY_BYTES or self._budget.seconds() <= 0:
                        return None
                return response.status_code, bytes(body)
        except Exception:
            return None

    def _once(self, day, page):
        if self._budget.calls <= 0:
            raise _Refused("kr_official_unavailable")
        self._budget.wait(CALL_GAP_SECONDS)
        self._budget.calls -= 1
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
            self._budget.wait(wait)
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


def _missing_traded(frame: pd.DataFrame, stored: pd.DataFrame) -> pd.DataFrame:
    """frame 의 날짜에 저장본에서는 거래됐는데 공식에 없거나 거래량이 0·빈 칸인 행.

    잠정 거래량은 마감 전 누적이라 공식보다 적을 수는 있어도, 거래된 종목이 공식에서 0 일 수는 없다.
    """
    traded = stored.loc[stored["Date"].isin(set(frame["Date"]))
                        & pd.to_numeric(stored["Volume"], errors="coerce").gt(0), ["Code", "Date", "Market"]]
    seen = pd.MultiIndex.from_frame(frame.loc[frame["Volume"].gt(0), ["Code", "Date"]])
    return traded[~pd.MultiIndex.from_arrays([traded["Code"].astype(str), traded["Date"]]).isin(seen)]


def _is_complete(frame: pd.DataFrame, previous: Optional[pd.DataFrame], stored: pd.DataFrame,
                 day: date) -> bool:
    """덜 게시된 날이 아닌가. 직전에 받은 날만 보면 조금씩 줄어드는 응답이 이어져 통과하므로
    저장본의 이웃 날과도 비교하고, 그날 저장본에서 거래된 종목이 공식에도 거래로 있는지 본다."""
    usual = _usual_counts(stored, day)
    if not _count_is_usual(frame, usual):
        return False
    if previous is not None and not _count_is_usual(frame, previous["Market"].value_counts().to_dict()):
        return False
    missing = _missing_traded(frame, stored)["Market"].value_counts()
    return all(count * 100 <= usual.get(market, 0) * MISSING_TRADED_PCT for market, count in missing.items())


def fetch_official_days(days, *, stored: pd.DataFrame, budget: Optional[Budget] = None, request_get=None):
    """예비 원천에서 days(거래일, 오름차순)를 하루씩 받는다. 반환: (프레임 또는 None, 멈춘 이유 코드).

    앞에서부터 거래일이 빠짐없이 이어진 만큼만 돌려준다. 거래일인데 0건이면 아직 게시 전이고,
    그 뒤 날짜가 게시돼 있으면 결손(kr_official_gap)이다. 대량 변경 방어도 날마다 한다 — 나쁜 하루가
    앞의 정상인 날까지 버리게 하지 않는다. budget 의 거래일이 다하면 거기까지만 묻는다(실패가 아니다).
    """
    budget = budget or Budget()
    client = _Client(config.DATA_GO_KR_SERVICE_KEY.strip(), request_get or requests.get, budget)
    frames, waiting, stopped = [], False, None
    for day in days[:budget.sessions]:
        budget.sessions -= 1
        try:
            frame = _day(client, day)
            if frame is None:
                waiting = True
                continue
            if waiting:
                raise _Refused("kr_official_gap")
            if not _is_complete(frame, frames[-1] if frames else None, stored, day):
                raise _Refused("kr_official_invalid")
            _require_plausible(frame.merge(stored[stored["Date"].eq(pd.Timestamp(day))], how="left",
                                           on=["Code", "Date"], suffixes=("", "_s")))
            frames.append(frame)
        except (_Refused, KrCollectionError) as refused:
            stopped = refused.code
        if stopped:
            logger.error("kr_official_failed", extra={
                "failure_code": stopped, "public_metrics": {"kr_date": day.isoformat()}})
            break
    return (pd.concat(frames, ignore_index=True) if frames else None), stopped


def _overdue(day, stored: pd.DataFrame) -> bool:
    """day 뒤로 최신 저장 거래일까지 FALLBACK_AFTER_SESSIONS 를 넘게 지났는가.

    최신 거래일은 모든 연도에서 찾는다. 전년도 파일 안에서만 재면 연말 며칠이 1월 내내 남는다.
    """
    latest = max(stored["Date"].max().date(), kr_db.get_last_date() or date.min)
    later = krx_calendar.trading_days((pd.Timestamp(day) + pd.Timedelta(days=1)).date(), latest)
    return len(later) > FALLBACK_AFTER_SESSIONS


def _days_after_marcap(year: int, stored: pd.DataFrame, marcap: Optional[pd.DataFrame], confirmed, *, settle_from):
    """marcap 이 없거나 오래됐을 때 포털에 물을, 확정 경계 뒤의 거래일. 물을 것이 없으면 빈 목록."""
    if marcap is not None and not marcap.empty:
        # 경계가 아니라 marcap 의 마지막 날로 잰다 — 포털이 경계를 올렸다고 marcap 이 새로워진 것이 아니다.
        if not _overdue(marcap["Date"].max(), stored):
            return []
    first = max(pd.Timestamp(year, 1, 1), pd.Timestamp(settle_from))
    if confirmed is not None:
        first = max(first, confirmed + pd.Timedelta(days=1))
    return krx_calendar.trading_days(first.date(), min(date(year, 12, 31), _today()))


def _marcap_gaps(year: int, previous, stored: pd.DataFrame, marcap: pd.DataFrame, *, settle_from) -> list:
    """marcap 이 건너뛴 거래일(저장본에는 있음, 저장된 경계 뒤). 갓 빠진 날은 곧 채워질 수 있어 뺀다."""
    first = max(pd.Timestamp(year, 1, 1), pd.Timestamp(settle_from))
    if previous is not None:
        first = max(first, previous + pd.Timedelta(days=1))
    missing = set(stored["Date"]) - set(marcap["Date"])
    return [day for day in krx_calendar.trading_days(first.date(), marcap["Date"].max().date())
            if pd.Timestamp(day) in missing and _overdue(day, stored)]


def _fill_from_portal(year: int, stored: pd.DataFrame, marcap: Optional[pd.DataFrame], confirmed, *,
                      settle_from, budget, previous=None):
    """marcap 이 없거나 오래됐으면 확정 경계 다음 날부터, 중간을 건너뛰었으면 그날만 포털로 받는다.

    건너뛴 날은 하루씩 따로 묻고, 못 받아도 실패로 올리지 않는다 — 경계가 그 앞에 머물러
    지연 알림(OfficialStale)이 맡는다. 반환은 위와 같다.
    """
    if not config.DATA_GO_KR_SERVICE_KEY.strip() or stored.empty:
        return None, None
    gaps = ([] if marcap is None or marcap.empty
            else _marcap_gaps(year, previous, stored, marcap, settle_from=settle_from))
    days = _days_after_marcap(year, stored, marcap, confirmed, settle_from=settle_from)
    if not gaps and not days:
        return None, None
    if marcap is not None:
        plan_settlement(stored, marcap, settle_from=settle_from)     # 거절될 marcap 이면 묻기 전에 실패한다
    filled = [fetch_official_days([day], stored=stored, budget=budget)[0] for day in gaps]
    later, stopped = fetch_official_days(days, stored=stored, budget=budget) if days else (None, None)
    filled = [part for part in (*filled, later) if part is not None]
    frame = pd.concat(filled, ignore_index=True) if filled else None
    missing = pd.DataFrame() if frame is None else _missing_traded(frame, stored)
    logger.warning("kr_official_fallback_used", extra={"public_metrics": {
        "kr_dates": 0 if frame is None else int(frame["Date"].nunique()), "kr_source": "official_datago",
        "kr_missing_traded": len(missing)}})
    if not missing.empty:
        # 거래된 종목이 거래량 0 으로 온 행은 '빠짐' 이다 — 저장값을 0 으로 덮지 않게 행째 뺀다.
        wrong = pd.MultiIndex.from_frame(frame[["Code", "Date"]]).isin(
            pd.MultiIndex.from_arrays([missing["Code"].astype(str), missing["Date"]]))
        frame = frame[~(wrong & frame["Volume"].eq(0))].reset_index(drop=True)
    return frame, stopped


def _confirmed_through(year: int, through, checked: pd.Series):
    """예비를 쓴 실행의 확정 경계. 저장된 경계 다음 거래일부터, 이번에 대조한 날짜(checked — marcap 과
    포털 모두, 하한 이후만)가 빠짐없이 이어진 데까지만 나아간다.

    수동 실행의 하한이 경계보다 한참 뒤면 그 사이가 비므로 경계는 그대로다.
    """
    first = (through + pd.Timedelta(days=1) if through is not None
             else max(pd.Timestamp(year, 1, 1), pd.Timestamp(config.KR_OFFICIAL_SETTLE_FROM)))
    have = set(checked)
    for day in krx_calendar.trading_days(first.date(), max(have).date()):
        if pd.Timestamp(day) not in have:
            break
        through = pd.Timestamp(day)
    return through


def _marcap_boundary(year: int, previous, stored: pd.DataFrame, official: pd.DataFrame, *, settle_from):
    """marcap 만으로 올릴 수 있는 확정 경계. 빠진 날이 없으면 marcap 의 마지막 날 그대로다.

    빠진 날 = 저장된 경계 뒤의 거래일인데 저장본에는 있고 이번에 대조한 marcap(하한 이후)에는 없는 날.
    저장본에도 없는 날은 세지 않는다 — 달력이 모르는 임시공휴일에 경계가 멈추면 안 되고, 확정이라
    잘못 표시될 행도 없다.
    """
    last = pd.Timestamp(official["Date"].max())
    first = (previous + pd.Timedelta(days=1) if previous is not None
             else max(pd.Timestamp(year, 1, 1), pd.Timestamp(config.KR_OFFICIAL_SETTLE_FROM)))
    checked = set(official.loc[official["Date"] >= pd.Timestamp(settle_from), "Date"])
    unchecked = set(stored["Date"]) - checked
    gap = next((day for day in map(pd.Timestamp, krx_calendar.trading_days(first.date(), last.date()))
                if day in unchecked), None)
    if gap is None:
        return last
    return max((day for day in checked if first <= day < gap), default=previous)


def without_confirmed(frame: pd.DataFrame, fetch) -> pd.DataFrame:
    """잠정·yfinance 행 가운데 이미 저장된 확정 행을 덮는데 이번 marcap 이 되돌려 줄 수 없는 것을 버린다.

    marcap 이 그 날을 주면 게시 전 전체 대조가 되돌리므로 아무것도 안 뺀다(예비를 만들기 전과 같다).
    포털은 확정된 날을 다시 묻지 않아, 한 번 덮이면 틀린 값이 확정으로 남는다 — 경계를 marcap 이
    올렸어도 이번 실행부터 marcap 이 없으면 마찬가지다. 저장본에 없던 행과 하한 이전은 막지 않는다.
    인증키가 없으면 예비도 없으므로 거르지 않는다. fetch 는 정정과 함께 쓰는 fetch_once() 다.
    """
    if not config.DATA_GO_KR_SERVICE_KEY.strip():
        return frame
    dates = pd.to_datetime(frame["Date"]).dt.normalize()
    covered = pd.Series(False, index=frame.index)
    for year in map(int, dates.dt.year.unique()):
        through = official_through(year)
        if through is None:
            continue
        rows = dates.dt.year.eq(year) & dates.le(through) & dates.ge(pd.Timestamp(config.KR_OFFICIAL_SETTLE_FROM))
        if not rows.any():
            continue
        stored = kr_db.load_year(year, strict=True)
        keys = pd.MultiIndex.from_arrays([stored["Code"].astype(str), stored["Date"]])
        rows &= pd.MultiIndex.from_arrays([frame["Code"].astype(str), dates]).isin(keys)
        if rows.any():
            covered |= rows & ~dates.isin(_restorable_dates(year, stored, fetch))
    if not covered.any():
        return frame
    logger.warning("kr_official_dates_kept", extra={"public_metrics": {
        "kr_dates": int(dates[covered].nunique())}})
    return frame[~covered]


def _restorable_dates(year: int, stored: pd.DataFrame, fetch) -> set:
    """이번 실행의 marcap 이 공식값으로 되돌려 줄 날짜. 없거나 거절될 파일이면 비어 있다."""
    try:
        official = fetch(year)
        plan_settlement(stored, official, settle_from=config.KR_OFFICIAL_SETTLE_FROM)
    except (OfficialAbsent, KrCollectionError):
        return set()
    return set(official["Date"])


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
    except KrCollectionError:
        raise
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
        given = joined[column].notna()
        if column in _ZERO_PRESERVED:                # 시총·주식수 0 은 빈 값 — 저장될 값으로 순위를 매긴다
            given &= joined[column].ne(0).fillna(False).astype(bool)
        target[column] = joined[column].where(given, joined[f"{column}_s"])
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
    return {**({META_THROUGH: through.encode(), META_SOURCE: report["boundary_source"].encode()} if through else {}),
            META_LOG: json.dumps(log[-SETTLEMENT_LOG_LIMIT:], ensure_ascii=True).encode()}


def official_through(year: int) -> Optional[pd.Timestamp]:
    """저장본 메타데이터의 공식 확정 경계. 기록이 없으면 None."""
    value = kr_db.file_metadata(year).get(META_THROUGH)
    try:
        return pd.Timestamp(value.decode()) if value else None
    except Exception:
        return None


def _raised_by_portal(year: int) -> bool:
    return kr_db.file_metadata(year).get(META_SOURCE) == PORTAL_SOURCE_NAME.encode()


CLOSED_COPY_MIN_PCT = 99.0          # 휴장일 행을 직전 거래일 종가 복사로 볼 최소 일치율


def verify_closed_sessions(stored: pd.DataFrame, official: pd.DataFrame, dates) -> list:
    """삭제하려는 날짜가 정말 '휴장일에 직전 거래일을 복사한 행' 인지 확인한다.

    모두 만족해야 한다(하나라도 어긋나면 kr_closed_session_unverified, 아무것도 안 씀):
      - KRX 달력(data.krx_calendar, holidays XKRX — 수집기와 같은 출처)이 휴장으로 판정
      - 공식 파일이 그 날짜 **이후**까지 게시됐는데 그 날짜 행이 없음(게시 지연과 구분)
      - 저장본에 그 날짜 행이 있고, 직전 저장 거래일과 공통 종목 종가가 99% 이상 같음
    marcap 에 없다는 이유만으로는 지우지 않는다. 반환: 날짜별 근거.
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
      - 공식 파일이 그 날짜를 게시했는데(다른 종목 행 있음) 그 종목 행은 없음
      - 그 종목이 공식 파일에 그 날짜 **이후** 처음 나타남(상장일 이후만 존재)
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


def reconcile(final: pd.DataFrame, official: pd.DataFrame, *, settle_from, unasked=()) -> dict:
    """정정 결과와 공식 파일의 날짜·종목 집합까지 대조한다(공통 행 OHLCV 비교만으로 끝내지 않는다).

    대상 범위 = 하한 ~ 공식 확정 경계. 범위 밖(경계 이후 잠정 날짜)은 세지 않는다.
    unasked 는 이번에 원천에 묻지 않은 확정일(포털이 전에 채운 날) — 대조할 값이 없어 뺀다.
    """
    keys = ["Code", "Date"]
    values = ["Open", "High", "Low", "Close", "Volume"]
    floor = pd.Timestamp(settle_from)
    through = pd.Timestamp(official["Date"].max())
    window = official[official["Date"] >= floor]
    mine = final[(final["Date"] >= floor) & (final["Date"] <= through)]
    mine = mine[~mine["Date"].isin(set(unasked))]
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
                fetch=None, apply: bool = True, budget: Optional[Budget] = None,
                drop_dates=(), drop_keys=()) -> dict:
    """저장본 한 연도를 공식값으로 정정한다. 공식 원천이 준 날이 없으면 아무것도 쓰지 않는다.

    marcap 연도 파일이 1순위다. 없거나(404) 오래됐으면 경계 뒤를, 중간에 건너뛴 날이 있으면 그날을
    포털로 채운다(_fill_from_portal).
    포털이 중간에 멈추면 그 앞까지 정정하고 report["stopped"] 에 코드를 남긴다 — 호출자가 알린다.

    `config.KR_OFFICIAL_MIN_YEAR` 이전 연도는 건드리지 않는다. 마감 연도(올해가 아닌 해)는
    바뀐 행이 있을 때만 쓴다 — 메타데이터만 바꾸려고 파일을 다시 쓰면 바이트가 달라진다. 예외는
    인증키가 있을 때다: 확인한 경계를 안 남기면 marcap 이 사라진 다음 실행에서 포털이 그 날들을 다시 바꾼다.
    apply=False 는 계획만 한다: 받기·검증·휴장일 확인·정정 계획·대량 변경 방어·종목 범위
    게이트를 운영 쓰기와 **같은 경로**(kr_db.preview_year)로 거친 뒤 파일은 쓰지 않는다.
    drop_dates 는 verify_closed_sessions 를 통과한 날짜만, 정정과 **한 번의 원자 쓰기**로 지운다.
    drop_keys 는 verify_prelisting_keys 를 통과한 (종목, 날짜) 만 같은 쓰기로 지운다.
    """
    if year < config.KR_OFFICIAL_MIN_YEAR:
        return {"year": year, "absent": False, "written": False, "skipped": "closed_year"}
    budget = budget or Budget()
    has_portal = bool(config.DATA_GO_KR_SERVICE_KEY.strip())
    if official is None:
        fetch = fetch or fetch_official_year         # 호출 시점에 찾는다(대역 주입이 먹도록)
        try:
            official = fetch(year)
        except OfficialAbsent:
            if not has_portal:
                logger.info("kr_official_absent")
                return {"year": year, "absent": True, "written": False}
    stored = kr_db.load_year(year, strict=True)
    marcap_through = None if official is None or official.empty else pd.Timestamp(official["Date"].max())
    previous, by_portal = official_through(year), _raised_by_portal(year)
    # 예비를 쓰는 동안에는 marcap 이 그보다 앞에서 끝나도 이미 올린 경계를 지킨다. 그 밖에는
    # marcap 의 마지막 날이 경계다(중간에 빠진 거래일이 있으면 그 앞 — _marcap_boundary).
    keep = marcap_through is None or (previous is not None and previous > marcap_through
                                      and (by_portal or has_portal))
    through = previous if keep else marcap_through
    portal, stopped = _fill_from_portal(year, stored, official, through, settle_from=settle_from, budget=budget,
                                        previous=previous)
    if not keep:                      # 포털이 물을 날은 marcap 의 마지막 날 뒤 그대로다
        through = _marcap_boundary(year, previous, stored, official, settle_from=settle_from)
    if official is None and portal is None:
        if stopped:
            raise KrCollectionError(stopped)
        logger.info("kr_official_absent")
        return {"year": year, "absent": True, "written": False}
    drops = sorted({pd.Timestamp(d).normalize() for d in drop_dates})
    keys = sorted({(str(c), pd.Timestamp(d).normalize()) for c, d in drop_keys})
    if official is None and (drops or keys):
        # 삭제 근거는 연도 전체 파일(그날이 없음·첫 등장일)이다. 포털의 짧은 구간으로는 세울 수 없다.
        raise KrCollectionError("kr_closed_session_unverified" if drops else "kr_prelisting_row_unverified")
    evidence = verify_closed_sessions(stored, official, drops) if drops else []
    key_evidence = verify_prelisting_keys(stored, official, keys) if keys else []
    unasked = [d for d in stored["Date"].unique() if through is not None and d <= through
               and (marcap_through is None or d > marcap_through)]
    used = "official_marcap"
    if portal is not None:
        used = "official_datago" if official is None else "official_marcap_datago"
        official = portal if official is None else pd.concat([official, portal], ignore_index=True)
        if not keep and pd.Timestamp(portal["Date"].max()) <= marcap_through:
            # 건너뛴 날만 채웠다 — 경계는 marcap 만 쓸 때와 같은 규칙(달력이 모르는 휴장일에 멈추지 않는다)
            through = _marcap_boundary(year, previous, stored, official, settle_from=settle_from)
        else:
            through = _confirmed_through(year, previous, official.loc[
                official["Date"] >= pd.Timestamp(settle_from), "Date"])
        by_portal |= through != previous
    # marcap 이 경계까지 왔으면(같은 날 포함) 경계는 marcap 의 것이다.
    by_marcap = marcap_through is not None and through is not None and through <= marcap_through
    source = PORTAL_SOURCE_NAME if by_portal and not by_marcap else SOURCE_NAME
    pairs = pd.Series(list(zip(stored["Code"].astype(str), stored["Date"])), index=stored.index)
    dropped = stored["Date"].isin(drops) | pairs.isin(set(keys))
    rows, report = plan_settlement(stored[~dropped], official, settle_from=settle_from)
    report.update({"year": year, "absent": False, "written": False, "applied": apply,
                   "stopped": stopped, "source": used,
                   "rows_dropped": int(dropped.sum()),
                   "dropped_dates": [d.date().isoformat() for d in drops],
                   "closed_sessions": evidence, "prelisting_keys": key_evidence,
                   "dropped_keys": [f"{c}:{d.date().isoformat()}" for c, d in keys],
                   "rows_before": int(len(stored))})
    if report["official_through"] is None:
        return report
    report["official_through"], report["boundary_source"] = through, source
    open_year = year >= datetime.now(timezone.utc).year
    target = rows if not rows.empty else stored.iloc[0:0]
    metrics = {"kr_official_through": _iso(through),
               "kr_dates": report["dates"], "kr_rows_added": report["rows_added"],
               "kr_rows_replaced": report["rows_replaced"], "kr_rows_dropped": report["rows_dropped"],
               "kr_source": used}
    if not apply:
        final = kr_db.preview_year(target, year, drop_dates=drops, drop_keys=keys)
        report["reconcile"] = reconcile(final, official, settle_from=settle_from, unasked=unasked)
        logger.info("kr_official_planned", extra={"public_metrics": {
            **metrics, "kr_final_rows": report["reconcile"]["final_rows"]}})
        return report
    moved = previous != through and (open_year or has_portal)
    if not rows.empty or drops or keys or moved or _raised_by_portal(year) != (source == PORTAL_SOURCE_NAME):
        # 쓸 행이 없어도 경계가 앞으로 갔으면 메타데이터만 갱신한다(같은 데이터를 다시 쓰는 비용).
        kr_db.save_year(target, year, file_metadata=_metadata(kr_db.file_metadata(year), report),
                        drop_dates=drops, drop_keys=keys)
        report["written"] = True
    if drops or keys:
        logger.warning("kr_closed_sessions_dropped", extra={"public_metrics": {
            "kr_rows_dropped": report["rows_dropped"]}})
    report["reconcile"] = reconcile(kr_db.load_year(year, strict=True), official, settle_from=settle_from,
                                    unasked=unasked)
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
