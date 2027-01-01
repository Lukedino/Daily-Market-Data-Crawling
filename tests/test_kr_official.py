"""
KR 잠정 일봉 → 공식 일봉 정정 (data/kr_official.py, 2026-10-10).

kr-daily 의 1순위 원천(FDR 캐시 최종본)은 2026년 실측에서 공식 일봉과 종가 11만 행·거래량
11만 행이 달랐다(다르면 거래량은 100% 적음). FinanceData/marcap 과 yfinance 원시가는 서로
독립인데 정확히 일치해 공식값으로 쓴다. marcap 은 하루~이틀 늦게 게시되므로 당일은 기존
원천으로 잠정 수집하고, 게시 직전마다 marcap 이 제공한 날짜를 공식값으로 정정한다.

여기서 잠그는 것
  - 잠정 행을 공식 행 전체(OHLCV 포함 18열)로 교체하고, 빠진 종목·날짜를 복구한다
  - 같은 입력이면 두 번째 실행은 아무것도 쓰지 않는다(멱등, 파일 바이트 동일)
  - 같은 실행 안에서 잠정 수집이 공식 날짜를 덮어도 게시본엔 공식값이 남는다
  - 공식 원천 지연(제공 날짜까지만)·장애·빈 응답·형식 오류에 데이터가 손상되지 않는다
  - 하한 이전 날짜와 KR_OFFICIAL_MIN_YEAR 이전 연도는 건드리지 않는다
  - 공식 확정 경계·정정 이력은 parquet 메타데이터에 남고, 잠정 저장이 그것을 지우지 않는다
"""
import io
import json
import logging
import shutil
import sys
import traceback
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config
import main as kr_main
from data import execution_safety, kr_collector, kr_db, kr_official, krx_calendar

YEAR = date.today().year
CODES = [f"{i:06d}" for i in range(200000, 200150)]                 # 150종목 (게이트 하한 이상)
DAYS = list(pd.bdate_range(f"{YEAR}-03-02", periods=8))


def _rows(day, codes=CODES, close=1000.0, volume=100):
    n = len(codes)
    return pd.DataFrame({
        "Code": list(codes), "Name": ["n"] * n, "Close": [close] * n, "Dept": ["d"] * n,
        "ChangeCode": ["1"] * n, "Changes": [0.0] * n, "ChangesRatio": [0.0] * n,
        "Volume": [volume] * n, "Amount": [close * volume] * n, "Open": [close] * n,
        "High": [close + 5] * n, "Low": [close - 5] * n, "Marcap": [close * 1e6] * n,
        "Stocks": pd.array([10 ** 6] * n, dtype="Int64"), "Market": ["KOSPI"] * n,
        "MarketId": ["STK"] * n, "Rank": pd.array(range(1, n + 1), dtype="Int64"),
        "Date": [pd.Timestamp(day)] * n,
    })


def _official(days, codes=CODES, close=1010.0, volume=120):
    frame = pd.concat([_rows(d, codes, close, volume) for d in days], ignore_index=True)
    return kr_official.validate_official(frame, YEAR)


@pytest.fixture(autouse=True)
def _no_network(monkeypatch):
    """대역 주입이 빠지면 실제 marcap(20MB)을 받는다 — 처음 작성 때 실제로 그랬다. 막아 둔다."""
    def refuse(*a, **k):
        raise AssertionError("테스트가 실제 네트워크에 접근했다")
    monkeypatch.setattr(kr_official.requests, "get", refuse)


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(kr_db, "_LOCAL_ROOT", tmp_path / "kr")
    monkeypatch.setattr(kr_db, "_STATUS_PATH", tmp_path / "meta" / "kr_status.json")
    monkeypatch.setattr(config, "KR_OFFICIAL_SETTLE_FROM", DAYS[0].date().isoformat())
    monkeypatch.setattr(config, "KR_OFFICIAL_MIN_YEAR", YEAR)
    return kr_db


def _provisional(db, days=DAYS[:5], codes=CODES):
    db.save_year(pd.concat([_rows(d, codes) for d in days], ignore_index=True), YEAR)


def _saved():
    return kr_db.load_year(YEAR, strict=True)


# ── 정정 자체 ────────────────────────────────────────────────────────────────

def test_provisional_ohlcv_is_replaced_by_official_values(db):
    _provisional(db)
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:4]))
    saved = _saved()
    settled = saved[saved.Date <= DAYS[3]]
    for column, value in {"Open": 1010.0, "High": 1015.0, "Low": 1005.0, "Close": 1010.0,
                          "Volume": 120, "Amount": 1010.0 * 120}.items():
        assert settled[column].eq(value).all(), column
    assert saved[saved.Date == DAYS[4]].Close.eq(1000.0).all(), "공식이 아직 없는 날은 잠정값 그대로"
    assert report["rows_replaced"] == 4 * len(CODES) and report["rows_added"] == 0
    assert report["fields"]["Close"] == 4 * len(CODES) and report["fields"]["Volume"] == 4 * len(CODES)


def test_missing_tickers_and_missing_dates_are_restored(db):
    """10-01 같은 결손일(일부 종목만)과 통째로 빠진 날짜를 공식 데이터로 채운다."""
    stored = pd.concat([_rows(DAYS[0]), _rows(DAYS[1], CODES[:20]), _rows(DAYS[3])])
    db.save_year(stored, YEAR, allow_gap=True)                       # 결손일·빠진 날을 그대로 심는다
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:4]))
    counts = kr_db.session_counts(_saved())
    assert [counts[d] for d in DAYS[:4]] == [len(CODES)] * 4


def test_second_settlement_writes_nothing_and_keeps_the_bytes(db):
    _provisional(db)
    official = _official(DAYS[:4])
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)
    before = kr_db.local_path(YEAR).read_bytes()
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)
    assert (report["rows_added"], report["rows_replaced"], report["written"]) == (0, 0, False)
    assert kr_db.local_path(YEAR).read_bytes() == before


def test_columns_the_merge_preserves_do_not_cause_rewrites_forever(db):
    """공식이 시총을 비워 두면 병합이 기존 값을 남긴다 — 그걸 매번 차이로 세면 영원히 다시 쓴다."""
    _provisional(db)
    official = _official(DAYS[:2])
    official.loc[official.Code == CODES[0], "Marcap"] = float("nan")
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)
    assert report["written"] is False and report["fields"]["Marcap"] == 0


def test_dates_before_the_floor_are_left_alone(db):
    _provisional(db)
    kr_official.settle_year(YEAR, settle_from=DAYS[2], official=_official(DAYS[:4]))
    saved = _saved()
    assert saved[saved.Date < DAYS[2]].Close.eq(1000.0).all()
    assert saved[saved.Date.isin(DAYS[2:4])].Close.eq(1010.0).all()


def test_official_lag_is_read_from_the_data_not_assumed(db):
    """게시 지연을 2일로 가정하지 않는다 — 공식이 제공한 마지막 날짜까지만 정정한다."""
    _provisional(db)
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:1]))
    assert report["official_through"] == DAYS[0]
    saved = _saved()
    assert saved[saved.Date > DAYS[0]].Close.eq(1000.0).all()
    assert kr_official.official_through(YEAR) == DAYS[0]


def test_tickers_only_we_have_are_not_deleted(db):
    _provisional(db, codes=CODES + ["999999"])
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:2]))
    saved = _saved()
    assert ((saved.Code == "999999") & (saved.Date == DAYS[0])).any()


# ── 메타데이터: 잠정/공식 경계와 이력 ─────────────────────────────────────────

def test_boundary_and_history_live_in_parquet_metadata_without_new_columns(db):
    _provisional(db)
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:3]))
    assert list(_saved().columns) == kr_db.SCHEMA_COLS
    assert kr_official.official_through(YEAR) == DAYS[2]
    import json
    log = json.loads(kr_db.file_metadata(YEAR)[kr_official.META_LOG])
    assert log[-1]["rows_replaced"] == 3 * len(CODES) and log[-1]["last_date"] == DAYS[2].date().isoformat()


def test_provisional_save_keeps_the_official_boundary(db):
    _provisional(db)
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:3]))
    db.save_year(_rows(DAYS[5]), YEAR)                               # 다음 날 잠정 수집
    assert kr_official.official_through(YEAR) == DAYS[2]


def test_history_is_bounded(db, monkeypatch):
    _provisional(db)
    monkeypatch.setattr(kr_official, "SETTLEMENT_LOG_LIMIT", 2)
    for close in (1001.0, 1002.0, 1003.0):
        kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:1], close=close))
    import json
    assert len(json.loads(kr_db.file_metadata(YEAR)[kr_official.META_LOG])) == 2


# ── 마감 연도·최소 연도 ────────────────────────────────────────────────────────

def test_years_before_the_minimum_are_never_touched(db, monkeypatch):
    monkeypatch.setattr(config, "KR_OFFICIAL_MIN_YEAR", YEAR + 1)
    _provisional(db)
    before = kr_db.local_path(YEAR).read_bytes()
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:4]))
    assert report.get("skipped") == "closed_year"
    assert kr_db.local_path(YEAR).read_bytes() == before


# ── 공식 원천 받기·검증 ────────────────────────────────────────────────────────

class _Response:
    def __init__(self, status, body=b""):
        self.status_code, self.body = status, body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def iter_content(self, size):
        yield self.body


def _parquet_bytes(frame):
    buffer = io.BytesIO()
    frame.to_parquet(buffer, index=False)
    return buffer.getvalue()


@pytest.mark.real_official_fetch
def test_fetch_validates_and_normalizes_the_official_file():
    body = _parquet_bytes(pd.concat([_rows(d) for d in DAYS[:2]]))
    frame = kr_official.fetch_official_year(YEAR, request_get=lambda url, **k: _Response(200, body))
    assert list(frame.columns) == kr_db.SCHEMA_COLS and len(frame) == 2 * len(CODES)


@pytest.mark.real_official_fetch
def test_missing_year_file_is_absent_not_a_failure():
    with pytest.raises(kr_official.OfficialAbsent):
        kr_official.fetch_official_year(YEAR, request_get=lambda url, **k: _Response(404))


@pytest.mark.real_official_fetch
@pytest.mark.parametrize("response, code", [
    (lambda url, **k: _Response(500), "kr_official_unavailable"),
    (lambda url, **k: _Response(200, b""), "kr_official_unavailable"),
    (lambda url, **k: _Response(200, b"not a parquet"), "kr_official_invalid"),
])
def test_fetch_failures_are_typed(response, code):
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_official.fetch_official_year(YEAR, request_get=response)
    assert caught.value.args[0] == code


@pytest.mark.real_official_fetch
def test_oversized_official_file_is_rejected_before_it_is_loaded(monkeypatch):
    monkeypatch.setattr(kr_official, "OFFICIAL_MAX_ROWS", len(CODES))
    body = _parquet_bytes(pd.concat([_rows(d) for d in DAYS[:2]]))
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_official.fetch_official_year(YEAR, request_get=lambda url, **k: _Response(200, body))
    assert caught.value.args[0] == "kr_official_invalid"


@pytest.mark.real_official_fetch
def test_network_exception_is_typed():
    def boom(url, **k):
        raise ConnectionError("synthetic")
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_official.fetch_official_year(YEAR, request_get=boom)
    assert caught.value.args[0] == "kr_official_unavailable"


@pytest.mark.parametrize("mutate", [
    lambda f: f.assign(Date=pd.Timestamp(f"{YEAR - 1}-12-30")),          # 다른 연도
    lambda f: pd.concat([f, f.iloc[:1]]),                                  # 중복 키
    lambda f: f.drop(columns=["Volume"]),                                  # 필수 열 없음
    lambda f: f.assign(Close=-1.0),                                        # 음수 가격
    lambda f: f.assign(Code="12"),                                         # 잘못된 코드
    lambda f: f.assign(MarketId="XXX"),                                    # 알 수 없는 시장
    lambda f: f.iloc[0:0],                                                 # 빈 파일
    lambda f: f.assign(High=900.0),                                        # 거래 있는데 고가 < 저가
])
def test_malformed_official_frames_are_rejected(mutate):
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_official.validate_official(mutate(_rows(DAYS[0])), YEAR)
    assert caught.value.args[0] == "kr_official_invalid"


# ── 게시 경로: kr-daily ───────────────────────────────────────────────────────

@pytest.fixture
def daily(db, monkeypatch):
    record = SimpleNamespace(uploads=[], status=None)
    monkeypatch.setattr(config, "KR_OFFICIAL_SETTLE_MODE", "apply")      # 일괄 정정 승인 뒤 상태
    monkeypatch.setattr(krx_calendar, "session_status", lambda day: ("open", ""))
    monkeypatch.setattr(krx_calendar, "trading_days", lambda a, b: [])
    monkeypatch.setattr(kr_db, "ensure_year_baselines", lambda years, **k: {y: "ok" for y in years})
    monkeypatch.setattr(kr_db, "upload_years", lambda years, **k: record.uploads.append(sorted(years)) or [])
    monkeypatch.setattr(kr_db, "save_status", lambda d, n: setattr(record, "status", d))
    monkeypatch.setattr(kr_collector, "collect_missing_today", lambda *a, **k: pd.DataFrame())
    monkeypatch.setattr(kr_collector, "validate_price_basis", lambda frame: None)
    _provisional(db)
    return record


def _run_daily(monkeypatch, today_rows, official):
    monkeypatch.setattr(kr_collector, "collect_daily", lambda: today_rows)
    monkeypatch.setattr(kr_official, "fetch_official_year", official)
    kr_main.run_kr_daily(SimpleNamespace(dry_run=False, upload_drive=True),
                         today=today_rows.Date.max().date())


def test_daily_publishes_provisional_today_and_official_history_once(daily, monkeypatch):
    _run_daily(monkeypatch, _rows(DAYS[5], close=1000.0), lambda year, **k: _official(DAYS[:4]))
    saved = _saved()
    assert saved[saved.Date <= DAYS[3]].Close.eq(1010.0).all()
    assert saved[saved.Date.isin([DAYS[4], DAYS[5]])].Close.eq(1000.0).all()
    assert daily.uploads == [[YEAR]], "잠정+정정을 한 번에 게시"


def test_provisional_recollection_cannot_overwrite_an_official_day(daily, monkeypatch):
    """같은 실행에서 잠정 수집이 이미 공식인 날을 덮어도 게시 전에 공식값으로 돌아간다."""
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:4]))
    _run_daily(monkeypatch, _rows(DAYS[2], close=999.0), lambda year, **k: _official(DAYS[:4]))
    saved = _saved()
    assert saved[saved.Date == DAYS[2]].Close.eq(1010.0).all()


def test_official_outage_keeps_data_publishes_provisional_then_fails(daily, monkeypatch):
    def outage(year, **k):
        raise kr_collector.KrCollectionError("kr_official_unavailable")
    before = _saved()
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        _run_daily(monkeypatch, _rows(DAYS[5]), outage)
    assert caught.value.args[0] == "kr_official_unavailable"
    saved = _saved()
    pd.testing.assert_frame_equal(saved[saved.Date < DAYS[5]].reset_index(drop=True),
                                  before.reset_index(drop=True), check_dtype=False)
    assert daily.uploads == [[YEAR]] and daily.status is not None, "오늘 잠정분은 게시됐다"


def test_absent_official_year_is_quiet(daily, monkeypatch):
    def absent(year, **k):
        raise kr_official.OfficialAbsent()
    _run_daily(monkeypatch, _rows(DAYS[5]), absent)
    assert daily.uploads == [[YEAR]]


def test_stale_official_source_fails_after_publishing(daily, monkeypatch):
    """공식 확정이 잠정 거래일 한도(10)를 넘게 밀리면 알린다 — 상류가 멈춘 것을 조용히 넘기지 않는다."""
    monkeypatch.setattr(kr_official, "STALE_AFTER_SESSIONS", 3)
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        _run_daily(monkeypatch, _rows(DAYS[5]), lambda year, **k: _official(DAYS[:1]))
    assert caught.value.args[0] == "kr_official_stale"
    assert daily.uploads == [[YEAR]]


# ── 게시 경로: kr-backfill / kr-settle ─────────────────────────────────────────

def test_manual_backfill_cannot_leave_provisional_values_on_official_days(daily, monkeypatch):
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:4]))
    yahoo = pd.concat([_rows(d, close=990.0) for d in DAYS[1:3]], ignore_index=True)
    monkeypatch.setattr(kr_collector, "collect_backfill", lambda *a, **k: yahoo)
    monkeypatch.setattr(kr_official, "fetch_official_year", lambda year, **k: _official(DAYS[:4]))
    kr_main.run_kr_backfill(SimpleNamespace(dry_run=False, upload_drive=True,
                                            start_date=DAYS[1].date().isoformat(),
                                            end_date=DAYS[2].date().isoformat()))
    saved = _saved()
    assert saved[saved.Date.isin(DAYS[1:3])].Close.eq(1010.0).all()


def test_manual_settle_lowers_the_floor_only_when_asked(daily, monkeypatch):
    monkeypatch.setattr(config, "KR_OFFICIAL_SETTLE_FROM", DAYS[3].date().isoformat())
    monkeypatch.setattr(kr_official, "fetch_official_year", lambda year, **k: _official(DAYS[:4]))
    kr_main.run_kr_settle(SimpleNamespace(dry_run=False, upload_drive=True, start_date=None))
    saved = _saved()
    assert saved[saved.Date < DAYS[3]].Close.eq(1000.0).all(), "기본 하한 이전은 그대로"
    kr_main.run_kr_settle(SimpleNamespace(dry_run=False, upload_drive=True,
                                          start_date=DAYS[0].date().isoformat()))
    assert _saved()[lambda f: f.Date <= DAYS[3]].Close.eq(1010.0).all(), "명시적 하한이면 일괄 정정"


def test_manual_settle_never_touches_closed_years(daily, monkeypatch, tmp_path):
    previous = pd.concat([_rows(d) for d in pd.bdate_range(f"{YEAR - 1}-12-21", periods=5)])
    kr_db.save_year(previous, YEAR - 1)
    before = kr_db.local_path(YEAR - 1).read_bytes()
    monkeypatch.setattr(kr_official, "fetch_official_year",
                        lambda year, **k: _official(DAYS[:4]) if year == YEAR else pytest.fail("closed year fetched"))
    kr_main.run_kr_settle(SimpleNamespace(dry_run=False, upload_drive=True,
                                          start_date=f"{YEAR - 1}-01-02"))
    assert kr_db.local_path(YEAR - 1).read_bytes() == before


def test_settle_dry_run_touches_nothing(daily, monkeypatch):
    monkeypatch.setattr(kr_official, "fetch_official_year", lambda *a, **k: pytest.fail("fetched"))
    before = kr_db.local_path(YEAR).read_bytes()
    kr_main.run_kr_settle(SimpleNamespace(dry_run=True, upload_drive=True, start_date=None))
    assert kr_db.local_path(YEAR).read_bytes() == before and daily.uploads == []


# ── 열별 정책: 측정값은 공식으로, 분류·파생 열은 크롤러 정의로 ─────────────────
# 2026 실데이터 대조: marcap Rank 는 전 시장 통합 순위(크롤러는 시장 안), Market 은
# KOSDAQ GLOBAL 을 따로 두고, ChangeCode 는 1·2·3 뿐(크롤러는 4상한·5하한·0거래없음 포함).
# 그대로 가져오면 정정된 날과 잠정인 날의 기준이 섞인다.

KOSPI_CODES, KOSDAQ_CODES = CODES[:100], CODES[100:]


def _two_markets(day, close=1000.0, kosdaq_market="KOSDAQ"):
    frame = _rows(day, close=close)
    kosdaq = frame.Code.isin(KOSDAQ_CODES)
    frame.loc[kosdaq, "Market"], frame.loc[kosdaq, "MarketId"] = kosdaq_market, "KSQ"
    frame["Marcap"] = [float(10 ** 12 - i) for i in range(len(frame))]   # 시총 서로 다르게
    return frame


def _official_two_markets(days, close=1010.0):
    frame = pd.concat([_two_markets(d, close, kosdaq_market="KOSDAQ GLOBAL") for d in days])
    frame["Rank"] = pd.array(list(range(1, len(CODES) + 1)) * len(days), dtype="Int64")  # 통합 순위
    return kr_official.validate_official(frame, YEAR)


def _settle_two_markets(db, stored_days=DAYS[:2], official_days=DAYS[:2]):
    db.save_year(pd.concat([_two_markets(d) for d in stored_days]), YEAR)
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official_two_markets(official_days))
    return _saved()


def test_rank_stays_within_market_like_the_crawler(db):
    saved = _settle_two_markets(db)
    day = saved[saved.Date == DAYS[0]]
    assert day.groupby("Market").Rank.min().eq(1).all(), "시장마다 1위부터"
    assert int(day[day.Market == "KOSDAQ"].Rank.max()) == len(KOSDAQ_CODES), "전 시장 통합 순위가 아니다"


def test_kosdaq_global_label_is_not_imported(db):
    saved = _settle_two_markets(db, stored_days=DAYS[:1], official_days=DAYS[:2])   # 둘째 날은 통째 추가
    assert set(saved.Market) == {"KOSPI", "KOSDAQ"}, "추가된 행도 MarketId 로 크롤러 이름을 만든다"


def test_limit_codes_survive_when_direction_matches(db):
    stored = _two_markets(DAYS[0])
    stored["ChangeCode"] = "4"                                               # 상한
    stored["Changes"] = 10.0
    db.save_year(stored, YEAR)
    official = _official_two_markets(DAYS[:1]).assign(Changes=12.0, ChangeCode="1")
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)
    assert _saved().ChangeCode.eq("4").all()


def test_change_code_follows_the_official_direction_when_it_flips(db):
    stored = _two_markets(DAYS[0]).assign(ChangeCode="1", Changes=5.0)        # 잠정: 상승
    db.save_year(stored, YEAR)
    official = _official_two_markets(DAYS[:1]).assign(Changes=-5.0, ChangeCode="2")   # 공식: 하락
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)
    assert _saved().ChangeCode.eq("2").all()


def test_blank_classification_is_filled_but_present_values_are_kept(db):
    stored = _two_markets(DAYS[0])
    stored.loc[stored.Code == CODES[0], "Dept"] = None                         # 1~3월 yfinance 행처럼
    stored.loc[stored.Code == CODES[1], "Name"] = "옛이름"
    db.save_year(stored, YEAR)
    official = _official_two_markets(DAYS[:1]).assign(Dept="공식부", Name="새이름")
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)
    saved = _saved().set_index("Code")
    assert saved.loc[CODES[0], "Dept"] == "공식부" and saved.loc[CODES[2], "Dept"] == "d"
    assert saved.loc[CODES[1], "Name"] == "옛이름"


def test_policy_settlement_is_idempotent(db):
    _settle_two_markets(db)
    before = kr_db.local_path(YEAR).read_bytes()
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official_two_markets(DAYS[:2]))
    assert report["written"] is False and kr_db.local_path(YEAR).read_bytes() == before


def test_rows_whose_rank_cannot_be_computed_do_not_rewrite_forever(db):
    """시총이 없어 순위를 못 매기는 종목(실측 0132G0): 저장 계층은 빈 순위를 받으면 기존 값을
    남기므로, 비교도 그 규칙대로 해야 멱등이다."""
    stored = _two_markets(DAYS[0])
    stored["Rank"] = stored["Rank"].astype("Int64")
    stored.loc[stored.Code == CODES[0], "Rank"] = 0
    db.save_year(stored, YEAR)
    official = _official_two_markets(DAYS[:1])
    official.loc[official.Code == CODES[0], "Marcap"] = float("nan")
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)
    assert report["written"] is False and report["rows_replaced"] == 0


# ── 외부 원천 이상 방어 ─────────────────────────────────────────────────────────

def test_official_file_that_rewrites_most_of_a_day_is_refused_and_nothing_changes(db):
    _provisional(db)
    before = kr_db.local_path(YEAR).read_bytes()
    official = _official(DAYS[:2])
    official.loc[official.Date == DAYS[1], "Close"] = 5000.0       # 그날 전 종목 종가가 5배
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)
    assert caught.value.args[0] == "kr_official_invalid"
    assert kr_db.local_path(YEAR).read_bytes() == before


def test_a_few_large_corrections_per_day_are_still_applied(db):
    _provisional(db)
    official = _official(DAYS[:2])
    few = official.Code.isin(CODES[:15])                            # 하루 10% — 기업행동 수준
    official.loc[few, "Close"] = 5000.0
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)
    saved = _saved()
    assert saved[saved.Code.isin(CODES[:15]) & saved.Date.isin(DAYS[:2])].Close.eq(5000.0).all()


# ── 승인 전 계획 모드 · 운영과 같은 검증 경로 · 휴장일 복사 행 삭제 (2026-10-10 후속) ──────

def _settle_args(**overrides):
    base = dict(dry_run=False, upload_drive=False, start_date=DAYS[0].date().isoformat(),
                plan=False, drop_closed_dates=None, drop_prelisting_keys=None, report=None)
    base.update(overrides)
    return SimpleNamespace(**base)


def _read_report(path):
    import json
    return json.loads(Path(path).read_text(encoding="utf-8"))


def test_config_defaults_cover_2026_and_apply_after_the_bulk_settlement():
    source = Path(config.__file__).read_text(encoding="utf-8")
    assert 'os.environ.get("KR_OFFICIAL_SETTLE_FROM", "2026-01-01")' in source
    assert 'os.environ.get("KR_OFFICIAL_SETTLE_MODE", "apply")' in source


@pytest.mark.parametrize("mode", ["plan", "", "APPLY-later", None])
def test_daily_in_plan_mode_publishes_provisional_and_writes_no_official_values(daily, monkeypatch, mode):
    monkeypatch.setattr(config, "KR_OFFICIAL_SETTLE_MODE", mode)
    _run_daily(monkeypatch, _rows(DAYS[5], close=1000.0), lambda year, **k: _official(DAYS[:4]))
    saved = _saved()
    assert saved[saved.Date <= DAYS[3]].Close.eq(1000.0).all(), "승인 전엔 과거를 바꾸지 않는다"
    assert DAYS[5] in set(saved.Date) and daily.uploads == [[YEAR]]
    assert kr_official.official_through(YEAR) is None


def test_daily_in_plan_mode_does_not_alert_on_official_outage(daily, monkeypatch):
    monkeypatch.setattr(config, "KR_OFFICIAL_SETTLE_MODE", "plan")

    def outage(year, **k):
        raise kr_collector.KrCollectionError("kr_official_unavailable")
    _run_daily(monkeypatch, _rows(DAYS[5]), outage)                    # 예외 없이 끝난다
    assert daily.uploads == [[YEAR]]


def test_plan_runs_the_write_path_without_writing(daily, monkeypatch, tmp_path):
    monkeypatch.setattr(kr_official, "fetch_official_year", lambda year, **k: _official(DAYS[:4]))
    before = kr_db.local_path(YEAR).read_bytes()
    report_path = tmp_path / "plan.json"
    kr_main.run_kr_settle(_settle_args(plan=True, report=str(report_path)))
    assert kr_db.local_path(YEAR).read_bytes() == before and daily.uploads == []
    [report] = _read_report(report_path)
    assert report["applied"] is False and report["rows_replaced"] == 4 * len(CODES)
    rec = report["reconcile"]
    assert rec["missing_rows"] == rec["extra_rows"] == rec["duplicate_keys"] == 0
    assert rec["ohlcv_mismatch"] == {c: 0 for c in ["Open", "High", "Low", "Close", "Volume"]}
    assert rec["final_rows"] == 5 * len(CODES) and rec["sorted_by_date_code"] is True


def test_plan_and_apply_share_the_coverage_gate(daily, monkeypatch):
    monkeypatch.setattr(kr_official, "fetch_official_year", lambda year, **k: _official(DAYS[:4]))

    def refuse(*a, **k):
        raise kr_db.KrCoverageError("kr_coverage_gap")
    monkeypatch.setattr(kr_db, "_require_write_coverage", refuse)
    before = kr_db.local_path(YEAR).read_bytes()
    for plan in (True, False):
        with pytest.raises(kr_db.KrCoverageError):
            kr_main.run_kr_settle(_settle_args(plan=plan))
    assert kr_db.local_path(YEAR).read_bytes() == before


def test_plan_and_apply_share_the_mass_change_guard(daily, monkeypatch):
    official = _official(DAYS[:4])
    official["Close"] = 5000.0
    monkeypatch.setattr(kr_official, "fetch_official_year", lambda year, **k: official)
    for plan in (True, False):
        with pytest.raises(kr_collector.KrCollectionError) as caught:
            kr_main.run_kr_settle(_settle_args(plan=plan))
        assert caught.value.args[0] == "kr_official_invalid"


def _with_closed_copy(db, monkeypatch, *, copy=True):
    """DAYS[2] 를 '휴장일인데 직전 거래일(DAYS[1])을 복사한 행' 으로 만든다. 공식엔 그날이 없다."""
    frames = [_rows(d, close=1000.0 + i) for i, d in enumerate(DAYS[:5])]
    frames[2] = _rows(DAYS[2], close=1001.0 if copy else 1234.0)
    kr_db.local_path(YEAR).unlink(missing_ok=True)
    db.save_year(pd.concat(frames, ignore_index=True), YEAR)
    closed = DAYS[2].date()
    monkeypatch.setattr(krx_calendar, "session_status",
                        lambda day: ("closed", "휴장") if day == closed else ("open", ""))
    official = pd.concat([_rows(d, close=1010.0) for d in (DAYS[0], DAYS[1], DAYS[3])], ignore_index=True)
    monkeypatch.setattr(kr_official, "fetch_official_year",
                        lambda year, **k: kr_official.validate_official(official, YEAR))
    return DAYS[2].date().isoformat()


def test_verified_closed_session_copy_is_dropped_in_the_same_write(daily, db, monkeypatch, tmp_path):
    day = _with_closed_copy(db, monkeypatch)
    report_path = tmp_path / "r.json"
    kr_main.run_kr_settle(_settle_args(drop_closed_dates=day, report=str(report_path)))
    saved = _saved()
    assert DAYS[2] not in set(saved.Date) and len(saved) == 4 * len(CODES)
    [report] = _read_report(report_path)
    assert report["rows_dropped"] == len(CODES)
    [evidence] = report["closed_sessions"]
    assert evidence["previous_session"] == DAYS[1].date().isoformat() and evidence["close_match_pct"] == 100.0
    assert report["reconcile"]["extra_dates"] == [] and report["reconcile"]["missing_rows"] == 0
    import json
    log = json.loads(kr_db.file_metadata(YEAR)[kr_official.META_LOG])
    assert log[-1]["rows_dropped"] == len(CODES) and log[-1]["dropped_dates"] == [day]


def test_plan_shows_the_drop_without_writing(daily, db, monkeypatch, tmp_path):
    day = _with_closed_copy(db, monkeypatch)
    before = kr_db.local_path(YEAR).read_bytes()
    report_path = tmp_path / "r.json"
    kr_main.run_kr_settle(_settle_args(plan=True, drop_closed_dates=day, report=str(report_path)))
    assert kr_db.local_path(YEAR).read_bytes() == before
    [report] = _read_report(report_path)
    assert report["rows_dropped"] == len(CODES) and report["reconcile"]["final_rows"] == 4 * len(CODES)


@pytest.mark.parametrize("case", ["calendar_open", "not_a_copy", "publication_lag", "official_has_day"])
def test_unverified_closed_session_is_never_dropped(daily, db, monkeypatch, case):
    day = _with_closed_copy(db, monkeypatch, copy=case != "not_a_copy")
    if case == "calendar_open":
        monkeypatch.setattr(krx_calendar, "session_status", lambda d: ("open", ""))
    if case == "publication_lag":                                       # 공식이 그날 이전까지만 게시
        official = _rows(DAYS[1], close=1010.0)
        monkeypatch.setattr(kr_official, "fetch_official_year",
                            lambda year, **k: kr_official.validate_official(official, YEAR))
    if case == "official_has_day":
        official = pd.concat([_rows(d, close=1010.0) for d in DAYS[:4]], ignore_index=True)
        monkeypatch.setattr(kr_official, "fetch_official_year",
                            lambda year, **k: kr_official.validate_official(official, YEAR))
    before = kr_db.local_path(YEAR).read_bytes()
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_main.run_kr_settle(_settle_args(drop_closed_dates=day))
    assert caught.value.args[0] == "kr_closed_session_unverified"
    assert kr_db.local_path(YEAR).read_bytes() == before


def test_reconcile_counts_missing_extra_and_duplicate_keys():
    official = _official(DAYS[:2])
    final = pd.concat([_rows(DAYS[0], close=1010.0, volume=120),
                       _rows(DAYS[1], codes=CODES[:-1], close=1010.0, volume=120),
                       _rows(DAYS[1], codes=["999999"], close=1010.0, volume=120),
                       _rows(DAYS[2])], ignore_index=True)
    final = pd.concat([final, final.iloc[:1]], ignore_index=True)
    rec = kr_official.reconcile(final, official, settle_from=DAYS[0])
    assert rec["missing_rows"] == 1 and rec["extra_rows"] == 1 and rec["duplicate_keys"] == 1
    assert rec["extra_dates"] == [] and rec["sorted_by_date_code"] is False


# ── 상장 전 무거래 행: 명시한 키만 검증 후 삭제 (교보20호스팩 03-31·04-01 사례) ─────────────

SPAC = "0132G0"


def _with_prelisting_rows(db, monkeypatch, *, volume=0):
    """SPAC 이 DAYS[0]·DAYS[1] 에 무거래로 저장돼 있지만 공식엔 DAYS[2] 부터(상장일) 있다."""
    frames = [_rows(d) for d in DAYS[:4]]
    frames += [_rows(d, codes=[SPAC], close=2000.0, volume=volume) for d in DAYS[:4]]
    kr_db.local_path(YEAR).unlink(missing_ok=True)
    db.save_year(pd.concat(frames, ignore_index=True), YEAR)
    official = pd.concat([_rows(d) for d in DAYS[:4]] + [_rows(d, codes=[SPAC], close=2000.0) for d in DAYS[2:4]],
                         ignore_index=True)
    monkeypatch.setattr(kr_official, "fetch_official_year",
                        lambda year, **k: kr_official.validate_official(official, YEAR))
    return ",".join(f"{SPAC}:{d.date().isoformat()}" for d in DAYS[:2])


def test_verified_prelisting_keys_are_dropped_and_nothing_else(daily, db, monkeypatch, tmp_path):
    keys = _with_prelisting_rows(db, monkeypatch)
    report_path = tmp_path / "r.json"
    kr_main.run_kr_settle(_settle_args(drop_prelisting_keys=keys, report=str(report_path)))
    saved = _saved()
    spac = saved[saved.Code == SPAC]
    assert sorted(spac.Date) == list(DAYS[2:4]), "상장일 이후 행은 그대로"
    assert len(saved) == 4 * len(CODES) + 2
    [report] = _read_report(report_path)
    assert report["rows_dropped"] == 2 and report["reconcile"]["extra_rows"] == 0
    assert [e["official_first_date"] for e in report["prelisting_keys"]] == [DAYS[2].date().isoformat()] * 2


def test_prelisting_keys_without_an_explicit_list_are_kept(daily, db, monkeypatch, tmp_path):
    _with_prelisting_rows(db, monkeypatch)
    report_path = tmp_path / "r.json"
    kr_main.run_kr_settle(_settle_args(report=str(report_path)))
    [report] = _read_report(report_path)
    assert report["reconcile"]["extra_rows"] == 2, "공식에 없다는 이유만으로 지우지 않는다"
    assert len(_saved()[lambda f: f.Code == SPAC]) == 4


@pytest.mark.parametrize("case", ["traded", "listed_already", "unknown_key", "official_missing_date"])
def test_unverified_prelisting_key_is_never_dropped(daily, db, monkeypatch, case):
    keys = _with_prelisting_rows(db, monkeypatch, volume=5 if case == "traded" else 0)
    if case == "listed_already":
        keys = f"{SPAC}:{DAYS[2].date().isoformat()}"
    if case == "unknown_key":
        keys = f"999999:{DAYS[0].date().isoformat()}"
    if case == "official_missing_date":
        official = pd.concat([_rows(d) for d in DAYS[1:4]] + [_rows(d, codes=[SPAC], close=2000.0) for d in DAYS[2:4]],
                             ignore_index=True)
        monkeypatch.setattr(kr_official, "fetch_official_year",
                            lambda year, **k: kr_official.validate_official(official, YEAR))
    before = kr_db.local_path(YEAR).read_bytes()
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_main.run_kr_settle(_settle_args(drop_prelisting_keys=keys))
    assert caught.value.args[0] == "kr_prelisting_row_unverified"
    assert kr_db.local_path(YEAR).read_bytes() == before


# ── 예비 원천: 공공데이터포털 (2026-12-30) ─────────────────────────────────────────
# 요청은 전부 가짜 포털이 받는다. 네트워크도 로컬 서버도 쓰지 않는다. marcap 은 기본이 404 다(conftest).

KEY = "SYNTHETIC+KEY/with=symbols=="
_ERROR_XML = ("<OpenAPI_ServiceResponse><cmmMsgHeader><returnAuthMsg>SECRET-BODY</returnAuthMsg>"
              "<returnReasonCode>{}</returnReasonCode></cmmMsgHeader></OpenAPI_ServiceResponse>")


def _portal_rows(day, codes=CODES, close=1010.0, volume=120):
    return [{"basDt": f"{day:%Y%m%d}", "srtnCd": code, "isinCd": f"KR7{code}000", "itmsNm": "n",
             "mrktCtg": "KOSPI", "clpr": f"{close:.0f}", "vs": "-10", "fltRt": "-.98", "mkp": f"{close:.0f}",
             "hipr": f"{close + 5:.0f}", "lopr": f"{close - 5:.0f}", "trqu": str(volume),
             "trPrc": f"{close * volume:.0f}", "lstgStCnt": "1000000", "mrktTotAmt": f"{close * 1e6:.0f}"}
            for code in codes]


class _Reply:
    def __init__(self, status, body):
        self.status_code, self._body = status, body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def iter_content(self, size):
        yield self._body


class _Portal:
    """날짜별 행을 쪽으로 나눠 준다. script(day, page) 가 _Reply·예외를 주면 그것이 먼저다."""

    def __init__(self, days=(), rows=_portal_rows):
        self.rows = {pd.Timestamp(d).strftime("%Y%m%d"): rows(pd.Timestamp(d)) for d in days}
        self.calls, self.script, self.totals = [], lambda day, page: None, {}

    def __call__(self, url, *, params, headers, timeout, stream, allow_redirects):
        assert url.startswith("https://") and allow_redirects is False and "?" not in url
        day, page, size = params["basDt"], params["pageNo"], params["numOfRows"]
        self.calls.append((day, page))
        self.key = params["serviceKey"]
        scripted = self.script(day, page)
        if isinstance(scripted, Exception):
            raise scripted
        if scripted is not None:
            return scripted
        rows = self.rows.get(day, [])
        total = self.totals.get((day, page), len(rows))
        body = {"response": {"header": {"resultCode": "00"}, "body": {
            "totalCount": total, "items": {"item": rows[(page - 1) * size:page * size]}}}}
        return _Reply(200, json.dumps(body).encode())

    def asked(self):
        return sorted({day for day, _ in self.calls})


_REAL_TRADING_DAYS = krx_calendar.trading_days
_REQUESTS_SESSION = kr_official.requests.Session
_REAL_BASELINES = kr_db.ensure_year_baselines


def _weekdays_open(day):
    """합성 날짜용 달력 — 실제 공휴일과 무관하게 평일이면 거래일."""
    return ("closed", "주말") if day.weekday() >= 5 else ("open", "")


@pytest.fixture
def portal(daily, monkeypatch):
    fake = _Portal()
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", KEY)
    monkeypatch.setattr(kr_official.requests, "get", fake)
    monkeypatch.setattr(krx_calendar, "session_status", _weekdays_open)
    monkeypatch.setattr(krx_calendar, "trading_days", _REAL_TRADING_DAYS)
    monkeypatch.setattr(kr_official, "_today", lambda: DAYS[-1].date())
    fake.slept = []
    monkeypatch.setattr(kr_official.time, "sleep", fake.slept.append)
    return fake


def _publish(portal, days, **values):
    portal.rows.update(_Portal(days, lambda d: _portal_rows(d, **values)).rows)


def _fetch(days, stored=None, **kwargs):
    stored = pd.concat([_rows(d) for d in DAYS[:3]]) if stored is None else stored
    return kr_official.fetch_official_days([d.date() for d in days], stored=stored, **kwargs)


def _refusal(days=DAYS[:1], **kwargs):
    frame, stopped = _fetch(days, **kwargs)
    assert frame is None
    return stopped


def test_portal_rows_become_the_stored_schema(portal, monkeypatch):
    monkeypatch.setattr(kr_official, "PAGE_ROWS", 60)                       # 150종목 = 3쪽
    _publish(portal, DAYS[:1])
    portal.rows[f"{DAYS[0]:%Y%m%d}"][0]["srtnCd"] = "A" + CODES[0]
    frame, _ = _fetch(DAYS[:1])
    assert portal.calls == [(f"{DAYS[0]:%Y%m%d}", page) for page in (1, 2, 3)]
    assert list(frame.columns) == kr_db.SCHEMA_COLS and set(frame.Code) == set(CODES)
    row = frame.iloc[0]
    assert (row.Open, row.High, row.Low, row.Close, row.Volume) == (1010, 1015, 1005, 1010, 120)
    assert (row.Amount, row.Changes, row.ChangesRatio, row.Marcap, row.Stocks) == (121200, -10, -0.98, 1.01e9, 10**6)
    assert (row.Market, row.MarketId, row.Date) == ("KOSPI", "STK", DAYS[0])
    assert frame[["Dept", "ChangeCode", "Rank"]].isna().all().all(), "원천이 주지 않는 열은 비운다"


@pytest.mark.parametrize("given", [KEY, "SYNTHETIC%2BKEY%2Fwith%3Dsymbols%3D%3D", f"  {KEY}\n"])
def test_encoded_and_plain_keys_are_sent_the_same(portal, monkeypatch, given):
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", given)
    _publish(portal, DAYS[:1])
    _fetch(DAYS[:1])
    assert portal.key == KEY


def _change(field, value):
    return lambda rows: rows[3].update({field: value})


@pytest.mark.parametrize("spoil", [
    _change("basDt", "20200102"), _change("clpr", ""), _change("clpr", "-5"), _change("vs", "NaN"),
    _change("mrktCtg", "NEW"), _change("srtnCd", "12"), _change("srtnCd", CODES[0]),
    lambda rows: rows[3].pop("trqu"), lambda rows: [r.update(trqu="") for r in rows],
    lambda rows: rows.__delitem__(slice(20, None)),                         # 일부만 게시된 날
    lambda rows: rows.extend(_portal_rows(DAYS[0], [f"{i:06d}" for i in range(300, 330)])),
    lambda rows: [r.update(mrktCtg="KONEX") for r in rows[:30]],            # 시장 구성이 다르다
])
def test_a_day_with_wrong_rows_is_refused(portal, spoil):
    _publish(portal, DAYS[:1])
    spoil(portal.rows[f"{DAYS[0]:%Y%m%d}"])
    assert _refusal() == "kr_official_invalid"


@pytest.mark.parametrize("pages, total", [((1,), 151), ((2,), 149), ((3,), 151), ((1, 2, 3), 151), ((1, 2, 3), 149)])
def test_row_count_must_match_and_stay_the_same_across_pages(portal, monkeypatch, pages, total):
    monkeypatch.setattr(kr_official, "PAGE_ROWS", 60)
    _publish(portal, DAYS[:1])
    for page in pages:
        portal.totals[(f"{DAYS[0]:%Y%m%d}", page)] = total
    assert _refusal() == "kr_official_invalid"


def test_a_day_without_any_neighbour_to_compare_is_refused(portal):
    _publish(portal, DAYS[:1])
    assert _refusal(stored=_rows(DAYS[0]).iloc[0:0]) == "kr_official_invalid"


@pytest.mark.parametrize("reply, code, calls", [
    (_Reply(200, _ERROR_XML.format(30).encode()), "kr_official_key_rejected", 1),
    (_Reply(401, b"Unauthorized"), "kr_official_key_rejected", 1),
    (_Reply(200, _ERROR_XML.format(22).encode()), "kr_official_unavailable", 1),     # 하루 한도
    (_Reply(200, _ERROR_XML.format(23).encode()), "kr_official_unavailable", 3),     # 초당 한도
    (_Reply(429, b""), "kr_official_unavailable", 3),
    (_Reply(503, b""), "kr_official_unavailable", 3),
    (_Reply(302, b""), "kr_official_unavailable", 1),                                # 따라가지 않는다
    (_Reply(200, b"<html>SECRET-BODY</html>"), "kr_official_invalid", 1),
    (_Reply(200, b'{"response":{"header":{"resultCode":"00"},"body":{}}}'), "kr_official_invalid", 1),
    (ConnectionError("synthetic"), "kr_official_unavailable", 3),
])
def test_source_failures_are_typed_and_retries_are_bounded(portal, reply, code, calls):
    portal.script = lambda day, page: reply
    assert _refusal() == code and len(portal.calls) == calls


def test_rate_limit_waits_and_then_succeeds(portal):
    _publish(portal, DAYS[:1])
    replies = [_Reply(200, _ERROR_XML.format(23).encode())]
    portal.script = lambda day, page: replies.pop() if replies else None
    assert len(_fetch(DAYS[:1])[0]) == len(CODES)
    assert kr_official.RETRY_WAITS[0] in portal.slept


def test_calls_and_time_are_bounded(portal, monkeypatch):
    _publish(portal, DAYS[:5])
    monkeypatch.setattr(kr_official, "PORTAL_MAX_CALLS", 2)
    frame, stopped = _fetch(DAYS[:5])
    assert len(portal.calls) == 2 and frame.Date.nunique() == 2 and stopped == "kr_official_unavailable"
    monkeypatch.setattr(kr_official, "PORTAL_MAX_CALLS", 200)
    monkeypatch.setattr(kr_official, "PORTAL_MAX_SECONDS", 100)
    clock = iter(range(0, 10_000, 40))
    monkeypatch.setattr(kr_official.time, "monotonic", lambda: next(clock))
    assert _fetch(DAYS[:5])[1] == "kr_official_unavailable"


@pytest.mark.parametrize("failure", [
    ConnectionError(f"https://apis.data.go.kr/x?serviceKey={KEY}"),
    _Reply(200, f"<html>{KEY} SECRET-BODY</html>".encode()), _Reply(500, KEY.encode()),
    _Reply(200, json.dumps({"response": {"header": {"resultCode": "00"}, "body": {
        "totalCount": 1, "items": {"item": [{"basDt": KEY}]}}}}).encode()),
])
def test_key_address_and_body_never_reach_logs_or_the_exception_chain(portal, caplog, failure):
    caplog.set_level(logging.DEBUG)
    portal.script = lambda day, page: failure
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_official.settle_year(YEAR, settle_from=DAYS[0])
    error = caught.value
    seen, queue = [], [error]
    while queue:                                                            # 숨긴 __context__ 까지 본다
        item = queue.pop()
        if item is not None and item not in seen:
            seen.append(item)
            queue += [item.__cause__, item.__context__]
    text = "".join(repr(e) + str(e) for e in seen) + caplog.text + "".join(
        traceback.format_exception(error)) + "".join(repr(r.__dict__) for r in caplog.records)
    for secret in ("SYNTHETIC", "SECRET-BODY", "serviceKey", "apis.data.go.kr"):
        assert secret not in text
    assert error.args[0] in execution_safety._ERROR_CODES


def test_key_never_reaches_the_public_log_through_the_real_http_stack(portal, monkeypatch, tmp_path, capsys):
    """가짜 응답으로는 requests·urllib3 가 남기는 요청 기록을 못 본다 — 실제 전송을 한 번 거친다."""
    import http.server
    import threading
    asked = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            asked.append(self.path)
            self.send_response(503)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *a):
            pass
    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    session = _REQUESTS_SESSION()
    session.trust_env = False
    monkeypatch.setattr(kr_official.requests, "get", session.get)
    monkeypatch.setattr(kr_official, "PORTAL_URL", f"http://127.0.0.1:{server.server_port}/x")
    root, http_log = logging.getLogger(), logging.getLogger("urllib3.connectionpool")
    factory, handlers, level, http_level = (logging.getLogRecordFactory(), root.handlers[:], root.level,
                                            http_log.level)
    raw = []
    monkeypatch.setattr(http_log, "handle", lambda record, _handle=http_log.handle: (
        raw.append(record.getMessage()), _handle(record)))
    try:
        for public in (False, True):                                        # 앞은 대조: 원래는 주소가 남는다
            if public:
                for handler in execution_safety.configure_logging(tmp_path / "public.log"):
                    handler.setLevel(logging.DEBUG)
                root.setLevel(logging.DEBUG)
            http_log.setLevel(logging.DEBUG)
            raw.clear()
            asked.clear()
            with pytest.raises(kr_collector.KrCollectionError):
                kr_official.settle_year(YEAR, settle_from=DAYS[0])
            assert len(asked) == 3 and "serviceKey=SYNTHETIC%2BKEY" in asked[0]
            assert raw and ("SYNTHETIC" in "".join(raw)) is not public
    finally:
        for handler in root.handlers[:]:
            if handler not in handlers:
                handler.close()
        root.handlers[:] = handlers
        root.setLevel(level)
        http_log.setLevel(http_level)
        logging.setLogRecordFactory(factory)
        server.shutdown()
        server.server_close()
    text = (tmp_path / "public.log").read_text(encoding="utf-8")
    text += "".join(capsys.readouterr())
    assert "application_event" in text and "kr_official_failed" in text
    for secret in ("SYNTHETIC", "serviceKey", "127.0.0.1", "symbols"):
        assert secret not in text


def test_a_slowly_shrinking_source_is_refused_against_the_stored_neighbours(portal):
    for i, day in enumerate(DAYS[1:5], start=1):                            # 날마다 약 4%씩 준다
        _publish(portal, [day], codes=CODES[:150 - 6 * i])
    frame, stopped = _fetch(DAYS[1:5], stored=_rows(DAYS[0]))
    assert stopped == "kr_official_invalid" and set(frame.Date) == {DAYS[1]}


@pytest.mark.parametrize("missing, volume, accepted", [(2, 100, False), (1, 100, True), (2, 0, True)])
def test_a_day_missing_stocks_that_traded_is_refused(portal, missing, volume, accepted):
    stored = pd.concat([_rows(d) for d in DAYS[:2]], ignore_index=True)
    stored.loc[stored.Code.isin(CODES[:missing]), "Volume"] = volume
    _publish(portal, DAYS[:1], codes=CODES[missing:])                       # 150종목의 1% = 1.5
    if accepted:
        assert len(_fetch(DAYS[:1], stored=stored)[0]) == 150 - missing
    else:
        assert _refusal(stored=stored) == "kr_official_invalid"


def _nodata(body):
    return _Reply(200, json.dumps({"response": {"header": {"resultCode": "03"}, **body}}).encode())


@pytest.mark.parametrize("body, empty", [
    ({}, True), ({"body": {"totalCount": 0, "items": ""}}, True),
    ({"body": {"totalCount": 5, "items": ""}}, False),
    ({"body": {"totalCount": 0, "items": {"item": [{"basDt": "x"}]}}}, False),
    ({"body": {"items": {"item": [{"basDt": "x"}]}}}, False),
])
def test_nodata_is_empty_only_when_nothing_came_with_it(portal, body, empty):
    portal.script = lambda day, page: _nodata(body)
    if empty:
        assert _fetch(DAYS[:1]) == (None, None)
    else:
        assert _refusal() == "kr_official_invalid"


# 언제 예비로 넘어가는가 ──────────────────────────────────────────────────────────

def _marcap(monkeypatch, frame):
    """marcap 대역. None 이면 404, 예외면 그대로 던진다."""
    def fetch(year, **k):
        if frame is None:
            raise kr_official.OfficialAbsent()
        if isinstance(frame, Exception):
            raise frame
        return frame
    monkeypatch.setattr(kr_official, "fetch_official_year", fetch)


def _source():
    return kr_db.file_metadata(YEAR)[kr_official.META_SOURCE].decode()


def _daily_run(monkeypatch, day=DAYS[5], **values):
    monkeypatch.setattr(kr_collector, "collect_daily", lambda: _rows(day, **values))
    kr_main.run_kr_daily(SimpleNamespace(dry_run=False, upload_drive=True), today=day.date())


@pytest.mark.parametrize("through", [1, 4])                                  # 뒤처짐 3거래일 / 0거래일
def test_fresh_marcap_never_calls_the_portal(portal, monkeypatch, caplog, through):
    caplog.set_level(logging.INFO)
    _publish(portal, DAYS, close=1500.0)
    _marcap(monkeypatch, _official(DAYS[:through + 1]))
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    assert portal.calls == [] and _source() == "FinanceData/marcap"
    assert kr_official.official_through(YEAR) == DAYS[through]
    [settled] = [r for r in caplog.records if r.msg == "kr_official_settled"]
    assert settled.public_metrics["kr_source"] == "official_marcap"


def test_missing_marcap_is_filled_from_the_day_after_the_boundary(portal, daily, monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:2]))
    _publish(portal, DAYS[:5], close=1012.0)
    _marcap(monkeypatch, None)
    _daily_run(monkeypatch)
    assert portal.asked() == [f"{d:%Y%m%d}" for d in DAYS[2:]], "확정된 날은 다시 묻지 않는다"
    saved = _saved()
    assert saved[saved.Date <= DAYS[1]].Close.eq(1010.0).all()
    assert saved[saved.Date.isin(DAYS[2:5])].Close.eq(1012.0).all()
    assert saved[saved.Date == DAYS[5]].Close.eq(1000.0).all(), "게시 전인 오늘은 잠정값"
    assert kr_official.official_through(YEAR) == DAYS[4] and _source() == kr_official.PORTAL_SOURCE_NAME
    settled = [r for r in caplog.records if r.msg == "kr_official_settled"][-1]
    assert settled.public_metrics["kr_source"] == "official_datago"
    assert daily.uploads == [[YEAR]]


def test_stale_marcap_keeps_its_days_and_the_portal_fills_the_rest(portal, monkeypatch, tmp_path):
    _publish(portal, DAYS[:5], close=1012.0)
    _marcap(monkeypatch, _official(DAYS[:1]))                                # 최신 DAYS[4] 보다 4거래일 뒤처짐
    path = tmp_path / "r.json"
    kr_main.run_kr_settle(_settle_args(report=str(path)))
    saved = _saved()
    assert saved[saved.Date == DAYS[0]].Close.eq(1010.0).all() and saved[saved.Date > DAYS[0]].Close.eq(1012.0).all()
    assert f"{DAYS[0]:%Y%m%d}" not in portal.asked()
    assert kr_official.official_through(YEAR) == DAYS[4] and _source() == kr_official.PORTAL_SOURCE_NAME
    [report] = _read_report(path)
    assert report["source"] == "official_marcap_datago"
    # 다음 실행: 경계 뒤만 묻고, 이미 채운 날을 '초과' 로 세거나 다시 쓰지 않는다
    before, portal.calls[:] = kr_db.local_path(YEAR).read_bytes(), []
    kr_main.run_kr_settle(_settle_args(report=str(path)))
    [report] = _read_report(path)
    assert portal.asked() == [f"{d:%Y%m%d}" for d in DAYS[5:]]
    assert kr_db.local_path(YEAR).read_bytes() == before
    kr_db.save_year(_rows(DAYS[5]), YEAR)
    _publish(portal, DAYS[5:6], close=1012.0)
    kr_main.run_kr_settle(_settle_args(report=str(path)))
    [report] = _read_report(path)
    assert report["changed_dates"] == [DAYS[5].date().isoformat()]
    assert report["reconcile"]["extra_dates"] == [] and report["reconcile"]["extra_rows"] == 0


@pytest.mark.parametrize("problem", ["invalid", "unavailable", "implausible"])
def test_rejected_or_unreachable_marcap_does_not_switch(portal, daily, monkeypatch, problem):
    _publish(portal, DAYS[:5])
    before = _saved()
    _marcap(monkeypatch, _official(DAYS[:1], close=5000.0) if problem == "implausible"
            else kr_collector.KrCollectionError(f"kr_official_{problem}"))
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        _daily_run(monkeypatch)
    assert caught.value.args[0] == ("kr_official_unavailable" if problem == "unavailable" else "kr_official_invalid")
    saved = _saved()
    pd.testing.assert_frame_equal(saved[saved.Date < DAYS[5]].reset_index(drop=True), before, check_dtype=False)
    assert daily.uploads == [[YEAR]], "잠정분은 게시된다"
    assert portal.calls == []


@pytest.mark.parametrize("marcap", ["missing", "stale"])
def test_without_a_key_nothing_changes(portal, daily, monkeypatch, marcap):
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", " ")
    _marcap(monkeypatch, None if marcap == "missing" else _official(DAYS[:1]))
    _daily_run(monkeypatch)
    assert portal.calls == [] and daily.uploads == [[YEAR]]
    assert kr_official.official_through(YEAR) == (None if marcap == "missing" else DAYS[0])
    kr_main.run_kr_settle(_settle_args())                                    # 수동도 조용히 끝난다(전과 같다)
    monkeypatch.setattr(kr_official, "STALE_AFTER_SESSIONS", 3)
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        _daily_run(monkeypatch)
    assert caught.value.args == ("kr_official_stale",)


def test_returning_marcap_wins_once_and_then_nothing_is_written(portal, monkeypatch):
    """두 원천의 값이 달라도 번갈아 덮어쓰지 않는다."""
    _publish(portal, DAYS[:5], close=1012.0)
    _marcap(monkeypatch, None)
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    assert _saved().Close.eq(1012.0).all()
    _marcap(monkeypatch, _official(DAYS[:3]))                                # 돌아왔지만 아직 뒤처짐
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0])
    saved = _saved()
    assert report["changed_dates"] == [d.date().isoformat() for d in DAYS[:3]]
    assert saved[saved.Date <= DAYS[2]].Close.eq(1010.0).all() and saved[saved.Date > DAYS[2]].Close.eq(1012.0).all()
    assert kr_official.official_through(YEAR) == DAYS[4], "경계가 뒤로 가지 않는다"
    before = kr_db.local_path(YEAR).read_bytes()
    for marcap in (_official(DAYS[:3]), None, _official(DAYS[:3]), _official(DAYS[:1])):   # 나왔다 사라졌다 해도
        _marcap(monkeypatch, marcap)
        assert kr_official.settle_year(YEAR, settle_from=DAYS[0])["written"] is False
    assert kr_db.local_path(YEAR).read_bytes() == before
    kr_db.save_year(_rows(DAYS[5]), YEAR)
    _marcap(monkeypatch, _official(DAYS[:6]))                                # 따라잡음
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    assert _saved().Close.eq(1010.0).all() and _source() == "FinanceData/marcap"
    assert kr_official.settle_year(YEAR, settle_from=DAYS[0])["written"] is False


def test_marcap_that_shrinks_does_not_hand_its_days_to_the_portal(portal, monkeypatch):
    _marcap(monkeypatch, _official(DAYS[:4]))
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    _publish(portal, DAYS[:5], close=1012.0)
    _marcap(monkeypatch, _official(DAYS[:1]))
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    saved = _saved()
    assert saved[saved.Date <= DAYS[3]].Close.eq(1010.0).all() and saved[saved.Date == DAYS[4]].Close.eq(1012.0).all()


# 포털이 막혔을 때 ───────────────────────────────────────────────────────────────

def test_a_hole_stops_the_boundary_and_fails_after_publishing(portal, daily, monkeypatch):
    _publish(portal, [DAYS[0], DAYS[1], DAYS[3]])
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        _daily_run(monkeypatch)
    assert caught.value.args == ("kr_official_gap",)
    assert daily.uploads == [[YEAR]] and daily.status is not None
    saved = _saved()
    assert kr_official.official_through(YEAR) == DAYS[1] and saved[saved.Date <= DAYS[1]].Close.eq(1010.0).all()
    assert saved[saved.Date > DAYS[1]].Close.eq(1000.0).all(), "빈 날 뒤는 받았어도 쓰지 않는다"


@pytest.mark.parametrize("problem", ["broken", "implausible"])
def test_portal_trouble_does_not_block_what_marcap_gave(portal, daily, monkeypatch, problem):
    _publish(portal, DAYS[:5], close=5000.0)
    if problem == "broken":
        portal.script = lambda day, page: _Reply(200, b"broken")
    _marcap(monkeypatch, _official(DAYS[:1]))
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        _daily_run(monkeypatch)
    assert caught.value.args == ("kr_official_invalid",) and daily.uploads == [[YEAR]]
    saved = _saved()
    assert saved[saved.Date == DAYS[0]].Close.eq(1010.0).all() and saved[saved.Date > DAYS[0]].Close.eq(1000.0).all()
    assert kr_official.official_through(YEAR) == DAYS[0] and _source() == "FinanceData/marcap"


def test_a_day_that_would_rewrite_everything_does_not_spoil_the_days_before_it(portal, daily, monkeypatch):
    _publish(portal, DAYS[:4])
    _publish(portal, DAYS[4:5], close=5000.0)
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        _daily_run(monkeypatch)
    assert caught.value.args == ("kr_official_invalid",)
    saved = _saved()
    assert saved[saved.Date <= DAYS[3]].Close.eq(1010.0).all() and saved[saved.Date == DAYS[4]].Close.eq(1000.0).all()
    assert kr_official.official_through(YEAR) == DAYS[3]


def test_missing_marcap_without_a_key_ends_before_reading_the_stored_file(portal, monkeypatch):
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", "")
    monkeypatch.setattr(kr_db, "load_year", lambda *a, **k: pytest.fail("저장본을 읽었다"))
    assert kr_official.settle_year(YEAR, settle_from=DAYS[0]) == {"year": YEAR, "absent": True, "written": False}


def test_traded_stocks_missing_from_an_accepted_day_are_counted_in_the_log(portal, caplog):
    caplog.set_level(logging.INFO)
    portal.rows.update(_Portal(DAYS[:2], lambda d: _portal_rows(d, codes=CODES[1:])).rows)
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    [used] = [r for r in caplog.records if r.msg == "kr_official_fallback_used"]
    assert used.public_metrics["kr_dates"] == 2 and used.public_metrics["kr_missing_traded"] == 2
    assert "kr_missing_traded=2" in execution_safety._format_metrics(used)


@pytest.mark.parametrize("volume", ["0", ""])
def test_a_day_whose_traded_stocks_come_without_volume_is_refused(portal, volume):
    _publish(portal, DAYS[:1])
    for row in portal.rows[f"{DAYS[0]:%Y%m%d}"][:5]:                        # 3.3% — 공란 한도(5%) 안
        row.update(trqu=volume, trPrc=volume)
    assert _refusal() == "kr_official_invalid"


def test_a_real_holiday_between_published_days_is_not_a_hole(portal, monkeypatch):
    """실제 KRX 달력: 2026-12-25(성탄절)·12-31(연말 휴장)은 묻지도 결손으로 보지도 않는다."""
    monkeypatch.undo()
    open_days = krx_calendar.trading_days(pd.Timestamp("2026-12-23").date(), pd.Timestamp("2027-01-04").date())
    assert [f"{d:%m%d}" for d in open_days] == ["1223", "1224", "1228", "1229", "1230", "0104"]


def test_nothing_published_yet_is_absent_and_writes_nothing(portal):
    before = kr_db.local_path(YEAR).read_bytes()
    assert kr_official.settle_year(YEAR, settle_from=DAYS[0])["absent"] is True
    assert kr_db.local_path(YEAR).read_bytes() == before


def test_a_later_floor_does_not_jump_the_boundary_over_unchecked_days(portal):
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:1]))
    _publish(portal, DAYS[:5], close=1012.0)
    kr_official.settle_year(YEAR, settle_from=DAYS[3])
    assert kr_official.official_through(YEAR) == DAYS[0] and _source() == "FinanceData/marcap"
    assert _saved()[lambda f: f.Date == DAYS[4]].Close.eq(1012.0).all()


def test_a_later_floor_with_marcap_and_portal_does_not_confirm_the_skipped_day(portal, monkeypatch):
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:1]))
    kr_db.save_year(_rows(DAYS[5]), YEAR)
    _publish(portal, DAYS[:6], close=1012.0)
    _marcap(monkeypatch, _official(DAYS[:2]))
    kr_official.settle_year(YEAR, settle_from=DAYS[2])                       # DAYS[1] 은 하한 앞이라 그대로다
    assert _saved()[lambda f: f.Date == DAYS[1]].Close.eq(1000.0).all()
    assert kr_official.official_through(YEAR) == DAYS[0] and _source() == "FinanceData/marcap"
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    assert kr_official.official_through(YEAR) == DAYS[5] and _saved()[lambda f: f.Date == DAYS[1]].Close.eq(1010.0).all()


def test_one_run_fills_a_bounded_number_of_days_oldest_first(portal, monkeypatch):
    monkeypatch.setattr(kr_official, "PORTAL_MAX_SESSIONS", 2)
    _publish(portal, DAYS[:5])
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    assert portal.asked() == [f"{d:%Y%m%d}" for d in DAYS[:2]] and kr_official.official_through(YEAR) == DAYS[1]


@pytest.mark.parametrize("drops, code", [
    (dict(drop_closed_dates=DAYS[2].date().isoformat()), "kr_closed_session_unverified"),
    (dict(drop_prelisting_keys=f"{CODES[0]}:{DAYS[2].date().isoformat()}"), "kr_prelisting_row_unverified")])
def test_rows_are_never_dropped_on_the_portals_word(portal, drops, code):
    _publish(portal, DAYS[:5])
    before = kr_db.local_path(YEAR).read_bytes()
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_main.run_kr_settle(_settle_args(**drops))
    assert caught.value.args == (code,) and kr_db.local_path(YEAR).read_bytes() == before


# 확정된 날을 잠정값이 덮는가 ──────────────────────────────────────────────────────

def _backfill(monkeypatch, days):
    yahoo = pd.concat([_rows(d, close=990.0) for d in days], ignore_index=True)
    monkeypatch.setattr(kr_collector, "collect_backfill", lambda *a, **k: yahoo)
    kr_main.run_kr_backfill(SimpleNamespace(dry_run=False, upload_drive=True, start_date=days[0].date().isoformat(),
                                            end_date=days[-1].date().isoformat()))


def test_days_the_portal_confirmed_are_not_overwritten(portal, monkeypatch):
    _publish(portal, DAYS[:4])
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    _backfill(monkeypatch, DAYS[1:5])
    saved = _saved()
    assert saved[saved.Date <= DAYS[3]].Close.eq(1010.0).all() and saved[saved.Date == DAYS[4]].Close.eq(990.0).all()
    _daily_run(monkeypatch, DAYS[3], close=999.0)                            # 원천이 지난 세션을 다시 줌
    assert _saved()[lambda f: f.Date == DAYS[3]].Close.eq(1010.0).all()


def _confirm_with_marcap(monkeypatch, days=DAYS[:4]):
    _marcap(monkeypatch, _official(days))
    kr_official.settle_year(YEAR, settle_from=DAYS[0])


def test_marcap_values_survive_the_run_in_which_marcap_disappears(portal, daily, monkeypatch):
    """확정분을 되돌려 줄 marcap 이 바로 이번 실행부터 없다 — 원천 표시가 marcap 이어도 지킨다."""
    _confirm_with_marcap(monkeypatch, DAYS[:2])
    _publish(portal, DAYS[:3], close=1012.0)
    _marcap(monkeypatch, None)
    _backfill(monkeypatch, DAYS[1:3])
    saved = _saved()
    assert saved[saved.Date <= DAYS[1]].Close.eq(1010.0).all() and saved[saved.Date == DAYS[2]].Close.eq(1012.0).all()


@pytest.mark.parametrize("problem", ["unavailable", "implausible", "short"])
def test_confirmed_values_survive_a_marcap_that_cannot_restore_them(portal, monkeypatch, problem):
    _confirm_with_marcap(monkeypatch)
    _marcap(monkeypatch, {"unavailable": kr_collector.KrCollectionError("kr_official_unavailable"),
                          "implausible": _official(DAYS[:4], close=5000.0), "short": _official(DAYS[:1])}[problem])
    try:
        _backfill(monkeypatch, DAYS[1:4])
    except kr_collector.KrCollectionError:
        assert problem != "short"
    assert _saved()[lambda f: f.Date <= DAYS[3]].Close.eq(1010.0).all()


def test_a_healthy_marcap_leaves_the_same_file_with_and_without_a_key(portal, monkeypatch):
    """marcap 이 정상이면 백필 행은 걸러지지 않고 전과 같은 길을 간다."""
    def result(value):
        kr_db.local_path(YEAR).unlink()
        kr_db.save_year(pd.concat([_rows(d) for d in DAYS[:5]], ignore_index=True), YEAR)
        monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", value)
        _confirm_with_marcap(monkeypatch)
        frame = _rows(DAYS[1], close=990.0)
        assert kr_official.without_confirmed(frame, kr_official.fetch_once()) is frame
        _backfill(monkeypatch, DAYS[1:5])
        data = kr_db.load_year(YEAR, strict=True)
        meta = kr_db.file_metadata(YEAR)
        meta[kr_official.META_LOG] = [{k: v for k, v in e.items() if k != "at"}
                                      for e in json.loads(meta[kr_official.META_LOG])]
        return data, {k: v for k, v in meta.items() if k.startswith(b"kr_")}
    frame, meta = result(KEY)
    plain, plain_meta = result("")
    pd.testing.assert_frame_equal(frame, plain)
    assert meta == plain_meta and portal.calls == []


def test_only_rows_already_stored_are_protected(portal, monkeypatch):
    """확정 구간에 빠져 있던 종목은 백필이 채울 수 있어야 한다."""
    hole = _saved()
    hole = hole[~((hole.Date == DAYS[1]) & (hole.Code == CODES[0]))]
    kr_db.local_path(YEAR).unlink()
    kr_db.save_year(hole, YEAR)
    portal.rows.update(_Portal(DAYS[:4], lambda d: _portal_rows(d, codes=CODES[1:])).rows)
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    assert kr_official.official_through(YEAR) == DAYS[3]
    _backfill(monkeypatch, DAYS[1:3])
    saved = _saved()[lambda f: f.Date == DAYS[1]].set_index("Code").Close
    assert saved[CODES[0]] == 990.0 and saved.drop(CODES[0]).eq(1010.0).all()


def test_dates_before_the_floor_are_not_protected(portal, monkeypatch):
    """하한 이전은 정정한 적이 없다 — 확정 경계보다 앞이라는 이유로 백필을 막지 않는다."""
    monkeypatch.setattr(config, "KR_OFFICIAL_SETTLE_FROM", DAYS[2].date().isoformat())
    _publish(portal, DAYS[:4])
    kr_official.settle_year(YEAR, settle_from=DAYS[2])
    assert kr_official.official_through(YEAR) == DAYS[3]
    _backfill(monkeypatch, DAYS[:4])
    saved = _saved()
    assert saved[saved.Date <= DAYS[1]].Close.eq(990.0).all()
    assert saved[saved.Date.isin(DAYS[2:4])].Close.eq(1010.0).all()


def test_without_a_key_nothing_is_protected(portal, monkeypatch):
    _publish(portal, DAYS[:4])
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", "")
    _backfill(monkeypatch, DAYS[1:2])
    assert _saved()[lambda f: f.Date == DAYS[1]].Close.eq(990.0).all()


def test_a_backfill_with_nothing_left_still_settles_but_is_not_recorded(portal, daily, monkeypatch):
    _publish(portal, DAYS[:4], close=1012.0)
    _marcap(monkeypatch, None)
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    _publish(portal, DAYS[4:5], close=1012.0)
    _backfill(monkeypatch, DAYS[1:3])
    saved = _saved()
    assert saved[saved.Date <= DAYS[4]].Close.eq(1012.0).all(), "남은 행이 없어도 정정은 돈다"
    assert daily.uploads == [[YEAR]] and daily.status is None


def test_marcap_that_catches_up_to_the_same_day_takes_the_boundary_back(portal, monkeypatch):
    _publish(portal, DAYS[:5])
    _marcap(monkeypatch, None)
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    assert _source() == kr_official.PORTAL_SOURCE_NAME
    _marcap(monkeypatch, kr_official.validate_official(_saved(), YEAR))      # 값까지 같아 고칠 행이 없다
    assert kr_official.settle_year(YEAR, settle_from=DAYS[0])["rows_replaced"] == 0
    assert _source() == "FinanceData/marcap" and kr_official.official_through(YEAR) == DAYS[4]
    assert kr_official.settle_year(YEAR, settle_from=DAYS[0])["written"] is False


# 1월: 두 연도 ──────────────────────────────────────────────────────────────────

@pytest.fixture
def january(portal, daily, monkeypatch):
    """1월 첫 주 kr-daily: 전년도 12월 거래일 15개는 잠정, 올해는 막 시작."""
    december = list(pd.bdate_range(f"{YEAR}-12-01", periods=15))
    today = pd.bdate_range(f"{YEAR + 1}-01-04", periods=1)[0]
    monkeypatch.setattr(kr_official, "_today", lambda: today.date())
    from datetime import datetime, timezone
    monkeypatch.setattr(kr_official, "datetime", SimpleNamespace(
        now=lambda tz=None: datetime(YEAR + 1, 1, 5, tzinfo=timezone.utc)))
    monkeypatch.setattr(config, "KR_OFFICIAL_SETTLE_FROM", december[0].date().isoformat())
    monkeypatch.setattr(kr_main, "_fill_gap_from_source", lambda days, *a, **k: [])
    kr_db.local_path(YEAR).unlink()
    same = dict(Rank=pd.array([1] * len(CODES), dtype="Int64"), ChangeCode="3")
    kr_db.save_year(pd.concat([_rows(d).assign(**same) for d in december]), YEAR,
                    file_metadata={kr_official.META_THROUGH: december[0].date().isoformat().encode()})

    def run(official):
        monkeypatch.setattr(kr_collector, "collect_daily", lambda: _rows(today))
        monkeypatch.setattr(kr_official, "fetch_official_year", official)
        kr_main.run_kr_daily(SimpleNamespace(dry_run=False, upload_drive=True), today=today.date())
    return SimpleNamespace(run=run, december=december, same=same)


def _absent(year, **k):
    raise kr_official.OfficialAbsent()


def test_january_reports_last_years_unsettled_days(january, daily):
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        january.run(_absent)
    assert caught.value.args == ("kr_official_stale",)
    assert daily.uploads == [[YEAR + 1]] and daily.status is not None


def _same_as_stored(january, days):
    official = pd.concat([_rows(d).assign(**january.same) for d in days], ignore_index=True)
    return lambda year, **k: official if year == YEAR else _absent(year)


def test_january_remembers_what_marcap_verified_last_year(january, portal, daily):
    """값이 모두 같아 고칠 행이 없어도 경계는 남긴다 — 안 남기면 다음 실행의 포털이 그 날들을 다시 바꾼다."""
    january.run(_same_as_stored(january, january.december))
    assert kr_official.official_through(YEAR) == january.december[-1] and _source() == "FinanceData/marcap"
    assert daily.uploads == [[YEAR, YEAR + 1]]
    before = kr_db.local_path(YEAR).read_bytes()
    _publish(portal, january.december, close=1012.0)
    january.run(_absent)
    assert kr_db.load_year(YEAR, strict=True).Close.eq(1000.0).all()
    assert kr_db.local_path(YEAR).read_bytes() == before


def test_a_closed_year_is_not_rewritten_without_a_key(january, monkeypatch, daily):
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", "")
    before = kr_db.local_path(YEAR).read_bytes()
    january.run(_same_as_stored(january, january.december))
    assert kr_db.local_path(YEAR).read_bytes() == before and daily.uploads == [[YEAR + 1]]


def test_the_last_days_of_december_are_filled_in_january(january, portal):
    """전년도 파일 안에서만 재면 하루 뒤처짐이라 1월 내내 예비로 넘어가지 않는다."""
    *settled, last = january.december
    _publish(portal, [last], close=1012.0)
    january.run(_same_as_stored(january, settled))
    saved = kr_db.load_year(YEAR, strict=True)
    assert saved[saved.Date == last].Close.eq(1012.0).all() and kr_official.official_through(YEAR) == last
    assert min(portal.asked()) == f"{last:%Y%m%d}"


def test_january_without_a_key_watches_only_this_year(january, monkeypatch):
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", "")
    january.run(_absent)                                                     # 예비를 만들기 전과 같다


@pytest.mark.parametrize("limit, value, expected", [("PORTAL_MAX_CALLS", 4, 4), ("PORTAL_MAX_SESSIONS", 15, 15),
                                                    ("PORTAL_MAX_SECONDS", 100, 3)])
def test_two_years_share_one_budget(january, portal, monkeypatch, limit, value, expected):
    monkeypatch.setattr(kr_official, limit, value)
    clock = [0.0]
    monkeypatch.setattr(kr_official.time, "monotonic", lambda: clock[0])

    def tick(day, page):
        clock[0] += 40
    if limit == "PORTAL_MAX_SECONDS":
        portal.script = tick
    _publish(portal, january.december)
    if limit == "PORTAL_MAX_SESSIONS":                                      # 나눠 받는 것이지 실패가 아니다
        january.run(_absent)
    else:
        with pytest.raises(kr_collector.KrCollectionError):
            january.run(_absent)
    assert len(portal.calls) == expected


def test_time_spent_on_marcap_counts_and_waits_never_pass_the_deadline(portal, monkeypatch):
    clock, timeouts = [0.0], []
    monkeypatch.setattr(kr_official.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(kr_official.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    monkeypatch.setattr(kr_official, "PORTAL_MAX_SECONDS", 100)

    def slow_marcap(year, **k):
        clock[0] += 90
        raise kr_official.OfficialAbsent()
    monkeypatch.setattr(kr_official, "fetch_official_year", slow_marcap)

    def get(url, *, timeout, **k):
        timeouts.append(timeout)
        return _Reply(503, b"")
    monkeypatch.setattr(kr_official.requests, "get", get)
    _, error = kr_main._settle_official_years([YEAR], settle_from=DAYS[0], apply=True)
    assert error.args == ("kr_official_unavailable",)
    assert len(timeouts) == 2, "90.1초에 묻고 3초 뒤 다시 — 다음 10초 대기는 기한을 넘는다"
    assert clock[0] < 100 and all(max(t) < 10 for t in timeouts)


def test_only_the_steps_that_settle_receive_the_key():
    holders = []
    for path in sorted((Path(config.__file__).parent / ".github" / "workflows").glob("*.yml")):
        head, *steps = path.read_text(encoding="utf-8").split("\n      - ")
        assert "DATA_GO_KR" not in head, "워크플로·잡 전체 env 로 넘기지 않는다"
        holders += [(path.name, step.splitlines()[0]) for step in steps if "secrets.DATA_GO_KR_SERVICE_KEY" in step]
    assert holders == [("kr-backfill.yml", "name: KR Backfill"), ("kr-daily.yml", "name: KR Daily Snapshot")]


# Drive 에서 내려받아도 확정 경계·정정 이력이 남는가 (2027-01-01) ──────────────────────

class _Drive:
    """원격 파일을 그대로 복사해 주는 업로더 대역. 받은 횟수를 센다."""

    def __init__(self, folder):
        self.folder, self.asked = folder, []
        folder.mkdir()

    def take(self, year=YEAR):
        """로컬 파일을 원격으로 옮긴다(로컬에는 없어진다)."""
        shutil.move(kr_db.local_path(year), self.folder)

    def download(self, remote, name, destination):
        self.asked.append(name)
        if not (self.folder / name).exists():
            raise FileNotFoundError
        shutil.copy(self.folder / name, destination)

    def download_all_state(self, remote, directory, extensions):
        for path in self.folder.iterdir():
            shutil.copy(path, directory)
        return "ok"


def _write(days, through=None, source="FinanceData/marcap", codes=CODES, **values):
    """days 를 담은 로컬 파일을 새로 만든다. through 가 있으면 그 날까지 확정된 파일이다."""
    kr_db.local_path(YEAR).unlink(missing_ok=True)
    kr_db.save_year(pd.concat([_rows(d, codes, **values) for d in days], ignore_index=True), YEAR,
                    file_metadata=None if through is None else {
                        kr_official.META_THROUGH: through.date().isoformat().encode(),
                        kr_official.META_SOURCE: source.encode(), kr_official.META_LOG: b'[{"at":"old"}]'})


def _fetch_once(drive):
    assert kr_db.download_year_state(YEAR, drive) == "ok"


def _fetch_everything(drive):
    assert kr_db.download_all(drive) == "ok"


_FETCHES = pytest.mark.parametrize("fetch", [_fetch_once, _fetch_everything])


@_FETCHES
def test_every_download_keeps_the_rows_and_the_metadata(db, tmp_path, fetch):
    drive = _Drive(tmp_path / "drive")
    _write(DAYS[:5], DAYS[3])
    rows, meta = _saved(), kr_db.file_metadata(YEAR)
    drive.take()
    for _ in range(3):
        fetch(drive)
        pd.testing.assert_frame_equal(_saved(), rows)
        assert kr_db.file_metadata(YEAR) == meta


@_FETCHES
@pytest.mark.parametrize("local, remote, expected", [(1, 3, 1), (3, 1, 1), (3, None, None), (None, 3, 3), (None, None, None)])
def test_the_earlier_boundary_wins(db, tmp_path, fetch, local, remote, expected):
    """겹치는 행은 원격 것을 쓴다 — 원격에 경계가 없으면 로컬 경계로 확정이라 하지 않는다."""
    def day(i):
        return None if i is None else DAYS[i]
    drive = _Drive(tmp_path / "drive")
    _write(DAYS[:5], day(remote), "remote", close=1002.0)
    drive.take()
    _write(DAYS[:5], day(local), "local", close=1001.0)
    fetch(drive)
    assert _saved().Close.eq(1002.0).all() and kr_official.official_through(YEAR) == day(expected)
    if expected is not None:
        assert _source() == ("local" if local == expected else "remote"), "원천 표시는 그 경계를 올린 쪽"
        assert kr_db.file_metadata(YEAR)[kr_official.META_LOG] == b'[{"at":"old"}]'
    else:
        assert not {kr_official.META_THROUGH, kr_official.META_SOURCE} & set(kr_db.file_metadata(YEAR))


@_FETCHES
@pytest.mark.parametrize("day, expected", [(2, 1), (0, None), (4, 3)])
def test_local_only_rows_are_never_shown_as_confirmed(db, tmp_path, fetch, day, expected):
    """원격이 모르는 로컬 행이 확정 구간에 끼면 그 앞에서 경계를 멈춘다. 경계 뒤의 행은 상관없다."""
    drive = _Drive(tmp_path / "drive")
    _write(DAYS[:5], DAYS[3])
    drive.take()
    _write([DAYS[day]], codes=["999999"])
    fetch(drive)
    assert "999999" in set(_saved().Code) and len(_saved()) == 5 * len(CODES) + 1
    assert kr_official.official_through(YEAR) == (None if expected is None else DAYS[expected])


def test_an_unreadable_boundary_is_not_carried_over(db, tmp_path):
    drive = _Drive(tmp_path / "drive")
    _write(DAYS[:5], DAYS[3])
    kr_db.save_year(_rows(DAYS[0]), YEAR, file_metadata={kr_official.META_THROUGH: b"broken"})
    drive.take()
    _write(DAYS[:5], DAYS[1])
    _fetch_once(drive)
    assert kr_official.official_through(YEAR) is None


@pytest.mark.parametrize("key", [KEY, ""])
@pytest.mark.parametrize("marcap", ["정상", "404"])
def test_the_first_january_run_keeps_last_years_confirmed_days(january, portal, monkeypatch, tmp_path, key, marcap):
    """새해 첫 실행을 Drive 다운로드까지 그대로 돌린다. 전년도 파일은 12번째 거래일까지 확정돼 있다.

    고치기 전에는 전년도를 두 번 받으면서 경계가 사라져, marcap 이 없는 날 포털이 확정된 날들을
    처음부터 다시 물어 덮어썼다.
    """
    december, settled = january.december, january.december[11]
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", key)
    frame = kr_db.load_year(YEAR, strict=True)
    kr_db.local_path(YEAR).unlink()
    kr_db.save_year(frame, YEAR, file_metadata={kr_official.META_THROUGH: settled.date().isoformat().encode(),
                                                kr_official.META_SOURCE: b"FinanceData/marcap",
                                                kr_official.META_LOG: b'[{"at": "old"}]'})
    drive = _Drive(tmp_path / "drive")
    drive.take()
    monkeypatch.setattr(kr_db, "ensure_year_baselines",
                        lambda years, download=False: _REAL_BASELINES(years, download=download, uploader=drive))
    _publish(portal, december, close=1012.0)
    january.run(_same_as_stored(january, december) if marcap == "정상" else _absent)
    assert drive.asked == [f"marcap-{YEAR + 1}.parquet", f"marcap-{YEAR}.parquet"], "연도마다 한 번만 받는다"
    saved = kr_db.load_year(YEAR, strict=True)
    pd.testing.assert_frame_equal(saved[saved.Date <= settled], frame[frame.Date <= settled], check_dtype=False)
    assert kr_official.official_through(YEAR) == (december[-1] if key else settled)
    assert json.loads(kr_db.file_metadata(YEAR)[kr_official.META_LOG])[0] == {"at": "old"}
    if key and marcap == "404":
        assert portal.asked()[0] == f"{december[12]:%Y%m%d}", "확정된 날은 다시 묻지 않는다"
        assert saved[saved.Date > settled].Close.eq(1012.0).all()


def test_last_year_is_asked_again_when_the_first_attempt_failed(january, monkeypatch):
    states = iter(["failed", "ok"])
    asked = []

    def ensure(years, **k):
        asked.extend(years)
        return {y: next(states) if y == YEAR else "ok" for y in years}
    monkeypatch.setattr(kr_db, "ensure_year_baselines", ensure)
    january.run(_same_as_stored(january, january.december))
    assert asked.count(YEAR) == 2 and kr_official.official_through(YEAR) == january.december[-1]


# marcap 이 중간 거래일을 빠뜨리면 그 앞에서 경계를 멈춘다 (2027-01-01) ────────────────────

@pytest.mark.parametrize("key", [KEY, ""])
def test_marcap_with_a_missing_day_does_not_confirm_it(portal, monkeypatch, key):
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", key)
    _confirm_with_marcap(monkeypatch, DAYS[:2])
    holed = _official([DAYS[0], DAYS[1], DAYS[3]])
    _marcap(monkeypatch, holed)
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0])
    saved = _saved()
    assert saved[saved.Date == DAYS[3]].Close.eq(1010.0).all(), "받은 날의 값은 정정한다"
    assert saved[saved.Date == DAYS[2]].Close.eq(1000.0).all()
    assert report["official_through"] == kr_official.official_through(YEAR) == DAYS[1]
    assert kr_official.provisional_sessions(YEAR, settle_from=DAYS[0]) == 3
    assert kr_official.settle_year(YEAR, settle_from=DAYS[0])["written"] is False, "빠진 채여도 멱등"
    _marcap(monkeypatch, _official(DAYS[:4]))
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    assert kr_official.official_through(YEAR) == DAYS[3] and _saved()[lambda f: f.Date <= DAYS[3]].Close.eq(1010.0).all()
    _marcap(monkeypatch, holed)                                              # 이미 확정한 날이 원천에서만 빠졌다
    assert kr_official.settle_year(YEAR, settle_from=DAYS[0])["written"] is False
    assert kr_official.official_through(YEAR) == DAYS[3] and portal.calls == []


@pytest.mark.parametrize("missing, expected", [(0, None), (2, 1)])
def test_a_missing_day_without_an_earlier_boundary(portal, monkeypatch, missing, expected):
    _marcap(monkeypatch, _official([d for i, d in enumerate(DAYS[:4]) if i != missing]))
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    assert kr_official.official_through(YEAR) == (None if expected is None else DAYS[expected])


@pytest.mark.parametrize("closed", ["늦게 지정된 임시공휴일", "달력에 있는 휴장일의 복사 행"])
def test_a_day_that_was_no_session_does_not_hold_the_boundary(portal, daily, monkeypatch, closed):
    """달력이 모르는 휴장일은 저장본에도 없다. 달력이 아는 휴장일은 저장본에 복사 행이 있어도 거래일이 아니다."""
    if closed.startswith("늦게"):
        kr_db.local_path(YEAR).unlink()
        kr_db.save_year(pd.concat([_rows(d) for d in DAYS[:5] if d != DAYS[1]]), YEAR)
    else:
        monkeypatch.setattr(krx_calendar, "session_status", lambda day: (
            ("closed", "휴장") if day == DAYS[1].date() else _weekdays_open(day)))
    monkeypatch.setattr(kr_official, "STALE_AFTER_SESSIONS", 3)
    _marcap(monkeypatch, _official([DAYS[0], DAYS[2], DAYS[3]]))
    _daily_run(monkeypatch)                                                  # 멈추면 여기서 kr_official_stale 이 난다
    assert kr_official.official_through(YEAR) == DAYS[3] and daily.uploads == [[YEAR]]


# marcap 이 끝내 채우지 않는 중간 거래일은 포털로 채운다 (2027-01-01) ─────────────────────

def test_a_day_marcap_skipped_is_filled_from_the_portal(portal, daily, monkeypatch):
    monkeypatch.setattr(kr_official, "FALLBACK_AFTER_SESSIONS", 1)
    _confirm_with_marcap(monkeypatch, DAYS[:1])
    portal.calls[:] = []
    _publish(portal, DAYS[:5], close=1012.0)
    _marcap(monkeypatch, _official([DAYS[0], DAYS[2], DAYS[3], DAYS[4]]))
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0])
    saved = _saved()
    assert portal.asked() == [f"{DAYS[1]:%Y%m%d}"], "건너뛴 날만 묻는다"
    assert saved[saved.Date == DAYS[1]].Close.eq(1012.0).all()
    assert saved[saved.Date.isin(DAYS[2:5])].Close.eq(1010.0).all()
    assert kr_official.official_through(YEAR) == DAYS[4] and _source() == "FinanceData/marcap"
    assert report["source"] == "official_marcap_datago" and report["reconcile"]["extra_dates"] == []
    before, portal.calls[:] = kr_db.local_path(YEAR).read_bytes(), []
    assert kr_official.settle_year(YEAR, settle_from=DAYS[0])["written"] is False
    assert portal.calls == [] and kr_db.local_path(YEAR).read_bytes() == before
    monkeypatch.setattr(kr_collector, "collect_daily", lambda: _rows(DAYS[1], close=999.0))
    kr_main.run_kr_daily(SimpleNamespace(dry_run=False, upload_drive=True), today=DAYS[1].date())
    assert _saved()[lambda f: f.Date == DAYS[1]].Close.eq(1012.0).all(), "채운 날을 잠정값이 덮지 않는다"


@pytest.mark.parametrize("wait, asked", [(3, False), (2, True)])             # DAYS[1] 뒤로 정확히 3거래일
def test_a_day_marcap_skipped_recently_is_left_to_marcap(portal, monkeypatch, wait, asked):
    monkeypatch.setattr(kr_official, "FALLBACK_AFTER_SESSIONS", wait)
    _publish(portal, DAYS[:5], close=1012.0)
    _marcap(monkeypatch, _official([DAYS[0], DAYS[2], DAYS[3], DAYS[4]]))
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    assert bool(portal.calls) is asked
    assert kr_official.official_through(YEAR) == DAYS[4 if asked else 0]


def test_a_day_skipped_just_before_year_end_is_filled_in_january(january, portal):
    """전년도 파일 안에서만 세면 뒤로 1거래일뿐이라 해가 바뀌어도 채우지 못한다."""
    *_, skipped, last = january.december
    _publish(portal, [skipped], close=1012.0)
    january.run(_same_as_stored(january, [d for d in january.december if d != skipped]))
    saved = kr_db.load_year(YEAR, strict=True)
    assert saved[saved.Date == skipped].Close.eq(1012.0).all()
    assert kr_official.official_through(YEAR) == last


@pytest.mark.parametrize("given, through", [(False, 0), (True, 4)])
def test_a_stale_marcap_with_a_skipped_day(portal, monkeypatch, given, through):
    """뒤쪽은 포털로 채우되, 건너뛴 날을 못 받았으면 경계는 그 앞에 둔다."""
    monkeypatch.setattr(kr_official, "FALLBACK_AFTER_SESSIONS", 1)
    _publish(portal, DAYS[1:5] if given else DAYS[3:5], close=1012.0)
    _marcap(monkeypatch, _official([DAYS[0], DAYS[2]]))
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    saved = _saved()
    assert saved[saved.Date.isin(DAYS[3:5])].Close.eq(1012.0).all()
    assert saved[saved.Date == DAYS[1]].Close.eq(1012.0 if given else 1000.0).all()
    assert kr_official.official_through(YEAR) == DAYS[through]


def test_a_skipped_day_the_portal_lacks_keeps_the_boundary_without_failing(portal, monkeypatch):
    monkeypatch.setattr(kr_official, "FALLBACK_AFTER_SESSIONS", 1)
    _publish(portal, DAYS[2:5], close=1012.0)
    _marcap(monkeypatch, _official([DAYS[0], DAYS[2], DAYS[3], DAYS[4]]))
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0])
    assert report["stopped"] is None and kr_official.official_through(YEAR) == DAYS[0]
    assert _saved()[lambda f: f.Date == DAYS[1]].Close.eq(1000.0).all()


def test_an_unknown_holiday_does_not_stop_the_boundary_after_filling(portal, monkeypatch):
    monkeypatch.setattr(kr_official, "FALLBACK_AFTER_SESSIONS", 1)
    kr_db.local_path(YEAR).unlink()
    kr_db.save_year(pd.concat([_rows(d) for d in DAYS[:5] if d != DAYS[1]]), YEAR)
    _publish(portal, [DAYS[2]], close=1012.0)
    _marcap(monkeypatch, _official([DAYS[0], DAYS[3], DAYS[4]]))
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    assert portal.asked() == [f"{DAYS[2]:%Y%m%d}"]
    assert kr_official.official_through(YEAR) == DAYS[4]


# 공식이 0 으로 준 칸 ──────────────────────────────────────────────────────────────

def _ranked(day, marcaps, codes=CODES[:3], **values):
    return _rows(day, codes, **values).assign(Marcap=marcaps)


_ORDINARY_DTYPES = {
    **dict.fromkeys(kr_db.SCHEMA_COLS, "object"), **dict.fromkeys(["Stocks", "Rank"], "Int64"),
    **dict.fromkeys(["Close", "Changes", "ChangesRatio", "Amount", "Open", "High", "Low", "Marcap"], "float64"),
    "Volume": "int64", "Date": "datetime64[ns]"}


@pytest.mark.parametrize("zero", [0.0, float("nan")])
def test_rank_uses_the_market_cap_that_will_be_stored(db, zero):
    db.save_year(_ranked(DAYS[0], [200e8, 100e8, 50e8]), YEAR)
    official = kr_official.validate_official(_ranked(DAYS[0], [zero, 100e8, 50e8], close=1010.0), YEAR)
    official.loc[0, "Stocks"] = 0
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)
    saved = _saved()
    assert saved.Marcap.tolist() == [200e8, 100e8, 50e8] and saved.Rank.tolist() == [1, 2, 3]
    assert saved.Stocks.eq(10 ** 6).all() and saved.Close.eq(1010.0).all()
    assert kr_official.settle_year(YEAR, settle_from=DAYS[0], official=official)["written"] is False


def test_an_ordinary_settlement_stores_exactly_the_expected_frame(db):
    """행·값·열·자료형을 통째로 고정한다 — 0 처리나 경계 규칙이 정상 자료를 바꾸면 여기서 걸린다."""
    db.save_year(pd.concat([_ranked(d, [3e9, 2e9, 1e9]) for d in DAYS[:3]], ignore_index=True), YEAR)
    official = pd.concat([_ranked(d, [1e9, 2e9, 3e9], close=1010.0, volume=120) for d in DAYS[:2]], ignore_index=True)
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=kr_official.validate_official(official, YEAR))
    settled = official.assign(ChangeCode="3", Rank=pd.array([3, 2, 1] * 2, dtype="Int64"))
    expected = pd.concat([settled, _ranked(DAYS[2], [3e9, 2e9, 1e9])], ignore_index=True)[kr_db.SCHEMA_COLS]
    saved = _saved()
    pd.testing.assert_frame_equal(saved, expected, check_exact=True, check_dtype=False)
    assert saved.dtypes.astype(str).to_dict() == _ORDINARY_DTYPES
    assert kr_official.official_through(YEAR) == DAYS[1]


def test_a_traded_stock_the_portal_gives_as_untraded_keeps_its_stored_row(portal, caplog):
    caplog.set_level(logging.INFO)
    _publish(portal, DAYS[:2], close=1012.0)
    portal.rows[f"{DAYS[0]:%Y%m%d}"][0].update(trqu="0", trPrc="0", mkp="0", hipr="0", lopr="0")
    before = _saved()
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    saved = _saved()
    first = (saved.Date == DAYS[0]) & (saved.Code == CODES[0])
    kept = kr_db.SCHEMA_COLS[:-2] + ["Date"]                                 # 순위는 그날 전체로 다시 매긴다
    pd.testing.assert_frame_equal(saved.loc[first, kept], before.loc[first, kept], check_dtype=False)
    assert saved[(saved.Date <= DAYS[1]) & ~first].Close.eq(1012.0).all()
    assert kr_official.official_through(YEAR) == DAYS[1]
    [used] = [r for r in caplog.records if r.msg == "kr_official_fallback_used"]
    assert used.public_metrics["kr_missing_traded"] == 1


def test_a_stock_that_really_did_not_trade_is_still_settled(portal):
    stored = _saved()
    stored.loc[stored.Code == CODES[0], ["Volume", "Amount"]] = 0
    kr_db.local_path(YEAR).unlink()
    kr_db.save_year(stored, YEAR)
    _publish(portal, DAYS[:1], close=1012.0)
    portal.rows[f"{DAYS[0]:%Y%m%d}"][0].update(trqu="0", trPrc="0")
    kr_official.settle_year(YEAR, settle_from=DAYS[0])
    row = _saved().iloc[0]
    assert (row.Code, row.Close, row.Volume) == (CODES[0], 1012.0, 0)
