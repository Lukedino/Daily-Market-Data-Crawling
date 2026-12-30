"""
KR 잠정 일봉 → 공식 일봉 정정 (data/kr_official.py, 2026-10-10).

kr-daily 의 1순위 원천(FDR 캐시 최종본)은 공식 일봉과 다른 날이 많다. 당일은 그 원천으로 잠정
수집하고, 게시 직전마다 공식 원천(공공데이터포털 금융위원회_주식시세정보, 2026-12-30 에
FinanceData/marcap 에서 교체)이 제공한 날짜를 공식값으로 정정한다.

여기서 잠그는 것
  - 잠정 행을 공식 행 전체(OHLCV 포함 18열)로 교체하고, 빠진 종목·날짜를 복구한다
  - 같은 입력이면 두 번째 실행은 아무것도 쓰지 않는다(멱등, 파일 바이트 동일)
  - 같은 실행 안에서 잠정 수집이 공식 날짜를 덮어도 게시본엔 공식값이 남는다
  - 공식 원천 지연(제공 날짜까지만)·장애·빈 응답·형식 오류에 데이터가 손상되지 않는다
  - 하한 이전 날짜와 KR_OFFICIAL_MIN_YEAR 이전 연도는 건드리지 않는다
  - 공식 확정 경계·정정 이력은 parquet 메타데이터에 남고, 잠정 저장이 그것을 지우지 않는다
"""
import json
import logging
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
    monkeypatch.setattr(krx_calendar, "session_status", _weekdays_open)
    monkeypatch.setattr(kr_official, "_today", lambda: DAYS[-1].date())
    return kr_db


def _weekdays_open(day):
    """합성 날짜용 달력 — 실제 공휴일(3/2 대체공휴일 등)과 무관하게 평일이면 거래일."""
    return ("closed", "주말") if day.weekday() >= 5 else ("open", "")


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


# ── 공식 프레임 검증 (받기는 아래 '공공데이터포털 원천' 절) ───────────────────────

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
    monkeypatch.setattr(kr_db, "ensure_year_baselines", lambda years, **k: {y: "ok" for y in years})
    monkeypatch.setattr(kr_db, "upload_years", lambda years, **k: record.uploads.append(sorted(years)) or [])
    monkeypatch.setattr(kr_db, "save_status", lambda d, n: setattr(record, "status", d))
    monkeypatch.setattr(kr_collector, "collect_missing_today", lambda *a, **k: pd.DataFrame())
    monkeypatch.setattr(kr_collector, "validate_price_basis", lambda frame: None)
    _provisional(db)
    return record


def _run_daily(monkeypatch, today_rows, official):
    monkeypatch.setattr(kr_collector, "collect_daily", lambda: today_rows)
    monkeypatch.setattr(kr_official, "fetch_official_days", official)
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
    monkeypatch.setattr(kr_official, "fetch_official_days", lambda year, **k: _official(DAYS[:4]))
    kr_main.run_kr_backfill(SimpleNamespace(dry_run=False, upload_drive=True,
                                            start_date=DAYS[1].date().isoformat(),
                                            end_date=DAYS[2].date().isoformat()))
    saved = _saved()
    assert saved[saved.Date.isin(DAYS[1:3])].Close.eq(1010.0).all()


def test_manual_settle_lowers_the_floor_only_when_asked(daily, monkeypatch):
    monkeypatch.setattr(config, "KR_OFFICIAL_SETTLE_FROM", DAYS[3].date().isoformat())
    monkeypatch.setattr(kr_official, "fetch_official_days", lambda year, **k: _official(DAYS[:4]))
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
    monkeypatch.setattr(kr_official, "fetch_official_days",
                        lambda year, **k: _official(DAYS[:4]) if year == YEAR else pytest.fail("closed year fetched"))
    kr_main.run_kr_settle(SimpleNamespace(dry_run=False, upload_drive=True,
                                          start_date=f"{YEAR - 1}-01-02"))
    assert kr_db.local_path(YEAR - 1).read_bytes() == before


def test_settle_dry_run_touches_nothing(daily, monkeypatch):
    monkeypatch.setattr(kr_official, "fetch_official_days", lambda *a, **k: pytest.fail("fetched"))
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
    monkeypatch.setattr(kr_official, "fetch_official_days", lambda year, **k: _official(DAYS[:4]))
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
    monkeypatch.setattr(kr_official, "fetch_official_days", lambda year, **k: _official(DAYS[:4]))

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
    monkeypatch.setattr(kr_official, "fetch_official_days", lambda year, **k: official)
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
                        lambda day: ("closed", "휴장") if day == closed else _weekdays_open(day))
    official = pd.concat([_rows(d, close=1010.0) for d in (DAYS[0], DAYS[1], DAYS[3])], ignore_index=True)
    monkeypatch.setattr(kr_official, "fetch_official_days",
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
        monkeypatch.setattr(kr_official, "fetch_official_days",
                            lambda year, **k: kr_official.validate_official(official, YEAR))
    if case == "official_has_day":
        official = pd.concat([_rows(d, close=1010.0) for d in DAYS[:4]], ignore_index=True)
        monkeypatch.setattr(kr_official, "fetch_official_days",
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
    monkeypatch.setattr(kr_official, "fetch_official_days",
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
        monkeypatch.setattr(kr_official, "fetch_official_days",
                            lambda year, **k: kr_official.validate_official(official, YEAR))
    before = kr_db.local_path(YEAR).read_bytes()
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_main.run_kr_settle(_settle_args(drop_prelisting_keys=keys))
    assert caught.value.args[0] == "kr_prelisting_row_unverified"
    assert kr_db.local_path(YEAR).read_bytes() == before


# ── 공공데이터포털 원천 (2026-12-30) ─────────────────────────────────────────────
# 요청은 전부 가짜 포털이 받는다. 네트워크도 로컬 서버도 쓰지 않는다.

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


@pytest.fixture
def portal(db, monkeypatch):
    """실제 받기 함수에 가짜 포털을 붙인다(real_official_fetch 표시와 함께 쓴다)."""
    fake = _Portal()
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", KEY)
    monkeypatch.setattr(kr_official.requests, "get", fake)
    fake.slept = []
    monkeypatch.setattr(kr_official.time, "sleep", fake.slept.append)
    return fake


def _publish(portal, days, **values):
    portal.rows.update(_Portal(days, lambda d: _portal_rows(d, **values)).rows)


def _fetch(days, stored=None, **kwargs):
    stored = pd.concat([_rows(d) for d in DAYS[:3]]) if stored is None else stored
    return kr_official.fetch_official_days(YEAR, days=[d.date() for d in days], stored=stored, **kwargs)


def _refusal(days=DAYS[:1], **kwargs):
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        _fetch(days, **kwargs)
    return caught.value


real = pytest.mark.real_official_fetch


@real
def test_portal_rows_become_the_stored_schema(portal, monkeypatch):
    monkeypatch.setattr(kr_official, "PAGE_ROWS", 60)                       # 150종목 = 3쪽
    _publish(portal, DAYS[:1])
    portal.rows[f"{DAYS[0]:%Y%m%d}"][0]["srtnCd"] = "A" + CODES[0]
    frame = _fetch(DAYS[:1])
    assert portal.calls == [(f"{DAYS[0]:%Y%m%d}", page) for page in (1, 2, 3)]
    assert list(frame.columns) == kr_db.SCHEMA_COLS and set(frame.Code) == set(CODES)
    row = frame.iloc[0]
    assert (row.Open, row.High, row.Low, row.Close, row.Volume) == (1010, 1015, 1005, 1010, 120)
    assert (row.Amount, row.Changes, row.ChangesRatio, row.Marcap, row.Stocks) == (121200, -10, -0.98, 1.01e9, 10**6)
    assert (row.Market, row.MarketId, row.Date) == ("KOSPI", "STK", DAYS[0])
    assert frame[["Dept", "ChangeCode", "Rank"]].isna().all().all(), "원천이 주지 않는 열은 비운다"


@real
@pytest.mark.parametrize("given", [KEY, "SYNTHETIC%2BKEY%2Fwith%3Dsymbols%3D%3D", f"  {KEY}\n"])
def test_encoded_and_plain_keys_are_sent_the_same(portal, monkeypatch, given):
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", given)
    _publish(portal, DAYS[:1])
    _fetch(DAYS[:1])
    assert portal.key == KEY


def _change(field, value):
    return lambda rows: rows[3].update({field: value})


@real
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
    assert _refusal().args == ("kr_official_invalid",)


@real
@pytest.mark.parametrize("pages, total", [((1,), 151), ((2,), 149), ((3,), 151), ((1, 2, 3), 151), ((1, 2, 3), 149)])
def test_row_count_must_match_and_stay_the_same_across_pages(portal, monkeypatch, pages, total):
    monkeypatch.setattr(kr_official, "PAGE_ROWS", 60)
    _publish(portal, DAYS[:1])
    for page in pages:
        portal.totals[(f"{DAYS[0]:%Y%m%d}", page)] = total
    assert _refusal().args == ("kr_official_invalid",)


@real
def test_a_day_without_any_neighbour_to_compare_is_refused(portal):
    _publish(portal, DAYS[:1])
    assert _refusal(stored=_rows(DAYS[0]).iloc[0:0]).args == ("kr_official_invalid",)


@real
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
    assert _refusal().args == (code,) and len(portal.calls) == calls


@real
def test_rate_limit_waits_and_then_succeeds(portal):
    _publish(portal, DAYS[:1])
    replies = [_Reply(200, _ERROR_XML.format(23).encode())]
    portal.script = lambda day, page: replies.pop() if replies else None
    assert len(_fetch(DAYS[:1])) == len(CODES)
    assert kr_official.RETRY_WAITS[0] in portal.slept


@real
def test_calls_and_time_are_bounded(portal, monkeypatch):
    _publish(portal, DAYS[:5])
    frame = _fetch(DAYS[:5], limits=(2, 300))
    assert len(portal.calls) == 2 and frame.Date.nunique() == 2
    assert frame.attrs["stopped"] == "kr_official_unavailable"
    clock = iter(range(0, 10_000, 40))
    monkeypatch.setattr(kr_official.time, "monotonic", lambda: next(clock))
    assert _fetch(DAYS[:5], limits=(200, 100)).attrs["stopped"] == "kr_official_unavailable"


@real
@pytest.mark.parametrize("failure", [
    ConnectionError(f"https://apis.data.go.kr/x?serviceKey={KEY}"),
    _Reply(200, f"<html>{KEY} SECRET-BODY</html>".encode()), _Reply(500, KEY.encode()),
    _Reply(200, json.dumps({"response": {"header": {"resultCode": "00"}, "body": {
        "totalCount": 1, "items": {"item": [{"basDt": KEY}]}}}}).encode()),
])
def test_key_address_and_body_never_reach_logs_or_the_exception_chain(portal, caplog, failure):
    caplog.set_level(logging.DEBUG)
    portal.script = lambda day, page: failure
    error = _refusal()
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


# 0건: 휴장·미게시를 응답으로 가를 수 없다 ─────────────────────────────────────────

@real
def test_trailing_empty_sessions_are_unpublished_not_closed(portal, db):
    _provisional(db)
    _publish(portal, DAYS[:3])
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0], full=False)
    assert report["stopped"] is None and kr_official.official_through(YEAR) == DAYS[2]
    assert _saved()[lambda f: f.Date > DAYS[2]].Close.eq(1000.0).all()


@real
def test_all_empty_is_absent_and_writes_nothing(portal, db):
    _provisional(db)
    before = kr_db.local_path(YEAR).read_bytes()
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0], full=False)
    assert report["absent"] is True and report["key_absent"] is False
    assert kr_db.local_path(YEAR).read_bytes() == before


@real
def test_a_hole_with_later_days_stops_the_boundary_and_fails_after_publishing(portal, daily, monkeypatch):
    _publish(portal, [DAYS[0], DAYS[1], DAYS[3]])
    monkeypatch.setattr(kr_collector, "collect_daily", lambda: _rows(DAYS[5]))
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_main.run_kr_daily(SimpleNamespace(dry_run=False, upload_drive=True), today=DAYS[5].date())
    assert caught.value.args == ("kr_official_gap",)
    assert daily.uploads == [[YEAR]] and daily.status is not None
    assert kr_official.official_through(YEAR) == DAYS[1]
    saved = _saved()
    assert saved[saved.Date <= DAYS[1]].Close.eq(1010.0).all()
    assert saved[saved.Date > DAYS[1]].Close.eq(1000.0).all(), "빈 날 뒤는 받았어도 쓰지 않는다"


@real
def test_a_confirmed_day_that_turns_empty_is_a_gap_even_without_later_days(portal, db):
    _provisional(db)
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:3]))
    before = kr_db.local_path(YEAR).read_bytes()
    with pytest.raises(kr_collector.KrCollectionError) as caught:           # 포털이 전부 0건
        kr_official.settle_year(YEAR, settle_from=DAYS[0], full=False)
    assert caught.value.args == ("kr_official_gap",)
    assert kr_db.local_path(YEAR).read_bytes() == before


@real
def test_a_refused_day_keeps_the_days_before_it_and_the_boundary_never_goes_back(portal, db):
    _provisional(db)
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:4]))
    _publish(portal, DAYS[:5], close=1012.0)
    portal.script = lambda day, page: _Reply(200, b"broken") if day == f"{DAYS[2]:%Y%m%d}" else None
    report = kr_official.settle_year(YEAR, settle_from=DAYS[0], full=False)
    assert report["stopped"] == "kr_official_invalid"
    assert kr_official.official_through(YEAR) == DAYS[3]
    saved = _saved()
    assert saved[saved.Date.isin(DAYS[:2])].Close.eq(1012.0).all()


def test_settling_past_the_boundary_does_not_jump_it_over_unchecked_days(db):
    _provisional(db)
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:1]))
    kr_official.settle_year(YEAR, settle_from=DAYS[3], official=_official(DAYS[3:5]))
    assert kr_official.official_through(YEAR) == DAYS[0]
    assert _saved()[lambda f: f.Date == DAYS[4]].Close.eq(1010.0).all(), "정정은 하되 경계만 그대로"


# 키 없음 ───────────────────────────────────────────────────────────────────────

@real
def test_daily_without_a_key_publishes_provisional_and_does_not_fail(portal, daily, monkeypatch):
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", "")
    monkeypatch.setattr(kr_collector, "collect_daily", lambda: _rows(DAYS[5]))
    kr_main.run_kr_daily(SimpleNamespace(dry_run=False, upload_drive=True), today=DAYS[5].date())
    assert portal.calls == [] and daily.uploads == [[YEAR]]


@real
@pytest.mark.parametrize("plan", [True, False])
def test_manual_settle_without_a_key_fails(portal, daily, monkeypatch, plan):
    monkeypatch.setattr(config, "DATA_GO_KR_SERVICE_KEY", " ")
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_main.run_kr_settle(_settle_args(plan=plan))
    assert caught.value.args == ("kr_official_key_absent",) and portal.calls == []


# 매 실행 조회 범위 ───────────────────────────────────────────────────────────────

def test_automatic_window_is_recent_and_manual_window_is_everything(monkeypatch):
    monkeypatch.setattr(kr_official, "_today", lambda: date(2026, 12, 30))
    ask = lambda through, **k: kr_official._days_to_ask(
        2026, "2026-01-01", through and pd.Timestamp(through), **k)
    first = ask("2026-12-10", full=False)
    assert first[0] == date(2026, 12, 4) and first[-1] == date(2026, 12, 30)
    assert {date(2026, 12, d) for d in (16, 17, 18, 24)} <= set(first) and len(first) == 18
    assert date(2026, 12, 25) not in first, "휴장일은 묻지 않는다"
    assert ask("2026-12-29", full=False) == [date(2026, 12, d) for d in (22, 23, 24, 28, 29, 30)]
    late = ask("2026-06-01", full=False)
    assert len(late) == 35 and late[5] == date(2026, 6, 2), "밀렸으면 오래된 날부터 나눠 받는다"
    assert len(ask(None, full=False)) == 30
    assert len(ask("2026-12-10", full=True)) > 230


@real
def test_closed_day_is_asked_directly_before_its_copy_is_dropped(portal, daily, db, monkeypatch):
    fetch = kr_official.fetch_official_days
    day = _with_closed_copy(db, monkeypatch)
    monkeypatch.setattr(kr_official, "fetch_official_days", fetch)
    _publish(portal, [DAYS[0], DAYS[1], DAYS[3]])
    kr_main.run_kr_settle(_settle_args(drop_closed_dates=day))
    assert f"{DAYS[2]:%Y%m%d}" in portal.asked() and DAYS[2] not in set(_saved().Date)


@real
@pytest.mark.parametrize("published", [[0, 1], [0, 1, 2, 3]])
def test_closed_copy_is_kept_when_the_source_cannot_prove_it(portal, daily, db, monkeypatch, published):
    fetch = kr_official.fetch_official_days
    day = _with_closed_copy(db, monkeypatch)
    monkeypatch.setattr(kr_official, "fetch_official_days", fetch)
    _publish(portal, [DAYS[i] for i in published])                          # 뒤 날짜 미게시 / 그날이 있음
    before = kr_db.local_path(YEAR).read_bytes()
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        kr_main.run_kr_settle(_settle_args(drop_closed_dates=day))
    assert caught.value.args == ("kr_closed_session_unverified",)
    assert kr_db.local_path(YEAR).read_bytes() == before


def test_prelisting_proof_asks_from_the_start_of_the_year(monkeypatch):
    monkeypatch.setattr(kr_official, "_today", lambda: date(2026, 12, 30))
    days = kr_official._days_to_ask(2026, "2026-12-01", None, full=True, keys=[("0132G0", DAYS[0])])
    assert days[0] == date(2026, 1, 2), "하한부터만 보면 그 전에 상장된 종목을 상장 전으로 오인한다"


# 확정분 보호 ────────────────────────────────────────────────────────────────────

def test_backfill_does_not_overwrite_confirmed_days_even_when_the_source_is_down(daily, monkeypatch):
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:3]))
    yahoo = pd.concat([_rows(d, close=990.0) for d in DAYS[1:5]], ignore_index=True)
    monkeypatch.setattr(kr_collector, "collect_backfill", lambda *a, **k: yahoo)

    def outage(year, **k):
        raise kr_collector.KrCollectionError("kr_official_unavailable")
    monkeypatch.setattr(kr_official, "fetch_official_days", outage)
    with pytest.raises(kr_collector.KrCollectionError):
        kr_main.run_kr_backfill(SimpleNamespace(dry_run=False, upload_drive=True,
                                                start_date=DAYS[1].date().isoformat(),
                                                end_date=DAYS[4].date().isoformat()))
    saved = _saved()
    assert saved[saved.Date.isin(DAYS[1:3])].Close.eq(1010.0).all()
    assert saved[saved.Date.isin(DAYS[3:5])].Close.eq(990.0).all() and daily.uploads == [[YEAR]]


# 2026-12 실제 상황: 경계 12-10, 12-16·17·18·24 만 틀림 ───────────────────────────────

@real
def test_first_daily_run_repairs_the_december_2026_days(portal, daily, monkeypatch):
    from datetime import datetime, timezone
    calendar = {d.date() for d in pd.bdate_range("2026-12-01", "2026-12-30")} - {date(2026, 12, 25)}
    monkeypatch.setattr(krx_calendar, "session_status",
                        lambda d: ("open", "") if d in calendar else ("closed", ""))
    monkeypatch.setattr(config, "KR_OFFICIAL_SETTLE_FROM", "2026-12-01")
    monkeypatch.setattr(config, "KR_OFFICIAL_MIN_YEAR", 2026)
    monkeypatch.setattr(kr_official, "_today", lambda: date(2026, 12, 30))
    monkeypatch.setattr(kr_official, "datetime", SimpleNamespace(
        now=lambda tz=None: datetime(2026, 12, 30, 14, tzinfo=timezone.utc)))
    kr_db.local_path(YEAR).unlink()
    days = [pd.Timestamp(d) for d in sorted(calendar)]
    wrong = [pd.Timestamp(2026, 12, d) for d in (16, 17, 18, 24)]
    kept = dict(Dept="벤처기업부", ChangeCode="2", Changes=-10.0, ChangesRatio=-0.98,
                Rank=pd.array([1] * len(CODES), dtype="Int64"))         # 시총이 모두 같다
    stored = [_rows(d, close=1004.0 if d in wrong else 1010.0, volume=80 if d in wrong else 120).assign(**kept)
              for d in days[:-1]]
    kr_db.save_year(pd.concat(stored), 2026, file_metadata={kr_official.META_THROUGH: b"2026-12-10",
                                                            kr_official.META_SOURCE: b"FinanceData/marcap"})
    _publish(portal, days[:-1])                                              # 오늘은 아직 0건
    settle, reports = kr_official.settle_year, []
    monkeypatch.setattr(kr_official, "settle_year", lambda *a, **k: reports.append(settle(*a, **k)) or reports[-1])
    today = _rows(days[-1], close=1004.0).assign(**kept)
    monkeypatch.setattr(kr_collector, "collect_daily", lambda: today)
    kr_main.run_kr_daily(SimpleNamespace(dry_run=False, upload_drive=True), today=date(2026, 12, 30))
    assert reports[0]["changed_dates"] == [d.date().isoformat() for d in wrong]
    assert reports[0]["rows_replaced"] == 4 * len(CODES) and reports[0]["rows_added"] == 0
    saved = kr_db.load_year(2026, strict=True)
    assert saved[saved.Date < days[-1]].Close.eq(1010.0).all() and saved.Dept.eq("벤처기업부").all()
    assert saved[saved.Date < days[-1]].ChangeCode.eq("2").all()
    assert kr_official.official_through(2026) == pd.Timestamp("2026-12-29")
    assert len(portal.asked()) == 18 and daily.uploads == [[2026]]


def test_only_the_steps_that_settle_receive_the_key():
    holders = []
    for path in sorted((Path(config.__file__).parent / ".github" / "workflows").glob("*.yml")):
        head, *steps = path.read_text(encoding="utf-8").split("\n      - ")
        assert "DATA_GO_KR" not in head, "워크플로·잡 전체 env 로 넘기지 않는다"
        holders += [(path.name, step.splitlines()[0]) for step in steps if "secrets.DATA_GO_KR_SERVICE_KEY" in step]
    assert holders == [("kr-backfill.yml", "name: KR Backfill"), ("kr-daily.yml", "name: KR Daily Snapshot")]


# ── 검토 후속 (2026-12-30) ───────────────────────────────────────────────────────

@pytest.mark.parametrize("kind", ["keys", "dates"])
def test_days_fetched_only_as_drop_evidence_do_not_move_the_boundary(daily, db, monkeypatch, kind):
    """하한 앞의 날은 삭제 근거로 받았을 뿐 정정하지 않았다 — 확정으로 세면 틀린 값이 영영 남는다."""
    if kind == "keys":
        drops = dict(drop_prelisting_keys=_with_prelisting_rows(db, monkeypatch))
    else:
        drops = dict(drop_closed_dates=_with_closed_copy(db, monkeypatch))
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:1]))
    kr_main.run_kr_settle(_settle_args(start_date=DAYS[3].date().isoformat(), **drops))
    assert kr_official.official_through(YEAR) == DAYS[0]
    assert _saved()[lambda f: f.Date == DAYS[1]].Close.ne(1010.0).all(), "하한 앞은 정정하지 않았다"


def test_boundary_stays_when_nothing_on_or_after_the_floor_was_received(db):
    _provisional(db)
    kr_official.settle_year(YEAR, settle_from=DAYS[0], official=_official(DAYS[:1]))
    kr_official.settle_year(YEAR, settle_from=DAYS[4], official=_official(DAYS[:3]))
    assert kr_official.official_through(YEAR) == DAYS[0]


@real
def test_a_slowly_shrinking_source_is_refused_against_the_stored_neighbours(portal):
    for i, day in enumerate(DAYS[1:5], start=1):                            # 날마다 약 4%씩 준다
        _publish(portal, [day], codes=CODES[:150 - 6 * i])
    frame = _fetch(DAYS[1:5], stored=_rows(DAYS[0]))
    assert frame.attrs["stopped"] == "kr_official_invalid" and set(frame.Date) == {DAYS[1]}


@real
@pytest.mark.parametrize("missing, volume, accepted", [(2, 100, False), (1, 100, True), (2, 0, True)])
def test_a_day_missing_stocks_that_traded_is_refused(portal, missing, volume, accepted):
    stored = pd.concat([_rows(d) for d in DAYS[:2]], ignore_index=True)
    stored.loc[stored.Code.isin(CODES[:missing]), "Volume"] = volume
    _publish(portal, DAYS[:1], codes=CODES[missing:])                       # 150종목의 1% = 1.5
    if accepted:
        assert len(_fetch(DAYS[:1], stored=stored)) == 150 - missing
    else:
        assert _refusal(stored=stored).args == ("kr_official_invalid",)


def _nodata(body):
    return _Reply(200, json.dumps({"response": {"header": {"resultCode": "03"}, **body}}).encode())


@real
@pytest.mark.parametrize("body, empty", [
    ({}, True), ({"body": {"totalCount": 0, "items": ""}}, True),
    ({"body": {"totalCount": 5, "items": ""}}, False),
    ({"body": {"totalCount": 0, "items": {"item": [{"basDt": "x"}]}}}, False),
    ({"body": {"items": {"item": [{"basDt": "x"}]}}}, False),
])
def test_nodata_is_empty_only_when_nothing_came_with_it(portal, body, empty):
    portal.script = lambda day, page: _nodata(body)
    if empty:
        with pytest.raises(kr_official.OfficialAbsent):
            _fetch(DAYS[:1])
    else:
        assert _refusal().args == ("kr_official_invalid",)


@pytest.fixture
def january(daily, monkeypatch):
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
        monkeypatch.setattr(kr_official, "fetch_official_days", official)
        kr_main.run_kr_daily(SimpleNamespace(dry_run=False, upload_drive=True), today=today.date())
    return SimpleNamespace(run=run, december=december, same=same)


def _absent(year, **k):
    raise kr_official.OfficialAbsent()


def test_january_reports_last_years_unsettled_days(january, daily):
    with pytest.raises(kr_collector.KrCollectionError) as caught:
        january.run(_absent)
    assert caught.value.args == ("kr_official_stale",)
    assert daily.uploads == [[YEAR + 1]] and daily.status is not None


def test_january_does_not_alarm_when_last_year_was_verified_equal(january, daily):
    """마감 연도는 값이 같으면 파일을 안 쓰므로 메타데이터 경계는 옛날 그대로다 — 그래도 확인은 끝났다."""
    before = kr_db.local_path(YEAR).read_bytes()
    official = pd.concat([_rows(d).assign(**january.same) for d in january.december], ignore_index=True)
    january.run(lambda year, **k: official if year == YEAR else _absent(year))
    assert kr_db.local_path(YEAR).read_bytes() == before and daily.uploads == [[YEAR + 1]]
    assert kr_official.official_through(YEAR) == january.december[0]


def test_two_years_share_one_time_limit(january, monkeypatch):
    clock, seconds = [0.0], []
    monkeypatch.setattr(kr_official.time, "monotonic", lambda: clock[0])

    def slow(year, *, limits, **k):
        seconds.append(limits[1])
        clock[0] += 400
        raise kr_collector.KrCollectionError("kr_official_unavailable")
    with pytest.raises(kr_collector.KrCollectionError):
        january.run(slow)
    assert seconds == [480, 80]
