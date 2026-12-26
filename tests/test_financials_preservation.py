"""실제 임시 Parquet와 가짜 Drive로 재무 손실·거짓 성공 경계를 고정한다."""
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from data import financials_db as db
from data import financials_collector as fc
from data import kr_financials_collector as kr

KST = ZoneInfo("Asia/Seoul")


def financial(ticker="AAPL", year=2026, value=10):
    return pd.DataFrame([{"Ticker": ticker, "PeriodDate": date(year, 6, 30),
                         "Year": year, "Quarter": 2, "SnapDate": date(2026, 9, 22),
                         "Revenue": value, "NetIncome": value}])


def ratio(ticker="AAPL", year=2026, value=10):
    return pd.DataFrame([{"Ticker": ticker, "SnapDate": date(year, 9, 22), "PE": value}])


def write_frame(path, frame):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), path)


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_LOCAL_ROOT", tmp_path / "db")
    monkeypatch.setattr(db.config, "DRIVE_PATHS", {
        "us_financials": "us/financials", "us_ratios": "us/ratios",
        "kr_financials": "kr/financials", "crypto_ratios": "crypto/ratios"})
    monkeypatch.setattr(fc.time, "sleep", lambda n: None)


class Drive:
    def __init__(self, files=None, states=None, upload_result="synthetic_file_id"):
        self.files = files or {}
        self.states = states or {}
        self.upload_result = upload_result
        self.downloads, self.uploads = [], []

    def download_all_state(self, remote, local, extensions=(".parquet",)):
        self.downloads.append((remote, local))
        for name, value in self.files.get(remote, {}).items():
            destination = Path(local) / name
            if isinstance(value, bytes):
                destination.write_bytes(value)
            else:
                write_frame(destination, value)
        return self.states.get(remote, "ok" if self.files.get(remote) else "absent")

    def upload(self, local, remote):
        self.uploads.append((Path(local).name, remote))
        if isinstance(self.upload_result, Exception):
            raise self.upload_result
        return self.upload_result


@pytest.mark.parametrize("kind", ["financials", "ratios"])
@pytest.mark.parametrize("bad", [b"", b"not parquet"])
def test_existing_corrupt_is_not_empty(kind, bad):
    path = db._LOCAL_ROOT / "us" / kind / f"us_{kind}_2026.parquet"
    path.parent.mkdir(parents=True)
    path.write_bytes(bad)
    with pytest.raises(db.FinancialsStateError):
        db._load("us", kind, 2026)
    with pytest.raises(db.FinancialsStateError):
        db._save(financial() if kind == "financials" else ratio(), "us", kind)
    assert path.read_bytes() == bad


@pytest.mark.parametrize("mutation", ["year", "duplicate", "date", "key", "type", "period", "infinity"])
def test_existing_invalid_parquet_is_rejected(mutation):
    frame = financial()
    if mutation == "year": frame["PeriodDate"] = date(2025, 6, 30)
    if mutation == "duplicate": frame = pd.concat([frame, frame])
    if mutation == "date": frame["PeriodDate"] = "not-a-date"
    if mutation == "key": frame = frame.drop(columns="Ticker")
    if mutation == "type": frame["Revenue"] = "SYNTHETIC_SECRET"
    if mutation == "period": frame["Quarter"] = 3
    if mutation == "infinity": frame["Revenue"] = float("inf")
    path = db.local_financials_path("us", 2026)
    write_frame(path, frame)
    before = path.read_bytes()
    with pytest.raises(db.FinancialsStateError) as error:
        db.save_financials(financial("MSFT"), "us")
    assert "SYNTHETIC_SECRET" not in str(error.value)
    assert path.read_bytes() == before


def test_absent_and_valid_empty_placeholder():
    assert db.load_financials_year("kr", 2026).empty
    path = db.local_financials_path("kr", 2026)
    write_frame(path, financial().iloc[:0])
    assert db.load_financials_year("kr", 2026).empty
    db.save_financials(financial("005930"), "kr")
    assert len(db.load_financials_year("kr", 2026)) == 1


def test_all_year_baselines_before_any_staging(monkeypatch):
    db.save_financials(financial(year=2025), "us")
    first = db.local_financials_path("us", 2025)
    second = db.local_financials_path("us", 2026)
    second.write_bytes(b"broken")
    before = first.read_bytes()
    writes = []
    monkeypatch.setattr(db, "_stage_frame", lambda *a: writes.append(a))
    with pytest.raises(db.FinancialsStateError):
        db.save_financials(pd.concat([financial("MSFT", 2025), financial("MSFT", 2026)]), "us")
    assert writes == [] and first.read_bytes() == before and second.read_bytes() == b"broken"


@pytest.mark.parametrize("fault", ["write", "reread", "fsync", "replace"])
def test_atomic_save_preserves_original_on_fault(monkeypatch, fault):
    db.save_financials(financial(), "us")
    path = db.local_financials_path("us", 2026)
    before = path.read_bytes()
    if fault == "write":
        def partial(table, destination, **kw):
            Path(destination).write_bytes(b"partial")
            raise OSError("SYNTHETIC_SECRET")
        monkeypatch.setattr(db.pq, "write_table", partial)
    elif fault == "reread":
        write = db.pq.write_table
        monkeypatch.setattr(db.pq, "write_table", lambda table, target, **kw: write(table.slice(0, 1), target, **kw))
    else:
        def fail(*a): raise OSError("SYNTHETIC_SECRET")
        monkeypatch.setattr(db.os, fault, fail)
    with pytest.raises(db.FinancialsStateError) as error:
        db.save_financials(financial("MSFT"), "us")
    assert str(error.value).startswith("financials_")
    assert path.read_bytes() == before
    assert not list(path.parent.glob(".financials-*"))


def test_same_directory_temp_and_all_candidate_verification_before_replace(monkeypatch):
    replace = db.os.replace
    seen = []
    def record(source, target):
        assert Path(source).parent == Path(target).parent
        assert len(list(Path(source).parent.glob(".financials-*"))) == 2 - len(seen)
        seen.append(Path(target).name)
        replace(source, target)
    monkeypatch.setattr(db.os, "replace", record)
    db.save_financials(pd.concat([financial(year=2025), financial(year=2026)]), "us")
    assert seen == ["us_financials_2025.parquet", "us_financials_2026.parquet"]


def test_baseline_is_staged_and_keeps_local_only_history_and_nonmissing_values():
    db.save_financials(pd.concat([financial("AAPL"), financial("LOCAL")]), "us")
    incoming = financial("AAPL", value=None)
    incoming["NetIncome"] = 20
    u = Drive({"us/financials": {"us_financials_2026.parquet": incoming}})
    assert db.ensure_drive_baseline("us", uploader=u) is u
    result = db.load_financials_year("us", 2026).set_index("Ticker")
    assert set(result.index) == {"AAPL", "LOCAL"}
    assert result.loc["AAPL", "Revenue"] == 10 and result.loc["AAPL", "NetIncome"] == 20
    assert all(not str(path).startswith(str(db._LOCAL_ROOT)) for _, path in u.downloads)


@pytest.mark.parametrize("fault", ["failed", "corrupt", "duplicate", "missing_ok", "unknown"])
def test_second_kind_baseline_failure_does_not_replace_first(fault):
    db.save_financials(financial(), "us")
    path = db.local_financials_path("us", 2026)
    before = path.read_bytes()
    files = {"us/financials": {"us_financials_2026.parquet": financial(value=20)}}
    states = {}
    if fault == "corrupt": files["us/ratios"] = {"us_ratios_2026.parquet": b"bad"}
    elif fault == "duplicate": files["us/ratios"] = {"us_ratios_2026.parquet": pd.concat([ratio(), ratio()])}
    else: states["us/ratios"] = {"failed": "failed", "missing_ok": "ok", "unknown": "surprise"}[fault]
    with pytest.raises(db.FinancialsStateError):
        db.ensure_drive_baseline("us", uploader=Drive(files, states))
    assert path.read_bytes() == before


@pytest.mark.parametrize("result", [False, None, "", {}, 1, "invalid id", OSError("SYNTHETIC_SECRET")])
def test_upload_failure_is_explicit_and_preserves_local(result):
    db.save_financials(financial(), "us")
    path = db.local_financials_path("us", 2026)
    before = path.read_bytes()
    with pytest.raises(db.FinancialsPublishError) as error:
        db.upload_financials("us", [2026], uploader=Drive(upload_result=result))
    assert error.value.failed == ("us_financials_2026.parquet",)
    assert "SYNTHETIC_SECRET" not in str(error.value)
    assert path.read_bytes() == before


@pytest.mark.parametrize("operation", ["baseline", "upload"])
def test_missing_uploader_is_failure(monkeypatch, operation):
    monkeypatch.setattr(db, "_get_uploader", lambda *a: None)
    with pytest.raises(db.FinancialsStateError, match="uploader_unavailable"):
        db.ensure_drive_baseline("us") if operation == "baseline" else db.upload_ratios("us", [2026])


def test_missing_upload_file_fails_before_other_uploads():
    db.save_ratios(ratio(year=2025), "us")
    u = Drive()
    with pytest.raises(db.FinancialsStateError, match="file_missing"):
        db.upload_ratios("us", [2025, 2026], u)
    assert u.uploads == []


def test_missing_drive_path_is_failure(monkeypatch):
    monkeypatch.setattr(db.config, "DRIVE_PATHS", {})
    with pytest.raises(db.FinancialsStateError, match="path_missing"):
        db.ensure_drive_baseline("us", uploader=Drive())


@pytest.mark.parametrize("upload", [True, False])
def test_collector_checks_all_baselines_before_fetch(monkeypatch, upload):
    bad = db.local_ratios_path("us", 2025)
    bad.parent.mkdir(parents=True)
    bad.write_bytes(b"corrupt")
    monkeypatch.setattr(db, "_get_uploader", lambda *a: Drive())
    calls = []
    monkeypatch.setattr(fc, "_fetch_quarterly_financials", lambda *a: calls.append(a))
    with pytest.raises(db.FinancialsStateError):
        fc.collect_us_financials(["AAPL"], upload=upload)
    assert calls == []


def test_us_reuses_baseline_client_and_stops_after_failed_first_batch(monkeypatch):
    u = Drive(upload_result=False)
    created = []
    def get_uploader(supplied=None):
        if supplied is not None: return supplied
        created.append(1)
        return u
    monkeypatch.setattr(db, "_get_uploader", get_uploader)
    calls = []
    monkeypatch.setattr(fc, "_fetch_quarterly_financials", lambda ticker: calls.append(ticker) or financial(ticker))
    monkeypatch.setattr(fc, "_fetch_ratios_snapshot", lambda ticker, snap: ratio(ticker).iloc[0].to_dict())
    with pytest.raises(db.FinancialsPublishError):
        fc.collect_us_financials([f"T{i}" for i in range(20)], upload=True)
    assert created == [1] and len(calls) == 10 and len(u.uploads) == 1
    assert len(db.load_financials_year("us", 2026)) == 10
    assert len(db.load_ratios_year("us", 2026)) == 10


def marcap(day=date(2026, 9, 22), stocks=100, cap=500):
    return pd.DataFrame([{"Code": "005930", "Stocks": stocks, "Marcap": cap, "Date": day}])


def setup_kr(monkeypatch, frame=None, states=None, observed=date(2026, 9, 22)):
    from data import kr_db, kr_collector
    frame = marcap() if frame is None else frame
    monkeypatch.setattr(kr_db, "ensure_year_baselines", lambda years, **kw: states or {y: "ok" for y in years})
    monkeypatch.setattr(kr_db, "load_year", lambda y, strict=False: frame if y == 2026 else frame.iloc[:0])
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: marcap(), raising=False)
    monkeypatch.setattr(kr_collector, "snapshot_source_date", lambda f: observed, raising=False)
    # 정규 월간 실행 시각(관측일 10:34 KST) — 장 전 판정에 쓰인다.
    monkeypatch.setattr(kr, "_kst_now", lambda: datetime.combine(observed, time(10, 34), KST))


def test_ohlc_only_latest_day_does_not_hide_valid_snapshot():
    frame = pd.concat([marcap(date(2026, 9, 21)), marcap(cap=0, stocks=0)])
    result = kr.build_universe(frame)
    assert list(result["Code"]) == ["005930"]
    assert result.attrs["source_date"] == date(2026, 9, 21)
    assert result.attrs["latest_known_date"] == date(2026, 9, 22)


@pytest.mark.parametrize("stocks", [0, None, float("nan"), float("inf"), -1, True])
def test_missing_stocks_is_not_silently_removed_from_top_n(stocks):
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr.build_universe(marcap(stocks=stocks))


@pytest.mark.parametrize("fault", ["download", "empty", "stale", "ohlc", "previous", "future"])
def test_unverified_universe_blocks_dart_and_publish(monkeypatch, fault):
    frame, states, observed = marcap(), None, date(2026, 9, 22)
    if fault == "download": states = {2025: "ok", 2026: "failed"}
    if fault == "empty": frame = marcap().iloc[:0]
    if fault == "stale": observed = date(2026, 9, 23)
    # OHLC 전용 최신일 + 그보다 오래된 스냅숏 — 그날 세션을 증명할 원천이 없다(DM-11 이후에도 차단).
    if fault == "ohlc":
        frame, observed = pd.concat([marcap(date(2026, 9, 21)), marcap(cap=0, stocks=0)]), date(2026, 9, 21)
    if fault == "previous": frame = marcap(date(2025, 12, 31))
    if fault == "future": frame = marcap(date(2026, 9, 23))
    setup_kr(monkeypatch, frame, states, observed)
    u = Drive()
    monkeypatch.setattr(db, "_get_uploader", lambda *a: u)
    class NoDart:
        def finstate(self, *a, **kw): pytest.fail("DART must not run")
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr.collect_kr_financials(upload=True, dart=NoDart(), years=[2026], today=date(2026, 9, 22))
    assert u.uploads == []


def test_newer_live_snapshot_is_used_as_universe(monkeypatch):
    # 원천 캐시는 05시 KST 에 그날 파일을 만들고 기준본은 23시 KST kr-daily 에서야 따라잡는다
    # — 평일 낮 실행은 항상 하루 앞선 스냅숏을 본다(2026-10-01 universe_unverified).
    from data import kr_collector
    setup_kr(monkeypatch, marcap(date(2026, 9, 30)), observed=date(2026, 10, 1))
    live = pd.DataFrame([{"Code": "000660", "Stocks": 7, "Marcap": 900, "Date": date(2026, 10, 1)}])
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: live)
    universe = kr._load_verified_universe(1000, date(2026, 10, 1), upload=False)
    assert list(universe["Code"]) == ["000660"]
    assert universe.attrs["source_date"] == date(2026, 10, 1)


def closed_day_snapshot(day):
    return pd.DataFrame([{"Code": "000660", "Stocks": 7, "Marcap": float("nan"), "Date": day}])


def test_closed_day_snapshot_keeps_baseline_of_latest_session(monkeypatch):
    # 일요일 스냅숏은 시총이 비어 있고 기준본의 금요일이 최신 세션이다(2026-11-01 universe_unverified).
    from data import kr_collector
    setup_kr(monkeypatch, marcap(date(2026, 10, 30)), observed=date(2026, 11, 1))
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: closed_day_snapshot(date(2026, 11, 1)))
    universe = kr._load_verified_universe(1000, date(2026, 11, 1), upload=False)
    assert universe.attrs["source_date"] == date(2026, 10, 30)


def new_year_kr(monkeypatch, last, observed, snapshot):
    from data import kr_collector, kr_db
    setup_kr(monkeypatch, marcap(last), states={2026: "ok", 2027: "absent"}, observed=observed)
    monkeypatch.setattr(kr_db, "load_year", lambda y, strict=False: marcap(last) if y == 2026 else marcap().iloc[:0])
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: snapshot)


@pytest.mark.parametrize("observed", [date(2027, 1, 1), date(2026, 12, 30)])
def test_new_year_day_uses_last_session_of_previous_year(monkeypatch, observed):
    # 1월 1일 정기 실행 — 새해 거래일이 아직 없어 12-30 이 최신 세션이다(12-31 연말 휴장).
    live = closed_day_snapshot(observed) if observed.year == 2027 else marcap(observed)
    new_year_kr(monkeypatch, date(2026, 12, 30), observed, live)
    universe = kr._load_verified_universe(1000, date(2027, 1, 1), upload=False)
    assert universe.attrs["source_date"] == date(2026, 12, 30)


@pytest.mark.parametrize("last,snap", [
    (date(2026, 12, 29), date(2027, 1, 1)),   # 12-30 세션을 놓친 기준본
    (date(2026, 12, 30), date(2027, 1, 4)),   # 새해 첫 거래일이 이미 있다
])
def test_previous_year_baseline_is_rejected_when_a_session_is_missing(monkeypatch, last, snap):
    new_year_kr(monkeypatch, last, snap, closed_day_snapshot(snap))
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr._load_verified_universe(1000, snap, upload=False)


def test_closed_day_snapshot_does_not_excuse_missed_session(monkeypatch):
    # 기준본이 수요일에 멈춰 있으면 목·금 세션을 놓친 것이다 — 낡은 기준본으로 고르지 않는다.
    from data import kr_collector
    setup_kr(monkeypatch, marcap(date(2026, 10, 28)), observed=date(2026, 11, 1))
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: closed_day_snapshot(date(2026, 11, 1)))
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr._load_verified_universe(1000, date(2026, 11, 1), upload=False)


def test_pre_open_snapshot_keeps_baseline_of_previous_session(monkeypatch):
    # 평일 아침 실행은 장 전 스냅숏(시총 전부 빈 값)을 본다 — 월요일 기준본이 최신 마감 세션이다
    # (2026-12-01 화요일 10:34 KST universe_unverified).
    from data import kr_collector
    setup_kr(monkeypatch, marcap(date(2026, 11, 30)), observed=date(2026, 12, 1))
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: closed_day_snapshot(date(2026, 12, 1)))
    universe = kr._load_verified_universe(1000, date(2026, 12, 1), upload=False)
    assert universe.attrs["source_date"] == date(2026, 11, 30)


def test_pre_open_snapshot_after_weekend_keeps_friday_baseline(monkeypatch):
    from data import kr_collector
    setup_kr(monkeypatch, marcap(date(2026, 11, 27)), observed=date(2026, 11, 30))
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: closed_day_snapshot(date(2026, 11, 30)))
    universe = kr._load_verified_universe(1000, date(2026, 11, 30), upload=False)
    assert universe.attrs["source_date"] == date(2026, 11, 27)


def test_pre_open_snapshot_does_not_excuse_missed_session(monkeypatch):
    # 기준본이 금요일에 멈춰 있는데 화요일 장 전이면 월요일 세션을 놓친 것이다.
    from data import kr_collector
    setup_kr(monkeypatch, marcap(date(2026, 11, 27)), observed=date(2026, 12, 1))
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: closed_day_snapshot(date(2026, 12, 1)))
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr._load_verified_universe(1000, date(2026, 12, 1), upload=False)


def test_empty_snapshot_of_a_past_trading_day_is_unverified(monkeypatch):
    # 시총이 빈 스냅숏이 오늘이 아닌 지난 거래일 것이면 장 전이 아니라 원천 이상이다.
    from data import kr_collector
    setup_kr(monkeypatch, marcap(date(2026, 11, 30)), observed=date(2026, 12, 1))
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: closed_day_snapshot(date(2026, 12, 1)))
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr._load_verified_universe(1000, date(2026, 12, 2), upload=False)


def test_pre_open_snapshot_with_fallback_tail_is_unverified(monkeypatch):
    # 기준본 마지막 날이 폴백(시총 결측)이면 그 세션을 증명할 원천이 없다 — 장 전 스냅숏도 마찬가지.
    from data import kr_collector
    setup_kr(monkeypatch, fallback_tail(date(2026, 11, 27), date(2026, 11, 30)), observed=date(2026, 12, 1))
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: closed_day_snapshot(date(2026, 12, 1)))
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr._load_verified_universe(1000, date(2026, 12, 1), upload=False)


def test_empty_snapshot_after_close_is_unverified(monkeypatch):
    # 15:30 뒤에도 비어 있으면 상류 마감 갱신 실패다 — 끝난 세션을 전날 기준본으로 덮지 않는다.
    from data import kr_collector
    setup_kr(monkeypatch, marcap(date(2026, 11, 30)), observed=date(2026, 12, 1))
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: closed_day_snapshot(date(2026, 12, 1)))
    monkeypatch.setattr(kr, "_kst_now", lambda: datetime(2026, 12, 1, 15, 30, tzinfo=KST))
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr._load_verified_universe(1000, date(2026, 12, 1), upload=False)


def test_pre_open_snapshot_with_fallback_on_a_closed_day_is_unverified(monkeypatch):
    # 거래일 조건만으로는 못 걸러지는 경우 — 기준본 마지막 날(토요일)에 시총이 없으면 거절한다.
    from data import kr_collector
    setup_kr(monkeypatch, fallback_tail(date(2026, 11, 27), date(2026, 11, 28)), observed=date(2026, 11, 30))
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: closed_day_snapshot(date(2026, 11, 30)))
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr._load_verified_universe(1000, date(2026, 11, 30), upload=False)


def test_pre_open_snapshot_after_holidays_keeps_last_session(monkeypatch):
    # 연휴(2026-10-03~05, KRX 달력 기준) 다음 날 장 전 — 연휴 전 마지막 세션(10-02)이 최신이다.
    from data import kr_collector, krx_calendar
    day = date(2026, 10, 6)
    last = max(krx_calendar.trading_days(date(2026, 9, 20), day - timedelta(days=1)))
    assert (day - last).days > 1
    setup_kr(monkeypatch, marcap(last), observed=day)
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: closed_day_snapshot(day))
    universe = kr._load_verified_universe(1000, day, upload=False)
    assert universe.attrs["source_date"] == last


def test_live_snapshot_rows_must_match_its_source_date(monkeypatch):
    from data import kr_collector
    setup_kr(monkeypatch, marcap(date(2026, 9, 30)), observed=date(2026, 10, 1))
    live = pd.DataFrame([{"Code": "000660", "Stocks": 7, "Marcap": 900, "Date": date(2026, 9, 30)}])
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: live)
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr._load_verified_universe(1000, date(2026, 10, 1), upload=False)


def test_dart_connect_retries_transient_failure(monkeypatch):
    # GHA→DART corpCode 다운로드가 한 번 끊겨 월간 KR 전체가 실패했다(2026-10-01 run 36837485902).
    attempts, sleeps = [], []
    def flaky():
        attempts.append(1)
        if len(attempts) < 3:
            raise ConnectionError()
        return "dart"
    monkeypatch.setattr(kr, "_get_dart", flaky)
    monkeypatch.setattr(kr.time, "sleep", sleeps.append)
    assert kr._connect_dart() == "dart"
    assert len(attempts) == 3 and len(sleeps) == 2


def test_dart_connect_gives_up_with_typed_error(monkeypatch):
    attempts = []
    def down():
        attempts.append(1)
        raise ConnectionError()
    monkeypatch.setattr(kr, "_get_dart", down)
    monkeypatch.setattr(kr.time, "sleep", lambda s: None)
    setup_kr(monkeypatch)
    with pytest.raises(db.FinancialsStateError, match="financials_dart_unavailable"):
        kr.collect_kr_financials(upload=False, years=[2026], today=date(2026, 9, 22))
    assert len(attempts) == kr._DART_ATTEMPTS


def test_calendar_no_reports_never_constructs_dart(monkeypatch):
    setup_kr(monkeypatch, marcap(date(2026, 2, 2)), observed=date(2026, 2, 2))
    monkeypatch.setattr(kr, "_get_dart", lambda: pytest.fail("no DART construction"))
    result = kr.collect_kr_financials(upload=False, years=[2026], today=date(2026, 2, 2))
    assert result == {"source_date": "2026-02-02", "valid_count": 1, "failed_count": 0}


def test_previous_unpublished_quarter_republished_without_dart(monkeypatch):
    setup_kr(monkeypatch)
    rows = pd.concat([financial("005930").assign(PeriodDate=date(2026, 3, 31), Quarter=1), financial("005930")])
    db.save_financials(rows, "kr")
    u = Drive()
    monkeypatch.setattr(db, "_get_uploader", lambda supplied=None: supplied or u)
    monkeypatch.setattr(kr, "_get_dart", lambda: pytest.fail("saved quarters are skipped"))
    kr.collect_kr_financials(upload=True, years=[2026], today=date(2026, 9, 22))
    assert u.uploads == [("kr_financials_2026.parquet", "kr/financials")]
    assert len(db.load_financials_year("kr", 2026)) == 2


def test_empty_remote_placeholder_preserves_local_unpublished_rows():
    db.save_financials(financial("005930"), "kr")
    u = Drive({"kr/financials": {"kr_financials_2026.parquet": financial().iloc[:0]}})
    db.ensure_drive_baseline("kr", kinds=("financials",), uploader=u)
    assert list(db.load_financials_year("kr", 2026)["Ticker"]) == ["005930"]


def test_second_candidate_reread_failure_replaces_no_files(monkeypatch):
    db.save_financials(pd.concat([financial(year=2025), financial(year=2026)]), "us")
    before = {year: db.local_financials_path("us", year).read_bytes() for year in [2025, 2026]}
    original = db._read_path
    def bad_second(path, kind, year):
        if path.suffix == ".tmp" and year == 2026:
            return original(path, kind, year).iloc[:0]
        return original(path, kind, year)
    monkeypatch.setattr(db, "_read_path", bad_second)
    with pytest.raises(db.FinancialsStateError):
        db.save_financials(pd.concat([financial("MSFT", 2025), financial("MSFT", 2026)]), "us")
    assert before == {year: db.local_financials_path("us", year).read_bytes() for year in before}


def test_crypto_publish_false_propagates_after_local_save(monkeypatch):
    import requests
    import yfinance
    u = Drive(upload_result=False)
    constructed = []
    def uploader(supplied=None):
        if supplied is None: constructed.append(1)
        return supplied or u
    monkeypatch.setattr(db, "_get_uploader", uploader)
    class Response:
        def raise_for_status(self): pass
        def json(self):
            return {"data": {"cryptoCurrencyList": [{"symbol": "BTC", "name": "Bitcoin",
                    "circulatingSupply": 100, "quotes": [{"marketCap": 200}]}]}}
    monkeypatch.setattr(requests.Session, "get", lambda *a, **k: Response())
    monkeypatch.setattr(yfinance, "Ticker", lambda *a: type("Ticker", (), {"info": {}})())
    with pytest.raises(db.FinancialsPublishError):
        fc.collect_crypto_ratios(upload=True)
    assert constructed == [1]
    assert len(db.load_ratios_year("crypto", date.today().year)) == 1
    assert len(u.uploads) == 1


def test_kr_failed_fifty_ticker_flush_keeps_local_and_stops(monkeypatch):
    codes = [f"{i:05d}0" for i in range(1, 52)]
    universe = pd.DataFrame({"Code": codes, "Stocks": [100] * len(codes)})
    universe.attrs.update(source_date=date(2026, 9, 22), valid_count=len(codes))
    monkeypatch.setattr(kr, "_load_verified_universe", lambda *a, **kw: universe)
    u = Drive(upload_result=False)
    monkeypatch.setattr(db, "_get_uploader", lambda supplied=None: supplied or u)
    calls = []
    def report(dart, code, year, reprt_code):
        calls.append((code, reprt_code))
        return pd.DataFrame([{"sj_div": "IS", "account_nm": "당기순이익",
            "thstrm_amount": "10" if reprt_code == "11013" else "20"}])
    monkeypatch.setattr(kr, "_fetch_report", report)
    with pytest.raises(db.FinancialsPublishError):
        kr.collect_kr_financials(upload=True, dart=object(), years=[2026], today=date(2026, 9, 22))
    assert len(calls) == 100 and codes[-1] not in {code for code, _ in calls}
    assert len(db.load_financials_year("kr", 2026)) == 100
    assert len(u.uploads) == 1


def test_real_drive_upload_string_contract_is_accepted(monkeypatch):
    import sys
    import types
    from data.drive_uploader import DriveUploader
    db.save_financials(financial(), "us")
    class Response:
        def execute(self, **kwargs): return {"id": "synthetic_file_id"}
    class Files:
        def update(self, **kwargs):
            assert kwargs["fileId"] == "synthetic_file_id"
            return Response()
        def create(self, **kwargs): pytest.fail("existing slot must be updated")
    service = types.SimpleNamespace(files=lambda: Files())
    uploader = DriveUploader.__new__(DriveUploader)
    monkeypatch.setattr(uploader, "_get_service", lambda: service)
    monkeypatch.setattr(uploader, "_get_or_create_folder", lambda folder: "synthetic_folder")
    monkeypatch.setattr(uploader, "_find_file", lambda folder, name: "synthetic_file_id")
    http = types.ModuleType("googleapiclient.http")
    http.MediaFileUpload = lambda *a, **kw: object()
    monkeypatch.setitem(sys.modules, "googleapiclient.http", http)
    assert db.upload_financials("us", [2026], uploader) == []


# ── 2026-10-01 financials_value_invalid: 비율의 ±inf 는 결측 ─────────────────────
# 09-04 구 코드가 야후 trailingPE "Infinity" 를 그대로 저장했고(us_ratios_2026 PE·PS 4행),
# 09-22 strict 검증이 그 기준본을 거부해 10-01 월간 실행 전체(US·Crypto·KR)가 46초 만에 죽었다.
@pytest.mark.parametrize("value", [float("inf"), float("-inf")])
def test_legacy_infinite_ratio_baseline_reads_as_missing(value):
    frame = pd.concat([ratio("AAPL"), ratio("LOSS", value=value)], ignore_index=True)
    checked = db._validated_frame(frame, "ratios", 2026).set_index("Ticker")
    assert checked.at["AAPL", "PE"] == 10
    assert pd.isna(checked.at["LOSS", "PE"])


def test_infinite_financials_value_is_still_rejected():
    with pytest.raises(db.FinancialsStateError, match="financials_value_invalid"):
        db._validated_frame(financial(value=float("inf")), "financials", 2026)


def test_string_ratio_is_still_rejected():
    with pytest.raises(db.FinancialsStateError, match="financials_value_invalid"):
        db._validated_frame(ratio(value="Infinity"), "ratios", 2026)


def test_collector_stores_yahoo_infinity_as_missing(monkeypatch):
    import yfinance
    from types import SimpleNamespace
    info = {"trailingPE": "Infinity", "priceToSalesTrailing12Months": float("inf"),
            "priceToBook": 2.5, "marketCap": 1e9, "shortName": "Loss Co"}
    monkeypatch.setattr(yfinance, "Ticker", lambda t: SimpleNamespace(info=info))
    row = fc._fetch_ratios_snapshot("LOSS", date(2026, 10, 1))
    assert row["PE"] is None and row["PS"] is None and row["PB"] == 2.5


# ── DM-11: 마지막 저장일이 야후 폴백일(Marcap 결측)인 기준본 ──
# 오늘 원천이 실패해 검증 폴백으로 저장한 날은 시총이 비어 있다. 그날이 마지막 저장일이면
# 기준본만으로는 최신 세션의 유니버스를 증명할 수 없지만, 같은 원천의 그날 이후 스냅숏은
# 증명할 수 있다 — 그 스냅숏으로 고르고, 증명할 수 없으면 종전대로 universe_unverified.
def fallback_tail(valid_day, fallback_day):
    fallback = pd.DataFrame([{"Code": "005930", "Stocks": None, "Marcap": float("nan"),
                              "Date": fallback_day}])
    return pd.concat([marcap(valid_day), fallback], ignore_index=True)


@pytest.mark.parametrize("observed", [date(2026, 9, 30), date(2026, 10, 1)])
def test_fallback_tail_uses_live_snapshot_of_that_session_or_later(monkeypatch, observed):
    from data import kr_collector
    setup_kr(monkeypatch, fallback_tail(date(2026, 9, 29), date(2026, 9, 30)), observed=observed)
    live = pd.DataFrame([{"Code": "000660", "Stocks": 7, "Marcap": 900, "Date": observed}])
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: live)
    universe = kr._load_verified_universe(1000, date(2026, 10, 1), upload=False)
    assert list(universe["Code"]) == ["000660"]
    assert universe.attrs["source_date"] == observed


@pytest.mark.parametrize("observed, snap, ok", [
    (date(2026, 12, 30), date(2027, 1, 1), True),     # 그날 스냅숏이 마지막 세션을 증명한다
    (date(2026, 12, 30), date(2027, 1, 4), False),    # 새해 첫 거래일이 이미 있다
    (date(2026, 12, 29), date(2027, 1, 1), False),    # 폴백일보다 오래된 스냅숏
])
def test_new_year_with_fallback_on_the_last_session(monkeypatch, observed, snap, ok):
    from data import kr_db
    live = pd.DataFrame([{"Code": "000660", "Stocks": 7, "Marcap": 900, "Date": observed}])
    new_year_kr(monkeypatch, date(2026, 12, 29), observed, live)
    tail = fallback_tail(date(2026, 12, 29), date(2026, 12, 30))
    monkeypatch.setattr(kr_db, "load_year", lambda y, strict=False: tail if y == 2026 else tail.iloc[:0])
    if ok:
        universe = kr._load_verified_universe(1000, snap, upload=False)
        assert list(universe["Code"]) == ["000660"] and universe.attrs["source_date"] == observed
    else:
        with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
            kr._load_verified_universe(1000, snap, upload=False)


def test_new_year_with_fallback_tail_and_closed_day_snapshot_is_unverified(monkeypatch):
    # 1월 1일 스냅숏은 휴장이라 비어 있다. 12-30 이 폴백일이면 그 세션을 증명할 자료가 없다.
    from data import kr_db
    new_year_kr(monkeypatch, date(2026, 12, 29), date(2027, 1, 1), closed_day_snapshot(date(2027, 1, 1)))
    tail = fallback_tail(date(2026, 12, 29), date(2026, 12, 30))
    monkeypatch.setattr(kr_db, "load_year", lambda y, strict=False: tail if y == 2026 else tail.iloc[:0])
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr._load_verified_universe(1000, date(2027, 1, 1), upload=False)


def test_fallback_tail_with_older_snapshot_is_unverified(monkeypatch):
    # 스냅숏이 폴백일보다 오래됐으면 폴백일 세션의 유니버스는 아무도 증명하지 못한다.
    setup_kr(monkeypatch, fallback_tail(date(2026, 9, 29), date(2026, 9, 30)), observed=date(2026, 9, 29))
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr._load_verified_universe(1000, date(2026, 10, 1), upload=False)


def test_fallback_tail_with_closed_day_snapshot_is_unverified(monkeypatch):
    # 금요일이 폴백일이면 일요일 빈 스냅숏 뒤로 목요일 기준본을 쓰면 안 된다(금요일 세션 누락).
    from data import kr_collector
    setup_kr(monkeypatch, fallback_tail(date(2026, 10, 29), date(2026, 10, 30)), observed=date(2026, 11, 1))
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", lambda: closed_day_snapshot(date(2026, 11, 1)))
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr._load_verified_universe(1000, date(2026, 11, 1), upload=False)


def test_fallback_tail_with_failed_source_blocks_dart_and_publish(monkeypatch):
    # 원천 실패는 빈 프레임이 아니라 typed 오류다 — read_krx_snapshot 자체가 던지게 해 시험한다.
    from data import kr_collector
    setup_kr(monkeypatch, fallback_tail(date(2026, 9, 29), date(2026, 9, 30)), observed=date(2026, 10, 1))

    def source_down():
        raise kr_collector.KrCollectionError("kr_source_failed")
    monkeypatch.setattr(kr_collector, "read_krx_snapshot", source_down)
    u = Drive()
    monkeypatch.setattr(db, "_get_uploader", lambda *a: u)

    class NoDart:
        def finstate(self, *a, **kw): pytest.fail("DART must not run")
    with pytest.raises(db.FinancialsStateError, match="universe_unverified"):
        kr.collect_kr_financials(upload=True, dart=NoDart(), years=[2026], today=date(2026, 10, 1))
    assert u.uploads == []
