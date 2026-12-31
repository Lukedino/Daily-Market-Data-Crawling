"""KR 지수(KOSPI·KOSDAQ) 일봉 수집 — 합성 원천·임시 로컬 DB만(네트워크·Drive 0)."""
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

import main as entry
from data import execution_safety, krx_calendar, kr_index, ohlc_db

KST = timezone(timedelta(hours=9))
ROOT = Path(__file__).resolve().parents[1]
# 2024 설 연휴: 02-09(금)·02-12(월 대체) 휴장 — 달력이 그렇게 아는지 먼저 확인한다.
HOLIDAY = date(2024, 2, 9)


def _late(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, 23, 0, tzinfo=KST)


def _base(symbol: str) -> float:
    return 2500.0 if symbol == "^KS11" else 800.0


def make_fetcher(*, skip=(), holiday_rows=(), bad=(), shift=0.0, calls=None):
    """[start, end) 의 KRX 거래일마다 봉을 만든다. 휴장일 행·빠진 날·잘못된 값을 주입할 수 있다."""
    def fetcher(symbol, start, end_exclusive):
        if calls is not None:
            calls.append((symbol, start, end_exclusive))
        rows, day = [], start
        while day < end_exclusive:
            open_day = krx_calendar.session_status(day)[0] != "closed"
            if (open_day and (symbol, day) not in skip) or day in holiday_rows:
                close = _base(symbol) + day.toordinal() % 50 + shift
                high, low = close + 5, close - 5
                if (symbol, day) in bad:
                    high = low - 1
                rows.append({"Date": pd.Timestamp(day).tz_localize("Asia/Seoul"),
                             "Open": close - 1, "High": high, "Low": low, "Close": close,
                             "Volume": 1000.0})
            day += timedelta(days=1)
        return pd.DataFrame(rows).set_index("Date") if rows else pd.DataFrame()
    return fetcher


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(ohlc_db, "_LOCAL_ROOT", tmp_path / "ohlc_db")
    monkeypatch.setattr(ohlc_db, "_STATUS_PATH", tmp_path / "db_status.json")
    monkeypatch.setattr(ohlc_db, "_PENDING_PATH", tmp_path / "backfill_pending.json")

    def no_drive(*a, **k):
        raise AssertionError("Drive 접근 금지")
    monkeypatch.setattr(ohlc_db, "download_year_state", no_drive)
    monkeypatch.setattr(ohlc_db, "upload_years", no_drive)

    def no_fallback(*a):
        raise ConnectionError("보조 원천 없음")
    monkeypatch.setattr(kr_index, "_fdr_history", no_fallback)
    return tmp_path


def _stored(year=2024):
    df = ohlc_db.load_year(kr_index.MARKET, year, strict=True)
    df["Date"] = pd.to_datetime(df["Date"]).dt.date
    return df


def test_calendar_assumption():
    assert krx_calendar.session_status(HOLIDAY)[0] == "closed"


def test_backfill_writes_both_indices_for_every_session_and_drops_holiday_rows(db):
    start, end = date(2024, 2, 1), date(2024, 2, 20)
    result = kr_index.run_backfill(start, end, upload=False,
                                   fetcher=make_fetcher(holiday_rows={HOLIDAY}), now_kst=_late(end))
    df = _stored()
    sessions = krx_calendar.trading_days(start, end)
    assert set(df["Ticker"]) == {"^KS11", "^KQ11"}
    assert sorted(set(df["Date"])) == sessions
    assert len(df) == 2 * len(sessions) == result["rows"]
    assert HOLIDAY not in set(df["Date"])
    # 앞쪽 여유로 받은 봉 덕에 첫날 등락률도 채워진다. 지수엔 거래대금·시총이 없다.
    assert df["ChangesRatio"].notna().all()
    assert df["Amount"].isna().all() and df["MarketCap"].isna().all()
    assert list(df.columns) == kr_index._SCHEMA_COLS


def test_missing_session_for_one_index_blocks_the_whole_save(db):
    start, end = date(2024, 2, 1), date(2024, 2, 20)
    with pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_backfill(start, end, upload=False,
                              fetcher=make_fetcher(skip={("^KQ11", date(2024, 2, 14))}), now_kst=_late(end))
    assert error.value.code == "kr_index_incomplete"
    assert not ohlc_db.local_path(kr_index.MARKET, 2024).exists()


def test_invalid_bar_is_rejected(db):
    start, end = date(2024, 2, 1), date(2024, 2, 20)
    with pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_backfill(start, end, upload=False,
                              fetcher=make_fetcher(bad={("^KS11", date(2024, 2, 13))}), now_kst=_late(end))
    assert error.value.code == "kr_index_values_invalid"


def test_source_failure_and_empty_response_are_typed(db):
    def boom(*a):
        raise RuntimeError("https://example.invalid secret-ish detail")
    for fetcher in (boom, lambda *a: pd.DataFrame()):
        with pytest.raises(kr_index.KrIndexError) as error:
            kr_index.run_backfill(date(2024, 2, 1), date(2024, 2, 20), upload=False,
                                  fetcher=fetcher, now_kst=_late(date(2024, 2, 20)))
        assert error.value.code == "kr_index_source_failed"


def test_unfinished_today_bar_is_neither_required_nor_saved(db):
    today = date(2024, 2, 20)
    morning = datetime(2024, 2, 20, 10, 0, tzinfo=KST)
    kr_index.run_backfill(date(2024, 2, 1), today, upload=False,
                          fetcher=make_fetcher(skip={("^KS11", today), ("^KQ11", today)}), now_kst=morning)
    assert max(_stored()["Date"]) == date(2024, 2, 19)


def test_daily_refetches_recent_sessions_and_appends(db):
    kr_index.run_backfill(date(2024, 2, 1), date(2024, 2, 16), upload=False,
                          fetcher=make_fetcher(), now_kst=_late(date(2024, 2, 16)))
    calls = []
    result = kr_index.run_daily(upload=False, fetcher=make_fetcher(calls=calls), now_kst=_late(date(2024, 2, 20)))
    df = _stored()
    assert max(df["Date"]) == date(2024, 2, 20)
    assert not df.duplicated(["Ticker", "Date"]).any()
    # 재조회 시작 = 마지막 저장일(02-16) 포함 5거래일 전 → 16·15·14·13·08 (02-09·02-12 휴장).
    assert result["start"] == date(2024, 2, 8)
    assert result["compared"] > 0


def _seed(until=date(2024, 2, 16)):
    kr_index.run_backfill(date(2024, 1, 15), until, upload=False, fetcher=make_fetcher(), now_kst=_late(until))


def _both(*days):
    return {(symbol, day) for symbol in kr_index.TICKERS for day in days}


@pytest.mark.parametrize("gap", [date(2024, 2, 16), date(2024, 2, 14)])
def test_daily_keeps_stored_session_missing_from_source(db, caplog, gap):
    """2026-12-23: 야후가 이미 저장된 12-22 를 빈 값으로 돌려줘 새 날까지 막혔다."""
    _seed()
    before = _stored().set_index(["Ticker", "Date"])
    with caplog.at_level("WARNING"):
        kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(gap)), now_kst=_late(date(2024, 2, 19)))
    after = _stored().set_index(["Ticker", "Date"])
    pd.testing.assert_frame_equal(after.loc[before.index], before)     # 저장된 날은 등락률까지 그대로
    for symbol in kr_index.TICKERS:
        new, prev = after.at[(symbol, date(2024, 2, 19)), "Close"], after.at[(symbol, date(2024, 2, 16)), "Close"]
        assert after.at[(symbol, date(2024, 2, 19)), "ChangesRatio"] == pytest.approx((new / prev - 1) * 100)
    kept = [r for r in caplog.records if r.message == "kr_index_stored_sessions_kept"]
    assert [r.public_metrics for r in kept] == [{"kr_date": gap.isoformat(), "kr_dates": 1}]


def test_daily_keeps_exactly_the_limit_of_stored_sessions(db, caplog):
    _seed()
    before = _stored().set_index(["Ticker", "Date"])
    gaps = (date(2024, 2, 14), date(2024, 2, 15))
    with caplog.at_level("WARNING"):
        kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(*gaps)), now_kst=_late(date(2024, 2, 19)))
    after = _stored().set_index(["Ticker", "Date"])
    pd.testing.assert_frame_equal(after.loc[before.index], before)
    assert all((symbol, date(2024, 2, 19)) in after.index for symbol in kr_index.TICKERS)
    kept = [r for r in caplog.records if r.message == "kr_index_stored_sessions_kept"]
    assert [r.public_metrics["kr_dates"] for r in kept] == [2]


def test_gap_just_before_the_window_does_not_change_stored_ratio(db):
    _seed()
    before = _stored().set_index(["Ticker", "Date"])
    # 증분 시작일은 02-08 — 그 앞날이 원천에서 빠져도 02-08 의 등락률이 바뀌면 안 된다.
    kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(date(2024, 2, 7))), now_kst=_late(date(2024, 2, 19)))
    pd.testing.assert_frame_equal(_stored().set_index(["Ticker", "Date"]).loc[before.index], before)


@pytest.mark.parametrize("skip", [
    _both(date(2024, 2, 19)),                                                 # 저장본에도 없는 새 날
    {("^KQ11", date(2024, 2, 19))},                                           # 한 지수만 없는 새 날
    _both(date(2024, 2, 13), date(2024, 2, 14), date(2024, 2, 15)),           # 한도 초과
])
def test_daily_still_fails_when_stored_rows_cannot_cover_the_gap(db, skip):
    _seed()
    before = ohlc_db.local_path(kr_index.MARKET, 2024).read_bytes()
    with pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=skip), now_kst=_late(date(2024, 2, 19)))
    assert error.value.code == "kr_index_incomplete"
    assert ohlc_db.local_path(kr_index.MARKET, 2024).read_bytes() == before


NEW_DAY = date(2024, 2, 19)
NEXT_MORNING = datetime(2024, 2, 20, 6, 30, tzinfo=KST)      # 오늘(02-20)은 아직 요구하지 않는다


def _fallback(**kw):
    base = make_fetcher(**kw)

    def fetcher(symbol, start, end_exclusive):
        frame = base(symbol, start, end_exclusive)
        return frame.drop(columns="Volume").tz_localize(None) if len(frame) else frame
    return fetcher


@pytest.mark.parametrize("skip", [_both(NEW_DAY), {("^KQ11", NEW_DAY)}, _both(date(2024, 2, 16), NEW_DAY)])
def test_daily_fills_new_day_from_matching_fallback(db, caplog, skip):
    """2026-12-24: 야후가 12-22 에 이어 저장본에 없는 12-23 도 비워 줬다."""
    _seed()
    before = _stored().set_index(["Ticker", "Date"])
    with caplog.at_level("WARNING"):
        kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=skip), now_kst=NEXT_MORNING, fallback=_fallback())
    after = _stored().set_index(["Ticker", "Date"])
    pd.testing.assert_frame_equal(after.loc[before.index], before)
    expected = make_fetcher()
    for symbol in kr_index.TICKERS:
        row, want = after.loc[(symbol, NEW_DAY)], expected(symbol, NEW_DAY, date(2024, 2, 20)).iloc[0]
        assert [row[c] for c in ("Open", "High", "Low", "Close")] == [want[c] for c in ("Open", "High", "Low", "Close")]
        assert pd.isna(row["Volume"]) == ((symbol, NEW_DAY) in skip)
        assert row["ChangesRatio"] == pytest.approx((row["Close"] / after.at[(symbol, date(2024, 2, 16)), "Close"] - 1) * 100)
    used = [r for r in caplog.records if r.message == "kr_index_fallback_used"]
    assert [r.public_metrics for r in used] == [{"kr_date": NEW_DAY.isoformat(), "kr_dates": 1}]


@pytest.mark.parametrize("fallback, event", [
    (_fallback(shift=5.0), "kr_index_fallback_mismatch"),
    (lambda *a: pd.DataFrame(), "kr_index_fallback_mismatch"),                 # 대조할 날이 없다
    (_fallback(skip=_both(NEW_DAY)), None),                                      # 보조 원천에도 없는 날
    (_fallback(bad={("^KS11", NEW_DAY)}), None),                                 # 채운 봉도 값 검증을 받는다
])
def test_untrusted_fallback_saves_nothing(db, caplog, fallback, event):
    _seed()
    before = ohlc_db.local_path(kr_index.MARKET, 2024).read_bytes()
    with caplog.at_level("WARNING"), pytest.raises(kr_index.KrIndexError):
        kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(NEW_DAY)), now_kst=NEXT_MORNING,
                           fallback=fallback)
    assert event is None or event in [r.message for r in caplog.records]
    assert ohlc_db.local_path(kr_index.MARKET, 2024).read_bytes() == before


@pytest.mark.parametrize("new_days, ok", [(2, True), (3, False)])
def test_fallback_limit(db, new_days, ok):
    _seed()
    days = [date(2024, 2, 19), date(2024, 2, 20), date(2024, 2, 21)][:new_days]
    run = lambda: kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(*days)),
                                     now_kst=datetime(2024, 2, days[-1].day + 1, 6, 30, tzinfo=KST),
                                     fallback=_fallback())
    if ok:
        run()
        assert set(days) <= set(_stored()["Date"])
    else:
        with pytest.raises(kr_index.KrIndexError) as error:
            run()
        assert error.value.code == "kr_index_incomplete"


@pytest.mark.parametrize("now", [_late(NEW_DAY), datetime(2024, 2, 20, 0, 30, tzinfo=KST),
                                 datetime(2024, 2, 20, 5, 59, tzinfo=KST)])
def test_fallback_never_fills_an_unsettled_day(db, now):
    """다음 날 06:00 전의 행은 장중 값일 수 있다 — 겹치는 날이 모두 맞아도 믿지 않는다."""
    _seed()
    before = ohlc_db.local_path(kr_index.MARKET, 2024).read_bytes()
    with pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(NEW_DAY)), now_kst=now,
                           fallback=_fallback())
    assert error.value.code == "kr_index_incomplete"
    assert ohlc_db.local_path(kr_index.MARKET, 2024).read_bytes() == before


def test_fallback_fills_from_six_in_the_morning(db):
    _seed()
    kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(NEW_DAY)),
                       now_kst=datetime(2024, 2, 20, 6, 0, tzinfo=KST), fallback=_fallback())
    assert NEW_DAY in set(_stored()["Date"])


@pytest.mark.parametrize("overlap, ok", [(3, True), (2, False)])
def test_fallback_needs_minimum_overlap(db, overlap, ok):
    _seed()
    full = _fallback()
    keep = krx_calendar.trading_days(date(2024, 2, 1), date(2024, 2, 16))[-overlap:] + [NEW_DAY]

    def short(*a):
        frame = full(*a)
        return frame[[stamp.date() in keep for stamp in frame.index]]
    run = lambda: kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(NEW_DAY)),
                                     now_kst=NEXT_MORNING, fallback=short)
    if ok:
        run()
        assert NEW_DAY in set(_stored()["Date"])
    else:
        with pytest.raises(kr_index.KrIndexError):
            run()


def test_unsettled_today_does_not_block_filling_a_settled_day(db):
    """오늘 봉은 두 원천이 다를 수 있다(보조 원천은 장중 캐시). 확정된 날끼리만 견준다."""
    _seed()
    full, today = _fallback(), date(2024, 2, 20)

    def intraday(*a):
        frame = full(*a)
        frame.loc[pd.Timestamp(today), ["Open", "High", "Low", "Close"]] *= 0.99
        return frame
    kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(NEW_DAY)), now_kst=_late(today),
                       fallback=intraday)
    after = _stored().set_index(["Ticker", "Date"])
    for symbol in kr_index.TICKERS:
        assert after.at[(symbol, today), "Close"] == _base(symbol) + today.toordinal() % 50   # 오늘 값은 주 원천
        assert (symbol, NEW_DAY) in after.index


def test_unsettled_today_does_not_count_as_overlap(db):
    _seed()
    full = _fallback()
    keep = krx_calendar.trading_days(date(2024, 2, 1), date(2024, 2, 16))[-2:] + [NEW_DAY, date(2024, 2, 20)]

    def short(*a):
        frame = full(*a)
        return frame[[stamp.date() in keep for stamp in frame.index]]
    with pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(NEW_DAY)),
                           now_kst=_late(date(2024, 2, 20)), fallback=short)
    assert error.value.code == "kr_index_incomplete"


def test_one_differing_overlap_day_rejects_the_fallback(db):
    _seed()
    full = _fallback()

    def one_off(*a):
        frame = full(*a)
        frame.loc[pd.Timestamp(2024, 2, 14), "Close"] *= 1.001
        return frame
    with pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(NEW_DAY)), now_kst=NEXT_MORNING,
                           fallback=one_off)
    assert error.value.code == "kr_index_incomplete"


def test_failing_fallback_is_logged_and_saves_nothing(db, caplog):
    _seed()
    with caplog.at_level("WARNING"), pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(NEW_DAY)), now_kst=NEXT_MORNING)
    assert error.value.code == "kr_index_incomplete"
    assert "kr_index_fallback_failed" in [r.message for r in caplog.records]


def test_backfill_does_not_use_fallback(db, monkeypatch):
    monkeypatch.setattr(kr_index, "_fdr_history", _fallback())
    with pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_backfill(date(2024, 2, 1), NEW_DAY, upload=False,
                              fetcher=make_fetcher(skip=_both(NEW_DAY)), now_kst=_late(NEW_DAY))
    assert error.value.code == "kr_index_incomplete"


def test_basis_is_still_checked_when_a_stored_session_is_kept(db):
    _seed()
    with pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_daily(upload=False, fetcher=make_fetcher(skip=_both(date(2024, 2, 16)), shift=10.0),
                           now_kst=_late(date(2024, 2, 19)))
    assert error.value.code == "kr_index_basis_mismatch"


def test_backfill_does_not_use_stored_rows(db):
    _seed()
    with pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_backfill(date(2024, 2, 1), date(2024, 2, 19), upload=False,
                              fetcher=make_fetcher(skip=_both(date(2024, 2, 14))), now_kst=_late(date(2024, 2, 19)))
    assert error.value.code == "kr_index_incomplete"


def test_daily_without_backfill_refuses(db):
    with pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_daily(upload=False, fetcher=make_fetcher(), now_kst=_late(date(2024, 2, 20)))
    assert error.value.code == "kr_index_baseline_absent"


def test_changed_history_is_a_basis_mismatch_and_leaves_file_untouched(db):
    kr_index.run_backfill(date(2024, 2, 1), date(2024, 2, 16), upload=False,
                          fetcher=make_fetcher(), now_kst=_late(date(2024, 2, 16)))
    before = ohlc_db.local_path(kr_index.MARKET, 2024).read_bytes()
    with pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_daily(upload=False, fetcher=make_fetcher(shift=10.0), now_kst=_late(date(2024, 2, 20)))
    assert error.value.code == "kr_index_basis_mismatch"
    assert ohlc_db.local_path(kr_index.MARKET, 2024).read_bytes() == before


def test_upload_requires_existing_drive_slot_before_fetching(db, monkeypatch):
    monkeypatch.setattr(ohlc_db, "download_year_state", lambda *a, **k: "absent")
    calls = []
    with pytest.raises(kr_index.KrIndexError) as error:
        kr_index.run_backfill(date(2024, 2, 1), date(2024, 2, 20), upload=True,
                              fetcher=make_fetcher(calls=calls), now_kst=_late(date(2024, 2, 20)))
    assert error.value.code == "kr_index_slot_absent" and calls == []


def test_failed_baseline_download_writes_nothing(db, monkeypatch):
    monkeypatch.setattr(ohlc_db, "download_year_state", lambda *a, **k: "failed")
    with pytest.raises(ohlc_db.DriveSyncError):
        kr_index.run_backfill(date(2024, 2, 1), date(2024, 2, 20), upload=True,
                              fetcher=make_fetcher(), now_kst=_late(date(2024, 2, 20)))
    assert not ohlc_db.local_path(kr_index.MARKET, 2024).exists()


def test_upload_failure_is_raised(db, monkeypatch):
    monkeypatch.setattr(ohlc_db, "download_year_state", lambda *a, **k: "ok")
    monkeypatch.setattr(ohlc_db, "upload_years", lambda market, years, uploader=None: [f"{market}_2024.parquet"])
    with pytest.raises(ohlc_db.DriveSyncError):
        kr_index.run_backfill(date(2024, 2, 1), date(2024, 2, 20), upload=True,
                              fetcher=make_fetcher(), now_kst=_late(date(2024, 2, 20)))


def test_upload_success_publishes_written_years(db, monkeypatch):
    monkeypatch.setattr(ohlc_db, "download_year_state", lambda *a, **k: "ok")
    published = []
    monkeypatch.setattr(ohlc_db, "upload_years",
                        lambda market, years, uploader=None: published.append((market, years)) or [])
    kr_index.run_backfill(date(2023, 12, 20), date(2024, 1, 10), upload=True,
                          fetcher=make_fetcher(), now_kst=_late(date(2024, 1, 10)))
    assert published == [("kr_index", [2023, 2024])]


def test_codes_events_and_source_are_public():
    for code in ("kr_index_source_failed", "kr_index_values_invalid", "kr_index_incomplete",
                 "kr_index_basis_mismatch", "kr_index_slot_absent", "kr_index_baseline_absent"):
        assert code in execution_safety._ERROR_CODES
    assert "kr_index.py" in execution_safety._SOURCES
    assert "kr_index_saved" in execution_safety._EVENTS
    assert {"kr_index_stored_sessions_kept", "kr_index_fallback_used", "kr_index_fallback_failed",
            "kr_index_fallback_mismatch"} <= execution_safety._EVENTS


def test_cli_modes_and_drive_path_are_registered():
    text = (ROOT / "main.py").read_text(encoding="utf-8")
    assert '"kr-index-daily", "kr-index-backfill"' in text
    from config import DRIVE_PATHS
    assert DRIVE_PATHS["ohlc_kr_index"] == "kr_index"


def test_daily_workflow_step_is_gated_by_repository_variable():
    text = (ROOT / ".github" / "workflows" / "kr-daily.yml").read_text(encoding="utf-8")
    assert "--mode kr-index-daily --upload-drive" in text
    assert "vars.KR_INDEX_ENABLED == 'true'" in text
    backfill = (ROOT / ".github" / "workflows" / "kr-index-backfill.yml").read_text(encoding="utf-8")
    assert "daily-market-drive-writer" in backfill and "kr-index-backfill" in backfill


def test_placeholders_are_valid_zero_row_slots(tmp_path):
    import importlib.util
    spec = importlib.util.spec_from_file_location("ph", ROOT / "scripts" / "make_kr_index_placeholders.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    (path,) = module.write(tmp_path, [2024])
    frame = ohlc_db._read_year_path(path, 2024)
    assert frame.empty and list(frame.columns) == kr_index._SCHEMA_COLS


def test_change_after_a_closed_row_is_measured_from_the_last_session(db):
    """휴장일 봉을 빼면 다음 거래일 등락률은 직전 거래일 종가에서 다시 잰다."""
    days = [date(2024, 2, 7), date(2024, 2, 8), HOLIDAY, date(2024, 2, 13)]
    closes = [100.0, 100.0, 105.0, 110.0]
    raw = pd.DataFrame({c: closes for c in ("Open", "High", "Low", "Close")} | {"Volume": 1.0},
                       index=pd.DatetimeIndex(days))
    both = pd.concat([kr_index.normalize(raw * scale, symbol) for symbol, scale in (("^KS11", 1.0), ("^KQ11", 2.0))],
                     ignore_index=True)
    out, dropped = kr_index.drop_closed_rows(both)
    assert dropped == 2 and HOLIDAY not in set(out["Date"])
    for _, rows in out.groupby("Ticker"):
        assert rows["ChangesRatio"].isna().tolist() == [True, False, False]
        assert rows["ChangesRatio"].iloc[1:].tolist() == pytest.approx([0.0, 10.0])


def test_frames_without_closed_rows_are_returned_unchanged(db):
    frame = kr_index.fetch(date(2024, 2, 13), date(2024, 2, 16), fetcher=make_fetcher())
    frame.loc[1, "ChangesRatio"] = 7.0                                       # 다시 계산했다면 사라진다
    out, dropped = kr_index.drop_closed_rows(frame)
    assert dropped == 0
    pd.testing.assert_frame_equal(out, frame, check_exact=True)
