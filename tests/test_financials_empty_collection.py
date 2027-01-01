"""원천이 통째로 비었는데 성공으로 끝나지 않게 한다(2027-01-01)."""
import sys
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from data import execution_safety, financials_collector as fc, financials_db as db
from data import kr_financials_collector as kr


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_LOCAL_ROOT", tmp_path / "db")
    monkeypatch.setattr(fc.time, "sleep", lambda n: None)
    monkeypatch.setattr(kr, "_SLEEP_SEC", 0)


def run_us(monkeypatch, infos):
    """infos: {종목: info dict | 예외}. 재무제표는 전부 비어 있다(ETF 와 같다)."""
    class Ticker:
        def __init__(self, name):
            self.name = name

        @property
        def info(self):
            value = infos[self.name]
            if isinstance(value, Exception):
                raise value
            return value

    monkeypatch.setitem(sys.modules, "yfinance", SimpleNamespace(Ticker=Ticker))
    monkeypatch.setattr(fc, "_fetch_quarterly_financials", lambda ticker: pd.DataFrame())
    fc.collect_us_financials(list(infos), upload=False)


def saved_us():
    return set(db.load_ratios_year("us", date.today().year)["Ticker"])


# 야후는 못 찾은 종목에 빈 dict 대신 값이 None 인 키 하나를 주기도 한다.
@pytest.mark.parametrize("empty", [{}, {"trailingPegRatio": None}, RuntimeError("rate limited")])
def test_us_all_ratios_empty_fails_and_saves_nothing(monkeypatch, empty):
    with pytest.raises(db.FinancialsStateError, match="financials_collection_empty"):
        run_us(monkeypatch, {f"T{i}": empty for i in range(12)})
    assert saved_us() == set()


def test_us_mostly_empty_fails_but_keeps_what_arrived(monkeypatch):
    infos = {f"T{i}": {} for i in range(12)} | {f"OK{i}": {"trailingPE": 9.0} for i in range(3)}
    with pytest.raises(db.FinancialsStateError, match="financials_collection_empty"):
        run_us(monkeypatch, infos)
    assert saved_us() == {"OK0", "OK1", "OK2"}


def test_us_partial_rows_are_normal_and_few_empty_ones_are_only_counted(monkeypatch, caplog):
    etf = {"longName": "SPDR S&P 500", "regularMarketPrice": 600.0, "currency": "USD"}
    infos = {f"ETF{i}": etf for i in range(11)} | {"GONE": {}}
    run_us(monkeypatch, infos)
    assert saved_us() == {f"ETF{i}" for i in range(11)}
    record = next(r for r in caplog.records if r.getMessage() == "financials_ratios_empty")
    assert execution_safety.PublicFormatter().format(record).endswith(
        "financials_ratios_empty ratios_empty=1 ratios_requested=12")


class Dart:
    def __init__(self, filled=()):
        self.filled, self.calls = filled, 0

    def finstate(self, code, year, reprt_code="11011"):
        self.calls += 1
        if code not in self.filled:
            return pd.DataFrame()   # OpenDartReader 는 한도 초과·키 오류에도 빈 표를 준다
        return pd.DataFrame([{"sj_div": "IS", "fs_div": "CFS", "account_nm": "당기순이익",
                              "thstrm_amount": "10", "thstrm_add_amount": ""}])


CODES = [f"{i:05d}0" for i in range(1, 11)]


def run_kr(monkeypatch, dart, stored=()):
    universe = pd.DataFrame({"Code": CODES, "Stocks": [100] * len(CODES)})
    universe.attrs.update(source_date=date(2026, 6, 1), valid_count=len(CODES))
    monkeypatch.setattr(kr, "_load_verified_universe", lambda *a, **k: universe)
    if stored:
        db.save_financials(pd.DataFrame([
            {"Ticker": code, "PeriodDate": date(2026, 3, 31), "Year": 2026, "Quarter": 1,
             "NetIncome": 5.0, "SnapDate": date(2026, 5, 20)} for code in stored]), "kr")
    return kr.collect_kr_financials(upload=False, dart=dart, years=[2026], today=date(2026, 6, 1))


def test_kr_every_report_empty_fails(monkeypatch):
    dart = Dart()
    with pytest.raises(db.FinancialsStateError, match="financials_collection_empty"):
        run_kr(monkeypatch, dart)
    assert dart.calls == len(CODES)


def test_kr_few_late_filers_still_empty_is_normal(monkeypatch):
    """새 분기가 없는 달에는 늦게 내는 몇 종목만 다시 묻고 전부 비는 것이 정상이다."""
    dart = Dart()
    assert run_kr(monkeypatch, dart, stored=CODES[:8])["failed_count"] == 0
    assert dart.calls == 2


def test_kr_one_filled_report_is_not_an_outage(monkeypatch):
    assert run_kr(monkeypatch, Dart(filled=CODES[:1]))["failed_count"] == 0
    assert set(db.load_financials_year("kr", 2026)["Ticker"]) == {CODES[0]}


@pytest.mark.parametrize("empty,fails", [(5, False), (6, True)])
def test_us_half_is_the_boundary(monkeypatch, empty, fails):
    infos = {f"T{i}": {} for i in range(empty)} | {f"OK{i}": {"trailingPE": 9.0} for i in range(12 - empty)}
    if fails:
        with pytest.raises(db.FinancialsStateError, match="financials_collection_empty"):
            run_us(monkeypatch, infos)
    else:
        run_us(monkeypatch, infos)
    assert saved_us() == {f"OK{i}" for i in range(12 - empty)}


@pytest.mark.parametrize("asked,fails", [(4, False), (5, True)])
def test_kr_half_is_the_boundary(monkeypatch, asked, fails):
    stored = CODES[:len(CODES) - asked]
    if fails:
        with pytest.raises(db.FinancialsStateError, match="financials_collection_empty"):
            run_kr(monkeypatch, Dart(), stored=stored)
    else:
        assert run_kr(monkeypatch, Dart(), stored=stored)["failed_count"] == 0


def test_new_empty_row_is_refused_but_an_old_stored_one_still_reads(monkeypatch):
    day = date.today()
    blank, good = {"Ticker": "OLD", "SnapDate": day}, {"Ticker": "GOOD", "SnapDate": day, "PE": 9.0}
    with monkeypatch.context() as m:   # 2026 년까지의 저장 방식: 빈 행도 그대로 저장됐다
        m.setattr(db, "ratio_row_has_value", lambda row: True)
        db.save_ratios(pd.DataFrame([blank], columns=["Ticker", "SnapDate", "PE"]), "us")
    with pytest.raises(db.FinancialsStateError, match="financials_collection_empty"):
        db.save_ratios(pd.DataFrame([good, {**blank, "Ticker": "NEW"}]), "us")
    assert saved_us() == {"OLD"}
    db.save_ratios(pd.DataFrame([good]), "us")
    assert saved_us() == {"OLD", "GOOD"}
