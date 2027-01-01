"""US 비율 스냅숏의 PER·PEG 재료 열 (2026-12-30).

가격·선행 EPS·통화·분할·결산일은 이미 받는 야후 info 응답에 들어 있다(추가 요청 0).
값이 비거나 이상해도 수집은 계속돼야 하고, 옛 파일은 그대로 읽히고 합쳐져야 한다.
"""
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from data import financials_collector as fc, financials_db as db
from scripts import make_financials_placeholders as maker

ROOT = Path(__file__).resolve().parents[1]
LEGACY = ["Ticker", "SnapDate", "Name", "Sector", "Industry", "MarketCap", "SharesOutstanding",
          "PE", "ForwardPE", "PB", "PS", "ROE", "ROA", "DebtToEquity", "Beta",
          "HeldPctInstitutions", "DividendYield", "EPS", "ProfitMargin", "OperatingMargin",
          "RevenueGrowth", "EarningsGrowth", "CurrentRatio"]
ADDED = ["SnapPrice", "SnapPriceDate", "PriceCurrency", "FinancialCurrency", "ForwardEPS",
         "EPSCurrentYear", "LastFiscalYearEnd", "NextFiscalYearEnd", "MostRecentQuarter",
         "LastSplitDate", "LastSplitFactor"]
TYPES = ["double", "date32[day]", "string", "string", "double", "double",
         "date32[day]", "date32[day]", "date32[day]", "date32[day]", "string"]
# 2026-12-30 야후 실측(ORLY) 그대로
INFO = {"longName": "O'Reilly", "regularMarketPrice": 90.84, "regularMarketTime": 1798578001,
        "currency": "USD", "financialCurrency": "USD", "forwardEps": 3.66609, "epsCurrentYear": 3.31366,
        "trailingEps": 3.26, "lastFiscalYearEnd": 1767139200, "nextFiscalYearEnd": 1798675200,
        "mostRecentQuarter": 1790726400, "lastSplitDate": 1749513600, "lastSplitFactor": "15:1"}


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_LOCAL_ROOT", tmp_path / "db")


def snapshot(monkeypatch, info, ticker="ORLY", day=date(2027, 1, 1)):
    reads = []

    class InfoOnly:
        """info 한 번만 허용한다. 다른 속성(splits·earnings_estimate 등)은 추가 요청이라 실패시킨다."""
        def __getattr__(self, name):
            reads.append(name)
            if name != "info":
                raise AssertionError(name)
            return info

    monkeypatch.setitem(sys.modules, "yfinance", SimpleNamespace(Ticker=lambda _: InfoOnly()))
    row = fc._fetch_ratios_snapshot(ticker, day)
    assert reads == ["info"]
    return row


def put_slot():
    """Drive 에 올려 둔 것과 같은 2027 빈 슬롯(23열)을 저장 위치에 놓는다."""
    slot = ROOT / "financials_placeholders/us/ratios/us_ratios_2027.parquet"
    assert pq.read_schema(slot).names == LEGACY
    path = db.local_ratios_path("us", 2027)
    path.parent.mkdir(parents=True)
    path.write_bytes(slot.read_bytes())
    return path


def added_types(path):
    types = {f.name: str(f.type) for f in pq.read_schema(path)}
    return [types[c] for c in ADDED]


def legacy_row(ticker="AAPL", day=date(2026, 12, 1)):
    return dict.fromkeys(LEGACY) | {"Ticker": ticker, "SnapDate": day, "Name": "Old", "PE": 10.0}


def test_new_columns_are_appended_after_the_unchanged_old_ones():
    assert db._RATIOS_COLS == LEGACY + ADDED


def test_snapshot_maps_fields_from_the_same_response(monkeypatch):
    row = snapshot(monkeypatch, INFO)
    assert {c: row[c] for c in ADDED} == {
        "SnapPrice": 90.84, "SnapPriceDate": date(2026, 12, 29),
        "PriceCurrency": "USD", "FinancialCurrency": "USD",
        "ForwardEPS": 3.66609, "EPSCurrentYear": 3.31366,
        "LastFiscalYearEnd": date(2025, 12, 31), "NextFiscalYearEnd": date(2026, 12, 31),
        "MostRecentQuarter": date(2026, 9, 30),
        "LastSplitDate": date(2025, 6, 10), "LastSplitFactor": "15:1"}


@pytest.mark.parametrize("bad", [None, "", "Infinity", float("nan"), float("inf"), 1e30, True, {}, []])
def test_odd_values_become_missing_and_never_stop_the_save(monkeypatch, bad):
    keys = [k for k in INFO if k not in {"longName", "trailingEps"}]
    odd = snapshot(monkeypatch, INFO | dict.fromkeys(keys, bad), ticker="ODD")
    dates_and_text = [c for c in ADDED if c not in {"SnapPrice", "ForwardEPS", "EPSCurrentYear"}]
    assert [odd[c] for c in ADDED] == [None if c in dates_and_text or bad != 1e30 else 1e30 for c in ADDED]
    good = snapshot(monkeypatch, INFO)
    db.save_ratios(pd.DataFrame([odd, good]), "us")
    saved = db.load_ratios_year("us", 2027).set_index("Ticker")
    assert saved.at["ORLY", "SnapPriceDate"] == date(2026, 12, 29)
    assert pd.isna(saved.at["ODD", "SnapPriceDate"])


def test_empty_response_is_not_saved(monkeypatch):
    with pytest.raises(db.FinancialsStateError, match="financials_collection_empty"):
        db.save_ratios(pd.DataFrame([snapshot(monkeypatch, INFO), snapshot(monkeypatch, {}, "GONE")]), "us")
    assert db.load_ratios_year("us", 2027).empty


def test_old_rows_keep_values_and_get_missing_new_columns(monkeypatch):
    path = db.local_ratios_path("us", 2026)
    path.parent.mkdir(parents=True)
    pd.DataFrame([legacy_row()])[LEGACY].to_parquet(path, index=False)
    db.save_ratios(pd.DataFrame([snapshot(monkeypatch, INFO, day=date(2026, 12, 31))]), "us")
    # 10종목마다 다시 저장된다 — 섞인 파일을 다시 읽고 합쳐도 같아야 한다
    db.save_ratios(pd.DataFrame([snapshot(monkeypatch, INFO, "KO", date(2026, 12, 31))]), "us")
    saved = db.load_ratios_year("us", 2026)
    assert list(saved.columns) == LEGACY + ADDED
    old = saved.set_index("Ticker").loc["AAPL"]
    assert old["PE"] == 10.0 and old["Name"] == "Old" and old[ADDED].isna().all()
    assert added_types(path) == TYPES


def test_uploaded_2027_slot_accepts_the_new_year_first_row(monkeypatch):
    """1월 1일 수집 — 가격은 전해 마지막 거래일이지만 행은 SnapDate 의 연도 파일로 간다."""
    path = put_slot()
    row = snapshot(monkeypatch, INFO | {"regularMarketTime": 1798750800})
    assert db.save_ratios(pd.DataFrame([row]), "us") == [2027]
    saved = db.load_ratios_year("us", 2027)
    assert list(saved.columns) == LEGACY + ADDED and len(saved) == 1
    assert (saved.at[0, "SnapDate"], saved.at[0, "SnapPriceDate"]) == (date(2027, 1, 1), date(2026, 12, 31))
    assert {c: saved.at[0, c] for c in ADDED} == {c: row[c] for c in ADDED}
    assert added_types(path) == TYPES


def test_uploaded_2027_slot_with_a_legacy_row_keeps_it(monkeypatch):
    path = put_slot()
    schema = pq.read_schema(path)
    pq.write_table(pa.Table.from_pylist([legacy_row(day=date(2027, 1, 1))], schema=schema), path)
    db.save_ratios(pd.DataFrame([snapshot(monkeypatch, INFO)]), "us")
    saved = db.load_ratios_year("us", 2027).set_index("Ticker")
    assert saved.at["AAPL", "PE"] == 10.0 and saved.at["AAPL", "Name"] == "Old"
    assert saved.loc["AAPL", ADDED].isna().all() and saved.loc["ORLY", ADDED].notna().all()


def test_first_save_with_every_new_value_missing_then_normal_values(monkeypatch):
    """전부 결측인 열은 파일에서 null 형이 된다 — 다음 저장에서 날짜·글자 형으로 바뀌어야 한다."""
    path = put_slot()
    bare = {"longName": "Bare", "trailingPE": 12.5}
    db.save_ratios(pd.DataFrame([snapshot(monkeypatch, bare, "BARE")]), "us")
    assert set(added_types(path)) == {"null"}
    assert db.load_ratios_year("us", 2027).at[0, "PE"] == 12.5
    db.save_ratios(pd.DataFrame([snapshot(monkeypatch, INFO)]), "us")
    saved = db.load_ratios_year("us", 2027).set_index("Ticker")
    assert added_types(path) == TYPES
    assert saved.at["BARE", "PE"] == 12.5 and saved.loc["BARE", ADDED].isna().all()
    assert saved.at["ORLY", "NextFiscalYearEnd"] == date(2026, 12, 31)


def test_empty_rerun_on_the_same_day_does_not_erase_values(monkeypatch):
    put_slot()
    first = snapshot(monkeypatch, INFO)
    db.save_ratios(pd.DataFrame([first]), "us")
    with pytest.raises(db.FinancialsStateError, match="financials_collection_empty"):
        db.save_ratios(pd.DataFrame([snapshot(monkeypatch, {})]), "us")
    saved = db.load_ratios_year("us", 2027)
    assert len(saved) == 1 and {c: saved.at[0, c] for c in ADDED} == {c: first[c] for c in ADDED}


def utc(*day):
    return int(datetime(*day, tzinfo=timezone.utc).timestamp())


@pytest.mark.parametrize("field,column,raw,expected", [
    ("regularMarketPrice", "SnapPrice", 0, None), ("regularMarketPrice", "SnapPrice", -1.5, None),
    ("forwardEps", "ForwardEPS", -1.75, -1.75), ("epsCurrentYear", "EPSCurrentYear", 0, 0.0),
    ("currency", "PriceCurrency", "GBp", "GBp"), ("currency", "PriceCurrency", "N/A", None),
    ("financialCurrency", "FinancialCurrency", "NaN", None), ("currency", "PriceCurrency", "원화유", None),
    ("lastSplitFactor", "LastSplitFactor", "1:20", "1:20"), ("lastSplitFactor", "LastSplitFactor", "1.5:1", "1.5:1"),
    ("lastSplitFactor", "LastSplitFactor", "0:0", None), ("lastSplitFactor", "LastSplitFactor", "1:0.0", None),
    ("lastSplitFactor", "LastSplitFactor", "garbage", None), ("lastSplitFactor", "LastSplitFactor", "-2:1", None),
    ("lastSplitFactor", "LastSplitFactor", "\ud800", None),
    ("lastSplitDate", "LastSplitDate", utc(1980, 1, 1), date(1980, 1, 1)),
    ("lastSplitDate", "LastSplitDate", utc(1979, 12, 31), None),
    ("nextFiscalYearEnd", "NextFiscalYearEnd", utc(2030, 1, 1), date(2030, 1, 1)),
    ("nextFiscalYearEnd", "NextFiscalYearEnd", utc(2030, 1, 2), None),
    ("nextFiscalYearEnd", "NextFiscalYearEnd", 253402300799, None),
    ("regularMarketTime", "SnapPriceDate", utc(2027, 1, 2), date(2027, 1, 2)),
    ("regularMarketTime", "SnapPriceDate", utc(2027, 1, 3), None),
])
def test_value_limits(monkeypatch, field, column, raw, expected):
    assert snapshot(monkeypatch, INFO | {field: raw})[column] == expected


def test_broken_values_beside_a_normal_ticker_keep_the_old_columns(monkeypatch):
    put_slot()
    broken = {"longName": "Broken", "trailingPE": 9.0, "regularMarketPrice": True, "regularMarketTime": 253402300799,
              "currency": "\ud800", "financialCurrency": "N/A", "forwardEps": True, "epsCurrentYear": "Infinity",
              "lastFiscalYearEnd": 10 ** 400, "nextFiscalYearEnd": -10 ** 12, "mostRecentQuarter": "x",
              "lastSplitDate": [], "lastSplitFactor": "\ud800:1"}
    db.save_ratios(pd.DataFrame([snapshot(monkeypatch, broken, "BAD"), snapshot(monkeypatch, INFO)]), "us")
    saved = db.load_ratios_year("us", 2027).set_index("Ticker")
    assert saved.loc["BAD", ADDED].isna().all() and saved.at["BAD", "PE"] == 9.0
    assert saved.loc["ORLY", ADDED].notna().all() and saved.at["ORLY", "EPS"] == 3.26


def test_new_slot_files_declare_the_new_types(tmp_path):
    path = next(p for p in maker.write(tmp_path, [2031]) if p.name == "us_ratios_2031.parquet")
    assert added_types(path) == TYPES


def test_text_in_a_new_number_column_is_still_rejected():
    with pytest.raises(db.FinancialsStateError, match="financials_value_invalid"):
        db._validated_frame(pd.DataFrame([legacy_row() | {"SnapPrice": "90.84"}]), "ratios", 2026)
