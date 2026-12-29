"""US 비율 스냅숏의 PER·PEG 재료 열 (2026-12-30).

가격·선행 EPS·통화·분할·결산일은 이미 받는 야후 info 응답에 들어 있다(추가 요청 0).
값이 비거나 이상해도 수집은 계속돼야 하고, 옛 파일은 그대로 읽히고 합쳐져야 한다.
"""
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pyarrow.parquet as pq
import pytest

from data import financials_collector as fc, financials_db as db

ROOT = Path(__file__).resolve().parents[1]
LEGACY = ["Ticker", "SnapDate", "Name", "Sector", "Industry", "MarketCap", "SharesOutstanding",
          "PE", "ForwardPE", "PB", "PS", "ROE", "ROA", "DebtToEquity", "Beta",
          "HeldPctInstitutions", "DividendYield", "EPS", "ProfitMargin", "OperatingMargin",
          "RevenueGrowth", "EarningsGrowth", "CurrentRatio"]
ADDED = ["SnapPrice", "SnapPriceDate", "PriceCurrency", "FinancialCurrency", "ForwardEPS",
         "EPSCurrentYear", "LastFiscalYearEnd", "NextFiscalYearEnd", "MostRecentQuarter",
         "LastSplitDate", "LastSplitFactor"]
# 2026-12-30 야후 실측(ORLY) 그대로
INFO = {"longName": "O'Reilly", "regularMarketPrice": 90.84, "regularMarketTime": 1798578001,
        "currency": "USD", "financialCurrency": "USD", "forwardEps": 3.66609, "epsCurrentYear": 3.31366,
        "trailingEps": 3.26, "lastFiscalYearEnd": 1767139200, "nextFiscalYearEnd": 1798675200,
        "mostRecentQuarter": 1790726400, "lastSplitDate": 1749513600, "lastSplitFactor": "15:1"}


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_LOCAL_ROOT", tmp_path / "db")


def snapshot(monkeypatch, info, ticker="ORLY", day=date(2027, 1, 1)):
    monkeypatch.setitem(sys.modules, "yfinance",
                        SimpleNamespace(Ticker=lambda _: SimpleNamespace(info=info)))
    return fc._fetch_ratios_snapshot(ticker, day)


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
    if bad != "Infinity":   # 통화 자리에 온 글자는 글자로 둔다
        assert [odd[c] for c in dates_and_text] == [None] * len(dates_and_text)
    good = snapshot(monkeypatch, INFO)
    db.save_ratios(pd.DataFrame([odd, good]), "us")
    saved = db.load_ratios_year("us", 2027).set_index("Ticker")
    assert saved.at["ORLY", "SnapPriceDate"] == date(2026, 12, 29)
    assert pd.isna(saved.at["ODD", "SnapPriceDate"])


def test_empty_response_saves_a_row_with_missing_values(monkeypatch):
    db.save_ratios(pd.DataFrame([snapshot(monkeypatch, {})]), "us")
    saved = db.load_ratios_year("us", 2027)
    assert len(saved) == 1 and saved[ADDED].isna().all().all()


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
    types = {f.name: str(f.type) for f in pq.read_schema(path)}
    assert [types[c] for c in ADDED] == ["double", "date32[day]", "string", "string", "double", "double",
                                         "date32[day]", "date32[day]", "date32[day]", "date32[day]", "string"]


def test_slot_uploaded_before_the_new_columns_accepts_the_first_row(monkeypatch):
    slot = ROOT / "financials_placeholders/us/ratios/us_ratios_2027.parquet"
    assert pq.read_schema(slot).names == LEGACY
    path = db.local_ratios_path("us", 2027)
    path.parent.mkdir(parents=True)
    path.write_bytes(slot.read_bytes())
    db.save_ratios(pd.DataFrame([snapshot(monkeypatch, INFO)]), "us")
    assert db.load_ratios_year("us", 2027).at[0, "ForwardEPS"] == 3.66609


def test_text_in_a_new_number_column_is_still_rejected():
    with pytest.raises(db.FinancialsStateError, match="financials_value_invalid"):
        db._validated_frame(pd.DataFrame([legacy_row() | {"SnapPrice": "90.84"}]), "ratios", 2026)
