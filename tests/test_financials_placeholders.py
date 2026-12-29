"""새해 첫 월간 재무 — 사람이 올린 0행 연도 슬롯을 읽고, 첫 행을 저장할 수 있다."""
import logging
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from data import execution_safety, financials_db as db
from scripts import make_financials_placeholders as maker


@pytest.mark.parametrize("market,kind", maker.SLOTS)
def test_empty_slot_is_readable_and_accepts_the_first_row(tmp_path, market, kind):
    path = next(p for p in maker.write(tmp_path, [2027]) if p.name == f"{market}_{kind}_2027.parquet")
    empty = db._read_path(path, kind, 2027)
    assert empty.empty and list(empty.columns) == db._columns(kind)
    row = {"Ticker": "AAA", "SnapDate": date(2027, 1, 1)}
    if kind == "financials":
        row |= {"PeriodDate": date(2027, 3, 31), "Year": 2027, "Quarter": 1, "Revenue": 1.0}
    else:
        row |= {"Name": "Sample", "PE": 10.0}
    merged = db._merge(empty, pd.DataFrame([row]), kind, 2027)
    assert list(merged["Ticker"]) == ["AAA"]


@pytest.mark.parametrize("year", [2027, 2028, 2029, 2030])
@pytest.mark.parametrize("market,kind", maker.SLOTS)
def test_committed_slots_are_empty_and_readable(market, kind, year):
    root = Path(maker.__file__).resolve().parents[1] / "financials_placeholders"
    path = root / market / kind / f"{market}_{kind}_{year}.parquet"
    empty = db._read_path(path, kind, year)
    # Drive 에 이미 올린 슬롯과 같은 파일이다. 뒤에 붙은 열(2026-12-30)은 첫 저장 때 생긴다.
    expected = db._columns(kind)
    if kind == "ratios":
        expected = expected[:expected.index("CurrentRatio") + 1]
    assert empty.empty and list(empty.columns) == expected


def test_failed_market_is_printed_in_the_public_log():
    record = logging.LogRecord("main", logging.ERROR, "main.py", 1, "market_failed", (), None)
    record.failure_code, record.public_metrics = "universe_unverified", {"failed_market": "kr"}
    text = execution_safety.PublicFormatter().format(record)
    assert text.endswith("market_failed code=universe_unverified failed_market=kr")
