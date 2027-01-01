"""새해 첫 저장 — yfinance 가 남긴 열 축 이름("Price")이 저장을 막지 않는다."""
import datetime as dt

import pandas as pd
import pytest

from data import ohlc_db


def _frame(days):
    rows = [dict(Ticker=f"T{i}-USD", Date=day, Open=1.5, High=2.5, Low=1.0, Close=2.0,
                 Volume=100 + i, Amount=200.0, ChangesRatio=0.5, MarketCap=float("nan"),
                 Dividends=0.0, Splits=1.0) for day in days for i in range(3)]
    frame = pd.DataFrame(rows)
    frame.columns.name = "Price"
    return frame


@pytest.mark.parametrize("market", ["crypto", "us"])
@pytest.mark.parametrize("slot", ["absent", "typed_empty"])
def test_first_save_of_year_with_named_columns(tmp_path, monkeypatch, market, slot):
    monkeypatch.setattr(ohlc_db, "_LOCAL_ROOT", tmp_path)
    days = [dt.date(2026, 12, 31), dt.date(2027, 1, 1)]
    source = _frame(days)
    if slot == "typed_empty":
        path = ohlc_db.local_path(market, 2027)
        path.parent.mkdir(parents=True, exist_ok=True)
        source.iloc[:0].to_parquet(path, index=False)

    assert ohlc_db.append_rows(source, market) == [2026, 2027]

    saved = ohlc_db.load_year(market, 2027, strict=True)
    assert set(saved["Date"]) == {days[1]}
    assert saved["Ticker"].nunique() == 3
    assert source.columns.name == "Price"  # 호출자의 프레임은 건드리지 않는다
