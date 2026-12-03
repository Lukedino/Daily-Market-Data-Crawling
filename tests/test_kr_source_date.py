"""고정 FDR 응답과 원천일자의 결합, 후보 가격/nullable 경계를 합성 검사한다."""
from datetime import date
import io
import json
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

from data import kr_collector as kc
from data import kr_db


def snapshot(day="2026-09-18"):
    frame = pd.DataFrame({"Code": ["005930", "247540", "000001"],
        "Name": ["SYNTHETIC1", "SYNTHETIC2", "SYNTHETIC3"], "MarketId": ["STK", "KSQ", "KNX"],
        "Open": [10., 20., 30.], "High": [11., 21., 31.], "Low": [9., 19., 29.],
        "Close": [10., 20., 30.], "Volume": [100, 200, 300], "Marcap": [1000, 2000, 3000],
        "Stocks": [100, 100, 100], "Date": pd.to_datetime([day] * 3)})
    frame.attrs["krx_snapshot"] = {"version": 1, "provider": "fdr_krx_cache", "source_date": day}
    return frame


class Response:
    def __init__(self, body, status=200):
        self.body, self.status_code, self.closed = body, status, False
    def __enter__(self): return self
    def __exit__(self, *a): self.closed = True
    def iter_content(self, size):
        for i in range(0, len(self.body), size): yield self.body[i:i+size]


def source(frame=None, day="20260918"):
    frame = snapshot() if frame is None else frame
    responses = [Response(json.dumps({"result": {"output": [{"max_work_dt": day}]}}).encode()),
                 Response(frame.to_csv().encode())]
    calls = []
    def get(url, **kwargs):
        calls.append((url, kwargs))
        return responses[len(calls)-1]
    return get, calls, responses


def test_one_source_date_response_selects_the_same_csv_without_today_query():
    get, calls, responses = source()
    frame = kc.read_krx_snapshot(request_get=get)
    assert kc.snapshot_source_date(frame) == date(2026, 9, 18)
    assert len(calls) == 2 and calls[1][0].endswith("/2026-09-18.csv")
    assert all(call[1]["allow_redirects"] is False for call in calls)
    assert all(call[0].startswith("https://") for call in calls)  # 리다이렉트를 안 따르므로 http 면 301 로 실패
    assert all(response.closed for response in responses)


def test_redirect_has_its_own_failure_code():
    # 2026-10-29 KRX 가 http 를 301 로 옮겼는데 kr_source_failed 로만 보여 일시 장애와 구분되지 않았다.
    get, calls, responses = source()
    responses[0].status_code = 301
    with pytest.raises(kc.KrCollectionError) as caught:
        kc.read_krx_snapshot(request_get=get)
    assert caught.value.code == "kr_source_redirected"


def test_past_session_reads_that_days_file_without_date_query():
    get, calls, responses = source()
    def csv_only(url, **kwargs):
        calls.append((url, kwargs))
        return responses[1]
    frame = kc.read_krx_session(date(2026, 9, 18), request_get=csv_only)
    assert kc.snapshot_source_date(frame) == date(2026, 9, 18)
    assert len(calls) == 1 and calls[0][0].endswith("/2026-09-18.csv")


def test_closed_day_file_is_not_a_session():
    closed = snapshot()
    closed["Marcap"] = float("nan")
    get, calls, responses = source(closed)
    with pytest.raises(kc.KrCollectionError) as caught:
        kc.read_krx_session(date(2026, 9, 18), request_get=lambda url, **kwargs: responses[1])
    assert caught.value.code == "kr_snapshot_invalid"


def premarket(day="2026-09-18"):
    """원천 캐시가 장 전에 올리는 그날 파일 모양 — 가격 칸 '-', 시총·거래량 빈칸."""
    frame = snapshot(day)
    for column in ("Open", "High", "Low", "Volume", "Marcap"):
        frame[column] = float("nan")
    frame["Close"] = "-"
    return frame


def test_premarket_file_selected_for_today_is_a_typed_failure_not_a_save_crash(monkeypatch):
    # 2026-12-03: 마감 뒤 원천 갱신이 없어 23:00 에 장 전 파일을 받았다. 종목 수 게이트는 통과하고
    # 저장 단계에서 '-' 가 ArrowInvalid 로 터져 원인 코드 없이 끝났다 → 폴백 가능한 typed 오류여야 한다.
    get, calls, _ = source(premarket())
    raw = kc.read_krx_snapshot(request_get=get)        # CSV 왕복 그대로(문자열 '-' 포함) — 재무 경로용으론 통과
    assert len(calls) == 2 and raw["Close"].eq("-").all()
    monkeypatch.setattr(kc, "read_krx_snapshot", lambda: raw)
    with pytest.raises(kc.KrCollectionError) as caught:
        kc.collect_daily()
    assert caught.value.code == "kr_snapshot_invalid"


def test_stray_non_numeric_price_is_rejected_even_when_marcap_is_present(monkeypatch):
    frame = snapshot()
    frame["Close"] = frame["Close"].astype(object)
    frame.loc[0, "Close"] = "-"
    monkeypatch.setattr(kc, "read_krx_snapshot", lambda: frame)
    with pytest.raises(kc.KrCollectionError, match="kr_snapshot_invalid"):
        kc.collect_daily()


def test_premarket_file_is_not_a_past_session_either():
    _, _, responses = source(premarket())
    with pytest.raises(kc.KrCollectionError, match="kr_snapshot_invalid"):
        kc.read_krx_session(date(2026, 9, 18), request_get=lambda url, **kwargs: responses[1])


def _marcap_share(filled, total=100):
    frame = pd.concat([snapshot()] * (total // 3 + 1), ignore_index=True).iloc[:total].copy()
    frame["Code"] = [f"{i:06d}" for i in range(total)]
    frame["Marcap"] = [1000.0] * filled + [float("nan")] * (total - filled)
    frame.attrs = snapshot().attrs
    return frame


@pytest.mark.parametrize("filled, ok", [(89, False), (90, True), (91, True)])
def test_marcap_share_boundary_is_ninety_percent(monkeypatch, filled, ok):
    frame = _marcap_share(filled)
    monkeypatch.setattr(kc, "read_krx_snapshot", lambda: frame)
    if ok:
        assert len(kc.collect_daily()) == 100
    else:
        with pytest.raises(kc.KrCollectionError, match="kr_snapshot_invalid"):
            kc.collect_daily()


def test_save_failure_carries_a_public_code(monkeypatch, tmp_path):
    # 12-03 처럼 변환이 터져도 공개 로그에 원인 코드가 남아야 한다 — 메시지는 예외 종류명뿐.
    from data import execution_safety
    monkeypatch.setattr(kr_db, "_LOCAL_ROOT", tmp_path)
    frame = kc._normalized_snapshot(snapshot())
    frame["Close"] = frame["Close"].astype(object)
    frame.loc[0, "Close"] = "-"
    with pytest.raises(kr_db.KrStateError) as caught:
        kr_db.save_year(frame, 2026, allow_gap=True)
    assert caught.value.code == "kr_save_failed"
    assert caught.value.code in execution_safety._ERROR_CODES
    assert str(caught.value) == "marcap-2026 save failed: ArrowInvalid"
    assert not list(tmp_path.glob("*.parquet"))


def test_finished_session_with_missing_values_still_passes(monkeypatch):
    # 빈칸(NaN)은 숫자 변환 실패가 아니다 — 거래정지 종목 등. 시총 90% 기준만 적용한다.
    frame = snapshot()
    frame.loc[0, "Volume"] = float("nan")
    monkeypatch.setattr(kc, "read_krx_snapshot", lambda: frame)
    assert len(kc.collect_daily()) == 3


@pytest.mark.parametrize("day", ["20260999", "2026-09-18", None, 20260918, ""])
def test_unknown_source_date_never_fetches_csv_or_becomes_today(day):
    get, calls, responses = source(day=day)
    with pytest.raises(kc.KrCollectionError):
        kc.read_krx_snapshot(request_get=get)
    assert len(calls) == 1 and responses[0].closed


def test_csv_date_different_from_selected_snapshot_is_rejected():
    get, calls, _ = source(frame=snapshot("2026-09-17"))
    with pytest.raises(kc.KrCollectionError, match="source_date_unverified"):
        kc.read_krx_snapshot(request_get=get)
    assert len(calls) == 2


def test_source_version_change_is_not_silently_accepted(monkeypatch):
    monkeypatch.setattr(kc, "version", lambda *a: "0.0.0")
    with pytest.raises(kc.KrCollectionError, match="fdr_version_unverified"):
        kc.read_krx_snapshot(request_get=lambda *a, **k: pytest.fail("no network"))


@pytest.mark.parametrize("day", ["2026-09-18", "2026-01-02", "2025-12-30"])
def test_daily_uses_source_session_even_on_holiday_or_timezone_boundary(monkeypatch, day):
    calls = []
    monkeypatch.setattr(kc, "read_krx_snapshot", lambda: calls.append(1) or snapshot(day))
    frame = kc.collect_daily()
    assert calls == [1] and set(frame["Market"]) == {"KOSPI", "KOSDAQ", "KONEX"}
    assert set(frame["Date"].dt.date) == {date.fromisoformat(day)}
    assert kc.snapshot_source_date(frame) == date.fromisoformat(day)
    kc.validate_price_basis(frame)


def test_unknown_or_adjusted_kr_candidates_cannot_be_saved_as_verified_fdr():
    frame = snapshot()
    frame.attrs = {}
    with pytest.raises(kc.KrCollectionError, match="source_date_unverified"):
        kc.validate_price_basis(frame)
    frame.attrs["kr_price_basis"] = {"provider": "yfinance", "auto_adjust": True}
    with pytest.raises(kc.KrCollectionError, match="price_basis_unverified"):
        kc.validate_price_basis(frame)


def test_yahoo_single_multiindex_candidate_retains_null_meta_and_is_held(monkeypatch):
    raw = pd.DataFrame({("Open", "005930.KS"): [10.], ("High", "005930.KS"): [11.],
        ("Low", "005930.KS"): [9.], ("Close", "005930.KS"): [10.],
        ("Volume", "005930.KS"): [100.]}, index=pd.DatetimeIndex(["2026-09-18"], name="Date"))
    monkeypatch.setitem(sys.modules, "yfinance", SimpleNamespace(download=lambda *a, **k: raw))
    monkeypatch.setattr(kc.time, "sleep", lambda *a: None)
    result = kc.collect_daily_fallback({"005930": {"Name": "SYNTHETIC", "Market": "KOSPI"}}, date(2026, 9, 18))
    assert len(result) == 1 and result.Stocks.isna().all() and result.Rank.isna().all()
    assert str(result.Stocks.dtype) == str(result.Rank.dtype) == "Int64"
    with pytest.raises(kc.KrCollectionError, match="price_basis_unverified"):
        kc.validate_price_basis(result)
    # 순수 소비/저장 형식만 검사한다. 후보를 운영 DB에 게시하지 않는다.
    buffer = io.BytesIO()
    result.to_parquet(buffer, index=False)
    restored = pd.read_parquet(io.BytesIO(buffer.getvalue()))
    assert restored.Stocks.isna().all() and restored.Rank.isna().all()
    assert restored.dropna(subset=["Marcap", "Stocks"]).empty
    assert pd.to_numeric(restored.Stocks).dropna().empty


def test_nullable_new_row_does_not_rewrite_prior_zero_or_valid_metadata(tmp_path, monkeypatch):
    monkeypatch.setattr(kr_db, "local_path", lambda year: tmp_path / f"marcap-{year}.parquet")
    prior = kc._normalize_schema(snapshot().assign(Stocks=[100, 0, 100], Rank=[1, 0, 1]))
    kr_db.append_rows(prior)
    incoming = prior.iloc[:1].copy()
    incoming["Date"] = pd.Timestamp("2026-09-21")
    incoming["Stocks"] = pd.Series([pd.NA], dtype="Int64")
    incoming["Rank"] = pd.Series([pd.NA], dtype="Int64")
    incoming["Marcap"] = float("nan")
    kr_db.append_rows(incoming, ohlc_only=True)
    restored = kr_db.load_year(2026, strict=True)
    assert restored.loc[restored.Code == "247540", "Stocks"].iloc[0] == 0
    assert pd.isna(restored.loc[restored.Date == pd.Timestamp("2026-09-21"), "Stocks"].iloc[0])


# DM-12 하류 계약 — KIS(kr_eod_data)·Mr.Market(step3a·step4·step6)·ML(historical_builder 등)은
# marcap-YYYY.parquet 을 평범한 pd.read_parquet 로 읽고 Date·Code·OHLCV·Marcap 만 쓴다
# (2026-11-10 정적 확인, Stocks·Rank 소비처 0). 그 열들은 Marcap 결측 폴백 행이 섞여도
# numpy 형식으로 남아야 하고(astype(float).values·np.mean 등), pd.NA 를 담는 nullable
# 형식은 Stocks·Rank 뿐이어야 한다. 이 계약이 바뀌면 하류 감사를 다시 해야 한다.
_DOWNSTREAM_COLUMNS = ("Open", "High", "Low", "Close", "Volume", "Marcap")


def test_downstream_columns_stay_numpy_when_fallback_row_is_saved(tmp_path, monkeypatch):
    monkeypatch.setattr(kr_db, "local_path", lambda year: tmp_path / f"marcap-{year}.parquet")
    kr_db.append_rows(kc._normalize_schema(snapshot()))
    fallback = kc._normalize_schema(snapshot("2026-09-21").iloc[:1].copy())
    fallback["Marcap"] = float("nan")
    fallback["Stocks"] = pd.Series([pd.NA], dtype="Int64")
    fallback["Rank"] = pd.Series([pd.NA], dtype="Int64")
    kr_db.append_rows(fallback, ohlc_only=True)

    restored = pd.read_parquet(tmp_path / "marcap-2026.parquet")   # 하류와 같은 읽기
    assert len(restored) == 4 and restored["Marcap"].isna().sum() == 1
    for column in _DOWNSTREAM_COLUMNS:
        dtype = restored[column].dtype
        assert not pd.api.types.is_extension_array_dtype(dtype), column
        assert pd.api.types.is_numeric_dtype(dtype), column
        assert restored[column].astype(float).to_numpy().dtype == "float64"
    nullable = {c for c in restored.columns
                if pd.api.types.is_extension_array_dtype(restored[c].dtype)
                and not pd.api.types.is_string_dtype(restored[c].dtype)}
    assert nullable <= {"Stocks", "Rank"}
    assert restored["Stocks"].isna().sum() == 1   # 합성 스냅숏은 Rank 를 주지 않아 Rank 는 전부 결측
