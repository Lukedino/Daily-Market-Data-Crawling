"""공개 시장 스냅숏(PA 아침 브리핑 숫자 줄) — 오프라인 테스트.

이 저장소는 public 이다. 스냅숏은 고정 지수·ETF·환율·원자재·크립토 대표 목록만 담고,
보유·관심 종목(Drive Portfolio·LUKE_PICKS)에는 닿지 않는다 — 아래 정적 테스트가 강제한다.
"""
import ast
import json
import math
import re
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from scripts import market_snapshot as ms

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "market_snapshot.py"
WORKFLOW = ROOT / ".github" / "workflows" / "market-snapshot.yml"
REQUIREMENTS = ROOT / "requirements-market-snapshot.txt"

# PA 저장소 packages/schemas/src/market-snapshot.ts 의 MARKET_KEYS 와 같은 순서(두 저장소 테스트가 각자 고정)
EXPECTED = [
    ("SPX", "^GSPC"), ("COMP", "^IXIC"), ("DJI", "^DJI"), ("RUT", "^RUT"), ("RSP", "RSP"),
    ("VIX", "^VIX"), ("US10Y", "^TNX"), ("DXY", "DX-Y.NYB"),
    ("XLK", "XLK"), ("XLF", "XLF"), ("XLE", "XLE"), ("XLV", "XLV"), ("XLI", "XLI"), ("XLC", "XLC"),
    ("XLRE", "XLRE"), ("XLU", "XLU"), ("XLP", "XLP"), ("XLB", "XLB"), ("XLY", "XLY"),
    ("KOSPI", "^KS11"), ("KOSDAQ", "^KQ11"), ("USDKRW", "KRW=X"),
    ("GOLD", "GC=F"), ("WTI", "CL=F"), ("BTC", "BTC-USD"), ("ETH", "ETH-USD"),
]
NOW = datetime(2026, 11, 24, 21, 16, 0, tzinfo=timezone.utc)


def test_instrument_list_is_the_fixed_public_allowlist():
    assert [(i.key, i.symbol) for i in ms.INSTRUMENTS] == EXPECTED


def test_instrument_from_closes_uses_last_two_sessions():
    rows = [(date(2026, 11, 20), 100.0), (date(2026, 11, 21), 101.0), (date(2026, 11, 24), 101.505)]
    got = ms.instrument_from_closes("SPX", rows)
    assert got == {"key": "SPX", "sessionDate": "2026-11-24", "close": 101.505, "changePct": 0.5}


@pytest.mark.parametrize("rows", [
    [],
    [(date(2026, 11, 24), 100.0)],
    [(date(2026, 11, 21), 0.0), (date(2026, 11, 24), 100.0)],
    [(date(2026, 11, 21), 100.0), (date(2026, 11, 24), float("nan"))],
    [(date(2026, 11, 21), 100.0), (date(2026, 11, 24), -3.0)],
])
def test_instrument_from_closes_missing_values(rows):
    assert ms.instrument_from_closes("VIX", rows) == {"key": "VIX", "sessionDate": None, "close": None, "changePct": None}


def test_instrument_from_closes_skips_nan_rows_before_taking_last_two():
    rows = [(date(2026, 11, 20), 50.0), (date(2026, 11, 21), float("nan")), (date(2026, 11, 24), 55.0)]
    assert ms.instrument_from_closes("BTC", rows)["changePct"] == 10.0


def test_kimchi_from_state_takes_latest_entry_in_utc():
    state = {"history": [
        {"time": "2026-11-24T08:29:53.367136+09:00", "usdt_kimp": 2.024, "gold_kimp": 1.0346, "usd_krw": 1331.2},
        {"time": "2026-11-24T17:24:40.300207+09:00", "usdt_kimp": 1.8491, "gold_kimp": 0.6086, "usd_krw": 1330.4},
    ]}
    assert ms.kimchi_from_state(state) == {"usdtPct": 1.85, "goldPct": 0.61, "observedAt": "2026-11-24T08:24:40Z"}


@pytest.mark.parametrize("state", [
    None, {}, {"history": []}, {"history": "x"},
    {"history": [{"time": "bad", "usdt_kimp": 1, "gold_kimp": 1}]},
    {"history": [{"time": "2026-11-24T08:29:53+09:00", "usdt_kimp": "1", "gold_kimp": 1}]},
    {"history": [{"time": "2026-11-24T08:29:53+09:00", "usdt_kimp": 99, "gold_kimp": 1}]},
    {"history": [{"time": "2026-11-24T08:29:53", "usdt_kimp": 1, "gold_kimp": 1}]},
])
def test_kimchi_from_state_rejects_bad_shapes(state):
    assert ms.kimchi_from_state(state) is None


def test_build_snapshot_keeps_going_when_one_symbol_fails():
    def fetch_closes(symbols):
        out = {s: [(date(2026, 11, 21), 10.0), (date(2026, 11, 24), 11.0)] for s in symbols}
        del out["^VIX"]
        return out

    snap = ms.build_snapshot(fetch_closes, lambda: {"history": []}, NOW)
    assert snap["v"] == 1
    assert snap["generatedAt"] == "2026-11-24T21:16:00Z"
    assert [i["key"] for i in snap["instruments"]] == [k for k, _ in EXPECTED]
    vix = next(i for i in snap["instruments"] if i["key"] == "VIX")
    assert vix["close"] is None and vix["changePct"] is None
    assert next(i for i in snap["instruments"] if i["key"] == "SPX")["changePct"] == 10.0
    assert snap["kimchi"] is None
    assert len(json.dumps(snap).encode("utf-8")) <= ms.MAX_BYTES


def test_build_snapshot_survives_total_fetch_failure():
    def boom(_symbols):
        raise RuntimeError("yahoo down")

    def state_boom():
        raise OSError("no network")

    snap = ms.build_snapshot(boom, state_boom, NOW)
    assert all(i["close"] is None for i in snap["instruments"])
    assert snap["kimchi"] is None


# ── KR 지수 보조 원천(야후 지연 보완, 2026-12-08) ──────────────────────────────

D = date


def test_kr_fallback_appends_newer_sessions_only():
    primary = [(D(2026, 12, 3), 5518.27), (D(2026, 12, 4), 5241.55)]
    extra = [(D(2026, 12, 3), 5518.27), (D(2026, 12, 4), 5241.55), (D(2026, 12, 7), 5223.94)]
    merged, used = ms.merge_kr_fallback(primary, extra)
    assert used is True
    assert merged == primary + [(D(2026, 12, 7), 5223.94)]
    assert ms.instrument_from_closes("KOSPI", merged)["sessionDate"] == "2026-12-07"


def test_kr_fallback_never_overrides_primary_values():
    primary = [(D(2026, 12, 3), 100.0), (D(2026, 12, 4), 101.0)]
    extra = [(D(2026, 12, 4), 101.02)]  # 같은 날은 1순위 값 유지, 새 날짜 없음
    assert ms.merge_kr_fallback(primary, extra) == (primary, False)


def test_kr_fallback_rejected_when_overlap_disagrees():
    primary = [(D(2026, 12, 3), 100.0), (D(2026, 12, 4), 101.0)]
    extra = [(D(2026, 12, 4), 103.0), (D(2026, 12, 7), 104.0)]  # 겹치는 날 2% 차이 → 기준 불일치
    assert ms.merge_kr_fallback(primary, extra) == (primary, False)


@pytest.mark.parametrize("anchor,ok", [(100.2, True), (99.8, True), (100.201, False), (99.799, False)])
def test_kr_fallback_tolerance_boundary(anchor, ok):
    primary = [(D(2026, 12, 4), 100.0)]
    extra = [(D(2026, 12, 4), anchor), (D(2026, 12, 7), 101.0)]
    assert ms.merge_kr_fallback(primary, extra)[1] is ok


def test_fetch_kr_index_fdr_isolates_symbol_failures(monkeypatch, capsys):
    pd = pytest.importorskip("pandas")
    import sys
    import types

    def reader(symbol, _start):
        if symbol == "KQ11":
            raise ConnectionError("x")
        return pd.DataFrame({"Close": [1.0, 2.0]}, index=pd.to_datetime(["2026-12-04", "2026-12-07"]))

    monkeypatch.setitem(sys.modules, "FinanceDataReader", types.SimpleNamespace(DataReader=reader))
    got = ms.fetch_kr_index_fdr(["^KS11", "^KQ11"])
    assert got == {"^KS11": [(D(2026, 12, 4), 1.0), (D(2026, 12, 7), 2.0)]}
    assert "kr fallback symbol unavailable (ConnectionError)" in capsys.readouterr().out


def test_kr_fallback_needs_an_agreeing_overlap_day():
    primary = [(D(2026, 12, 3), 100.0), (D(2026, 12, 4), 101.0)]
    extra = [(D(2026, 12, 7), 104.0)]  # 겹치는 날이 없으면 기준을 입증 못 함
    assert ms.merge_kr_fallback(primary, extra) == (primary, False)


def test_kr_fallback_skips_unusable_values():
    primary = [(D(2026, 12, 3), 100.0), (D(2026, 12, 4), float("nan"))]
    extra = [(D(2026, 12, 3), 100.0), (D(2026, 12, 4), 101.0), (D(2026, 12, 7), float("nan"))]
    merged, used = ms.merge_kr_fallback(primary, extra)
    assert used is True and merged[-1] == (D(2026, 12, 4), 101.0)


def test_kr_fallback_ignores_today_kst_partial_bar():
    primary = [(D(2026, 12, 4), 101.0)]
    extra = [(D(2026, 12, 4), 101.0), (D(2026, 12, 7), 102.0), (D(2026, 12, 8), 99.0)]
    merged, used = ms.merge_kr_fallback(primary, extra, before=D(2026, 12, 8))
    assert used is True and merged[-1] == (D(2026, 12, 7), 102.0)


def test_build_snapshot_kr_fallback_cutoff_is_kst_date(capsys):
    # 2026-12-08 01:00 UTC = 10:00 KST(장중) → 12-08 봉은 쓰지 않는다
    now = datetime(2026, 12, 8, 1, 0, tzinfo=timezone.utc)

    def fetch_closes(symbols):
        return {s: [(D(2026, 12, 3), 10.0), (D(2026, 12, 4), 11.0)] for s in symbols}

    def fetch_kr(symbols):
        return {s: [(D(2026, 12, 4), 11.0), (D(2026, 12, 8), 9.0)] for s in symbols}

    snap = ms.build_snapshot(fetch_closes, lambda: None, now, fetch_kr_fallback=fetch_kr)
    assert next(i for i in snap["instruments"] if i["key"] == "KOSPI")["sessionDate"] == "2026-12-04"
    assert "kr_fallback=0" in capsys.readouterr().out


def test_build_snapshot_uses_kr_fallback_only_for_kr_indexes(capsys):
    def fetch_closes(symbols):
        return {s: [(D(2026, 12, 3), 10.0), (D(2026, 12, 4), 11.0)] for s in symbols}

    def fetch_kr(symbols):
        assert symbols == ["^KS11", "^KQ11"]
        return {s: [(D(2026, 12, 4), 11.0), (D(2026, 12, 7), 11.11)] for s in symbols}

    now = datetime(2026, 12, 7, 21, 15, tzinfo=timezone.utc)  # 12-08 06:15 KST(브리핑 스냅숏 슬롯)
    snap = ms.build_snapshot(fetch_closes, lambda: None, now, fetch_kr_fallback=fetch_kr)
    by = {i["key"]: i for i in snap["instruments"]}
    assert by["KOSPI"]["sessionDate"] == "2026-12-07" and by["KOSPI"]["changePct"] == 1.0
    assert by["KOSDAQ"]["sessionDate"] == "2026-12-07"
    assert by["SPX"]["sessionDate"] == "2026-12-04"
    assert set(snap) == {"v", "generatedAt", "instruments", "kimchi"}  # PA 스키마(strict) 계약 그대로
    assert "market_snapshot: kr_fallback=2" in capsys.readouterr().out


def test_build_snapshot_survives_kr_fallback_failure(capsys):
    def fetch_closes(symbols):
        return {s: [(D(2026, 12, 3), 10.0), (D(2026, 12, 4), 11.0)] for s in symbols}

    def boom(_symbols):
        raise RuntimeError("fdr down")

    snap = ms.build_snapshot(fetch_closes, lambda: None, NOW, fetch_kr_fallback=boom)
    assert next(i for i in snap["instruments"] if i["key"] == "KOSPI")["sessionDate"] == "2026-12-04"
    out = capsys.readouterr().out
    assert "kr fallback unavailable (RuntimeError)" in out and "fdr down" not in out


def test_build_snapshot_without_fallback_keeps_contract_shape():
    snap = ms.build_snapshot(lambda s: {}, lambda: None, NOW)
    assert set(snap) == {"v", "generatedAt", "instruments", "kimchi"}


def test_closes_from_frame_reads_close_column_per_symbol():
    pd = pytest.importorskip("pandas")
    idx = pd.to_datetime(["2026-11-21", "2026-11-24"])
    cols = pd.MultiIndex.from_tuples([("^GSPC", "Close"), ("^GSPC", "Open"), ("BTC-USD", "Close")])
    frame = pd.DataFrame([[1.0, 0.5, 2.0], [1.1, 0.6, float("nan")]], index=idx, columns=cols)
    got = ms.closes_from_frame(frame, ["^GSPC", "BTC-USD", "^VIX"])
    assert got["^GSPC"] == [(date(2026, 11, 21), 1.0), (date(2026, 11, 24), 1.1)]
    assert len(got["BTC-USD"]) == 2 and math.isnan(got["BTC-USD"][1][1])
    assert "^VIX" not in got


def test_write_snapshot_writes_json(tmp_path):
    out = tmp_path / "snapshot.json"
    ms.write_snapshot({"v": 1, "generatedAt": "x", "instruments": [], "kimchi": None}, out)
    assert json.loads(out.read_text(encoding="utf-8"))["v"] == 1


# ── 정적 개인정보 검사 ────────────────────────────────────────────────────────

def test_script_imports_nothing_that_can_reach_private_data():
    tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(a.name.split(".")[0] for a in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.add((node.module or "").split(".")[0])
    assert names <= {"__future__", "argparse", "dataclasses", "datetime", "json", "math", "pathlib", "sys", "typing", "requests", "yfinance", "FinanceDataReader"}, names


def test_script_has_no_private_source_markers():
    src = SCRIPT.read_text(encoding="utf-8")
    for marker in ("GDRIVE", "PICKS", "Portfolio", "environ", "getenv", "secrets", "drive", "gspread"):
        assert marker.lower() not in src.lower(), marker


def test_script_ticker_like_strings_are_only_the_allowlist():
    tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
    allowed = {s for _, s in EXPECTED} | {k for k, _ in EXPECTED}
    ticker = re.compile(r"^(\^[A-Z0-9]{2,6}|[A-Z]{2,6}(-USD|=X|=F|\.NYB)?)$")
    found = {n.value for n in ast.walk(tree) if isinstance(n, ast.Constant) and isinstance(n.value, str) and ticker.match(n.value)}
    # 티커 모양이지만 종목이 아닌 상수(열 이름·HTTP 메서드 등)만 예외로 둔다
    assert found - allowed <= {"Close", "GET"}, found - allowed


def test_workflow_uses_no_secrets_and_read_only_permissions():
    text = WORKFLOW.read_text(encoding="utf-8")
    assert "secrets." not in text
    assert re.search(r"^permissions:\n  contents: read\n(?!  )", text, re.M)
    assert "id-token" not in text and "write" not in text.replace("write_snapshot", "")
    assert "daily-market-drive-writer" not in text
    assert re.search(r"^on:\n  workflow_dispatch:", text, re.M) and "schedule:" not in text
    assert "name: market-snapshot\n" in text and "path: snapshot.json" in text
    assert "requirements-market-snapshot.txt" in text and "requirements.txt" not in text.replace("requirements-market-snapshot.txt", "")


def test_requirements_are_pinned_and_ascii():
    raw = REQUIREMENTS.read_bytes()
    raw.decode("ascii")
    lines = [l for l in raw.decode().splitlines() if l and not l.startswith("#")]
    assert lines and all(re.match(r"^[A-Za-z0-9_.-]+==[0-9][0-9A-Za-z.]*$", l) for l in lines), lines
    assert not any(l.split("==")[0].lower().startswith(("google", "gspread", "pydrive")) for l in lines)


# ── 200일선 신호등(2026-12-29) ─────────────────────────────────────────────

TNOW = datetime(2026, 12, 28, 21, 16, 0, tzinfo=timezone.utc)


def series(closes, end=date(2026, 12, 28), step=1):
    from datetime import timedelta
    return [(end - timedelta(days=step * (len(closes) - 1 - i)), float(c)) for i, c in enumerate(closes)]


def test_trend_counts_days_since_recovery():
    got = ms.trend_from_closes("SPX", series([100] * 300 + [90] * 10 + [120, 121]), TNOW)
    assert got["sessionDate"] == "2026-12-28"
    assert (got["above"], got["streak"], got["priorStreak"], got["rising"]) == (True, 2, 10, False)
    average = (100 * 188 + 90 * 10 + 120 + 121) / 200
    assert got["distPct"] == round((121 / average - 1) * 100, 2)


def test_trend_below_and_unknown_prior():
    got = ms.trend_from_closes("SPX", series([500 - i for i in range(260)]), TNOW)
    assert (got["above"], got["streak"], got["priorStreak"], got["rising"]) == (False, 61, 0, False)
    assert got["distPct"] < 0


def test_trend_equal_close_counts_as_above():
    assert ms.trend_from_closes("SPX", series([100] * 230), TNOW)["above"] is True


@pytest.mark.parametrize("key,now,last", [
    ("SPX", datetime(2026, 12, 28, 20, 59, tzinfo=timezone.utc), "2026-12-27"),
    ("SPX", datetime(2026, 12, 28, 21, 0, tzinfo=timezone.utc), "2026-12-28"),
    ("KOSPI", datetime(2026, 12, 28, 6, 59, tzinfo=timezone.utc), "2026-12-27"),
    ("KOSPI", datetime(2026, 12, 28, 7, 0, tzinfo=timezone.utc), "2026-12-28"),
    ("BTC", datetime(2026, 12, 28, 23, 59, tzinfo=timezone.utc), "2026-12-27"),
    ("BTC", datetime(2026, 12, 29, 0, 0, tzinfo=timezone.utc), "2026-12-28"),
])
def test_trend_uses_completed_bars_only(key, now, last):
    assert ms.trend_from_closes(key, series([100] * 260), now)["sessionDate"] == last


def test_trend_needs_enough_dense_bars():
    assert ms.trend_from_closes("SPX", series([100] * 219), TNOW) is None
    assert ms.trend_from_closes("SPX", series([100] * 220), TNOW) is not None
    assert ms.trend_from_closes("SPX", series([100] * 260, step=2), TNOW) is None
    assert ms.trend_from_closes("SPX", [], TNOW) is None


def test_snapshot_trends_are_isolated_and_use_kr_fallback():
    def closes(symbols):
        return {s: [(date(2026, 12, 24), 10.0), (date(2026, 12, 28), 11.0)] for s in symbols}

    asked = []

    def history(symbols):
        asked.extend(symbols)
        out = {s: series([100] * 260) for s in symbols}
        out["^KS11"] = out["^KS11"][:-1] + [(date(2026, 12, 29), 55.0)]  # 28일 봉이 비고 장중 봉만 있는 날
        del out["ETH-USD"]
        return out

    fallback = lambda symbols: {"^KS11": series([100, 101], end=date(2026, 12, 28))}
    snap = ms.build_snapshot(closes, lambda: {}, TNOW, fetch_kr_fallback=fallback, fetch_history=history)
    assert asked == ["^GSPC", "^IXIC", "^TNX", "DX-Y.NYB", "^KS11", "^KQ11", "BTC-USD", "ETH-USD"]
    by_key = {t["key"]: t for t in snap["trends"]}
    assert list(by_key) == ["SPX", "COMP", "US10Y", "DXY", "KOSPI", "KOSDAQ", "BTC"]
    assert by_key["KOSPI"]["sessionDate"] == "2026-12-28"
    assert len(json.dumps(snap).encode("utf-8")) <= ms.MAX_BYTES

    def boom(_symbols):
        raise RuntimeError("down")

    broken = ms.build_snapshot(closes, lambda: {}, TNOW, fetch_history=boom)
    assert broken["trends"] == []
    assert broken["instruments"] == snap["instruments"]


def test_trend_crypto_rejects_missing_days():
    rows = series([100] * 260)
    gappy = [r for i, r in enumerate(rows) if i < 200 or i % 2]
    assert ms.trend_from_closes("BTC", rows, TNOW) is not None
    assert ms.trend_from_closes("BTC", gappy, TNOW) is None
    assert ms.trend_from_closes("SPX", gappy, TNOW) is not None


def test_dollar_index_bar_completes_at_22_utc():
    assert ms.TREND_COMPLETE_HOURS["DXY"] == 22
