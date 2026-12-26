"""월간 재무 수집(financials-update)의 시장별 실패 격리.

월 1회 실행이라 앞 시장의 실패가 뒤 시장을 막으면 그 시장의 한 달치가 사라진다.
시장마다 독립으로 시도하고, 끝난 뒤 첫 실패를 그대로 올려 잡을 실패시킨다.
"""
import logging
from types import SimpleNamespace

import pytest

import main as entry
from data import financials_collector as fc
from data import kr_financials_collector as kfc


class SyntheticFailure(Exception):
    pass


@pytest.fixture
def collectors(monkeypatch):
    calls = []
    errors = {}

    def fake(market):
        def inner(*args, **kwargs):
            calls.append((market, args, kwargs))
            if market in errors:
                raise errors[market]
        return inner

    monkeypatch.setattr(fc, "collect_us_financials", fake("us"))
    monkeypatch.setattr(fc, "collect_crypto_ratios", fake("crypto"))
    monkeypatch.setattr(kfc, "collect_kr_financials", fake("kr"))
    return calls, errors


def _args(market="all", dry_run=False, upload_drive=True):
    return SimpleNamespace(dry_run=dry_run, market=market, upload_drive=upload_drive)


def _failed_records(caplog):
    return [r for r in caplog.records if r.name == entry.logger.name and r.msg == "market_failed"]


def test_us_failure_does_not_stop_crypto_and_kr(collectors, caplog):
    calls, errors = collectors
    errors["us"] = SyntheticFailure("us_down")
    with caplog.at_level(logging.ERROR):
        with pytest.raises(SyntheticFailure) as caught:
            entry.run_financials_update(_args())
    assert caught.value is errors["us"]
    assert [c[0] for c in calls] == ["us", "crypto", "kr"]
    assert all(c[1] == () and c[2] == {"upload": True} for c in calls)
    records = _failed_records(caplog)
    assert len(records) == 1 and records[0].failure_code == "us_down"


def test_us_and_kr_failures_raise_the_first_and_log_each(collectors, caplog):
    calls, errors = collectors
    errors["us"] = SyntheticFailure("us_down")
    errors["kr"] = SyntheticFailure("kr_down")
    with caplog.at_level(logging.ERROR):
        with pytest.raises(SyntheticFailure) as caught:
            entry.run_financials_update(_args())
    assert caught.value is errors["us"]
    assert [c[0] for c in calls] == ["us", "crypto", "kr"]
    records = _failed_records(caplog)
    assert [r.failure_code for r in records] == ["us_down", "kr_down"]
    assert [r.public_metrics for r in records] == [{"failed_market": "us"}, {"failed_market": "kr"}]


def test_all_markets_succeed(collectors, caplog):
    calls, _ = collectors
    with caplog.at_level(logging.ERROR):
        entry.run_financials_update(_args(upload_drive=False))
    assert [c[0] for c in calls] == ["us", "crypto", "kr"]
    assert all(c[2] == {"upload": False} for c in calls)
    assert _failed_records(caplog) == []


@pytest.mark.parametrize("market", ["us", "crypto", "kr"])
def test_single_market_only_calls_that_market(collectors, market):
    calls, _ = collectors
    entry.run_financials_update(_args(market=market))
    assert [c[0] for c in calls] == [market]


@pytest.mark.parametrize("market", ["us", "crypto", "kr"])
def test_single_market_failure_is_raised(collectors, caplog, market):
    calls, errors = collectors
    errors[market] = SyntheticFailure(f"{market}_down")
    with caplog.at_level(logging.ERROR):
        with pytest.raises(SyntheticFailure) as caught:
            entry.run_financials_update(_args(market=market))
    assert caught.value is errors[market]
    assert [c[0] for c in calls] == [market]
    assert len(_failed_records(caplog)) == 1


def test_non_string_code_is_logged_as_none(collectors, caplog):
    calls, errors = collectors
    errors["crypto"] = SyntheticFailure("a", "b")
    with caplog.at_level(logging.ERROR):
        with pytest.raises(SyntheticFailure):
            entry.run_financials_update(_args())
    assert [c[0] for c in calls] == ["us", "crypto", "kr"]
    assert [r.failure_code for r in _failed_records(caplog)] == [None]


def test_dry_run_calls_nothing(collectors):
    calls, _ = collectors
    entry.run_financials_update(_args(dry_run=True))
    assert calls == []
