"""한국 정기보고서 접수 기록 — 가짜 DART 응답·가짜 Drive 만(네트워크 0). 회사와 번호는 지어낸 것이다."""
import http.client
import http.server
import io
import json
import logging
import shutil
import threading
import zipfile
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow.parquet as pq
import pytest

import main as entry
from data import drive_uploader, execution_safety, kr_filings as kf
from scripts import make_kr_filings_placeholders as maker

KEY = "SYNTHETIC-KEY-0123456789"
NOW = datetime(2021, 6, 10, 0, 0, tzinfo=timezone.utc)       # KST 06-10 09:00
LISTED, DELISTED, PRIVATE, STRANGER = "00000001", "00000002", "00000003", "00000009"


def corp_zip(xml=None, *, members=None):
    xml = xml or ("<?xml version='1.0' encoding='UTF-8'?><result>"
                  f"<list><corp_code>{LISTED}</corp_code><corp_name>가상전자</corp_name><stock_code>900010</stock_code></list>"
                  f"<list><corp_code>{DELISTED}</corp_code><corp_name>가상폐지</corp_name><stock_code>900020</stock_code></list>"
                  f"<list><corp_code>{PRIVATE}</corp_code><corp_name>가상비상장</corp_name><stock_code> </stock_code></list>"
                  "</result>").encode()
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, body in (members or {"CORPCODE.xml": xml}).items():
            archive.writestr(name, body)
    return buffer.getvalue()


def filing(number, day, corp=LISTED, name="사업보고서 (2020.12)", **extra):
    return {"corp_code": corp, "corp_name": "가상회사", "stock_code": "900010" if corp == LISTED else "",
            "corp_cls": "Y" if corp == LISTED else "E", "report_nm": name, "rcept_no": f"{day:%Y%m%d}{number:06d}",
            "flr_nm": "가상회사", "rcept_dt": f"{day:%Y%m%d}", "rm": "", **extra}


class Response:
    def __init__(self, body=b"", status=200):
        self.body, self.status_code = body, status

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def iter_content(self, _size):
        yield self.body


class Dart:
    """접수일로 거르고 쪽을 나누는 가짜 서버. hook(params, 몇 번째 목록 호출) 이 응답을 바꿔치기한다."""

    def __init__(self, filings=(), *, hook=None, corp=None):
        self.filings, self.hook, self.corp = list(filings), hook, corp or corp_zip()
        self.lists, self.waits = [], []

    def __call__(self, url, params, **kwargs):
        assert params["crtfc_key"] == KEY and kwargs["allow_redirects"] is False
        if url.endswith("corpCode.xml"):
            return Response(self.corp)
        self.lists.append(params)
        assert params["last_reprt_at"] == "N" and params["pblntf_ty"] == "A" and "corp_cls" not in params
        if self.hook:
            answer = self.hook(params, len(self.lists))
            if isinstance(answer, Exception):
                raise answer
            if answer is not None:
                return answer if isinstance(answer, Response) else Response(json.dumps(answer).encode())
        return Response(json.dumps(self.page(params)).encode())

    def page(self, params):
        found = sorted((f for f in self.filings if params["bgn_de"] <= f["rcept_dt"] <= params["end_de"]
                        and params.get("corp_code") in (None, f["corp_code"])), key=lambda f: f["rcept_no"])
        if not found:
            return {"status": "013", "message": "x"}
        size, number = params["page_count"], params["page_no"]
        return {"status": "000", "page_no": number, "page_count": size, "total_count": len(found),
                "total_page": -(-len(found) // size), "list": found[(number - 1) * size:number * size]}

    def client(self, budget=kf.DEFAULT_BUDGET):
        return kf.DartClient(KEY, budget=budget, get=self, sleep=self.waits.append)


class Drive:
    """kr_dart 폴더 하나를 흉내 낸다. before_download(몇 번째) 로 도중의 다른 쓰기를 끼운다."""

    def __init__(self, root: Path, years=()):
        self.root, self.uploads, self.downloads, self.before_download = root, 0, 0, None
        root.mkdir(parents=True, exist_ok=True)
        maker.write(root, years)

    def download(self, remote, name, local):
        assert remote == "kr_dart"
        self.downloads += 1
        if self.before_download:
            self.before_download(self.downloads)
        if not (self.root / name).is_file():
            raise FileNotFoundError("drive_file_absent")
        shutil.copyfile(self.root / name, local)
        return True

    def upload(self, local, remote):
        assert remote == "kr_dart" and (self.root / Path(local).name).is_file()
        self.uploads += 1
        shutil.copyfile(local, self.root / Path(local).name)
        return "synthetic-id"

    def rows(self, year):
        return kf.decode((self.root / kf.filename(year)).read_bytes(), year).rows

    def months(self, year):
        return kf.decode((self.root / kf.filename(year)).read_bytes(), year).months


@pytest.fixture
def drive(tmp_path):
    return Drive(tmp_path / "drive", (2020, 2021))


def backfill(dart, drive, year=2020, *, now=NOW, budget=kf.DEFAULT_BUDGET, **options):
    return kf.run_backfill(year, upload=True, client=dart.client(budget), uploader=drive, now=now, **options)


def recent(dart, drive, *, now, **options):
    return kf.run_recent(upload=True, client=dart.client(), uploader=drive, now=now, **options)


def fails(code, function, *args, **kwargs):
    with pytest.raises(kf.KrFilingsError) as caught:
        function(*args, **kwargs)
    assert caught.value.code == code and str(caught.value) == code


def one_a_month(year=2020):
    return [filing(1, date(year, month, 10)) for month in range(1, 13)]


def other_months():
    """끝난 달이 0건이면 실패하므로, 3월만 보는 시험의 나머지 달을 채운다."""
    return [f for f in one_a_month() if f["rcept_dt"][4:6] != "03"]


def march(rows):
    return {key: row for key, row in rows.items() if row["rcept_dt"].month == 3}


# ── 보고서 이름 ───────────────────────────────────────────────────────────────

@pytest.mark.parametrize("name,kind,period,amended,prefix", [
    ("사업보고서 (2018.12)", "annual", "2018-12", False, None),
    ("반기보고서 (2019.06)   ", "half", "2019-06", False, None),
    ("분기보고서 (2019.03)", "quarter", "2019-03", False, None),
    ("분기보고서(2019.11)", "quarter", "2019-11", False, None),
    ("[기재정정]사업보고서 (2018.12)", "annual", "2018-12", True, "기재정정"),
    ("[첨부정정] 사업보고서 (2018.12)", "annual", "2018-12", True, "첨부정정"),
    # 첨부가 붙어 이름만 바뀐 원본이다. 정정 머리말과 함께 있을 때만 정정으로 친다.
    ("[첨부추가]반기보고서 (2018.06)", "half", "2018-06", False, "첨부추가"),
    ("[기재정정][첨부추가]사업보고서 (2018.12)", "annual", "2018-12", True, "기재정정,첨부추가"),
    ("[첨부추가][기재정정]사업보고서 (2018.12)", "annual", "2018-12", True, "첨부추가,기재정정"),
    ("[첨부추가][정정명령부과]사업보고서 (2018.12)", "annual", "2018-12", False, "첨부추가,정정명령부과"),
    # 감독원이 원래 보고서에 붙이는 표시는 다시 제출한 것이 아니다.
    ("[정정명령부과]사업보고서 (2018.12)", "annual", "2018-12", False, "정정명령부과"),
    ("[처음보는말]사업보고서 (2018.12)", "unknown", None, None, "처음보는말"),
    ("사업보고서", "unknown", None, None, None),
    ("사업보고서 (2018.13)", "unknown", None, None, None),
    ("등록법인결산서류 (2018.12)", "unknown", None, None, None),
    ("사업보고서 (2018.12) 추가", "unknown", None, None, None),
])
def test_report_name(name, kind, period, amended, prefix):
    assert kf.parse_report_name(name) == {
        "report_kind": kind, "period_ym": period, "is_amendment": amended, "amend_kind": prefix}


# ── 수집과 저장 ───────────────────────────────────────────────────────────────

def test_first_backfill_fills_an_empty_slot_and_keeps_every_kind_of_company(drive):
    day = date(2020, 3, 30)
    dart = Dart([filing(1, day), filing(2, day, DELISTED), filing(3, day, PRIVATE), filing(4, day, STRANGER),
                 filing(5, day, name="처음 보는 이름"), *other_months()])
    backfill(dart, drive)
    rows = march(drive.rows(2020))
    assert {r["corp_code"]: r["listed_state"] for r in rows.values()} == {
        LISTED: "listed_code", DELISTED: "listed_code", PRIVATE: "no_code", STRANGER: "unknown"}
    gone = rows["20200330000002"]                # 폐지 회사: 구분은 기타, 응답 코드는 비고 목록 코드만 있다
    assert (gone["corp_cls"], gone["stock_code"], gone["stock_code_map"]) == ("E", None, "900020")
    assert rows["20200330000005"]["report_kind"] == "unknown"
    assert all(r["first_seen_at"] == NOW and r["state_changed_at"] is None for r in rows.values())


def test_many_pages_match_the_count_the_source_reports(drive):
    backfill(Dart([filing(n, date(2020, 3, 30)) for n in range(1, 251)] + other_months()), drive)
    assert len(march(drive.rows(2020))) == 250


def test_original_and_every_amendment_keep_their_own_numbers(drive):
    day = date(2020, 3, 20)
    names = ["사업보고서 (2019.12)", "[기재정정]사업보고서 (2019.12)", "[첨부정정]사업보고서 (2019.12)",
             "[기재정정]사업보고서 (2019.12)"]
    backfill(Dart([filing(n, day + timedelta(days=n), name=name) for n, name in enumerate(names)]
                  + other_months()), drive)
    rows = march(drive.rows(2020)).values()
    assert [r["is_amendment"] for r in rows] == [False, True, True, True]
    assert {r["period_ym"] for r in rows} == {"2019-12"}


def test_original_renamed_with_an_attachment_is_still_the_original(drive):
    """원본에 첨부가 붙으면 같은 접수번호의 이름이 [첨부추가]로 바뀐다. 정정본에서 원본을 찾을 수 있어야 한다."""
    dart = Dart([*one_a_month(), filing(2, date(2020, 3, 20), name="[기재정정]사업보고서 (2020.12)"),
                 filing(3, date(2020, 3, 25), name="[첨부정정]사업보고서 (2020.12)")])
    backfill(dart, drive)
    dart.filings[2] = {**dart.filings[2], "report_nm": "[첨부추가]사업보고서 (2020.12)"}
    sample = backfill(dart, drive, plan=True, sample=1)["sample"]
    assert (sample["sample_amended"], sample["sample_with_original"]) == (1, 1)
    backfill(dart, drive)
    rows = march(drive.rows(2020))
    assert [(r["is_amendment"], r["amend_kind"]) for r in rows.values()] == [
        (False, "첨부추가"), (True, "기재정정"), (True, "첨부정정")]


def test_rerun_corrects_rows_stored_with_the_old_rule(drive):
    """예전 판정으로 저장된 행은 그 연도를 다시 돌리면 그 열만 고쳐진다."""
    dart = Dart(one_a_month())
    dart.filings[2]["report_nm"] = "[첨부추가]사업보고서 (2019.12)"
    backfill(dart, drive)
    path, right = drive.root / kf.filename(2020), drive.rows(2020)
    state = kf.decode(path.read_bytes(), 2020)
    state.rows["20200310000001"] = {**state.rows["20200310000001"], "is_amendment": True}
    path.write_bytes(kf.encode(state))
    assert backfill(dart, drive, now=NOW + timedelta(days=5))["reports"][2020]["filings_changed"] == 1
    assert right["20200310000001"]["is_amendment"] is False and drive.rows(2020) == right


def test_same_input_writes_nothing(drive):
    dart = Dart(one_a_month())
    backfill(dart, drive)
    before, uploads = (drive.root / "kr_filings_2020.parquet").read_bytes(), drive.uploads
    result = backfill(dart, drive, now=NOW + timedelta(days=30))
    assert result["saved"] == [] and result["windows_done"] == 12     # 다시 받아 확인은 했다
    assert drive.uploads == uploads and (drive.root / "kr_filings_2020.parquet").read_bytes() == before


def test_vanished_number_is_marked_missing_and_returns_without_losing_first_seen(drive):
    dart = Dart([*one_a_month(), filing(2, date(2020, 3, 30))])
    backfill(dart, drive)
    removed = dart.filings.pop()
    later, again = NOW + timedelta(days=5), NOW + timedelta(days=9)
    backfill(dart, drive, now=later)
    row = drive.rows(2020)["20200330000002"]
    assert (row["source_state"], row["first_seen_at"], row["state_changed_at"]) == ("missing", NOW, later)
    dart.filings.append(removed)
    backfill(dart, drive, now=again)
    row = drive.rows(2020)["20200330000002"]
    assert (row["source_state"], row["first_seen_at"], row["state_changed_at"]) == ("seen", NOW, again)


def test_known_window_turning_empty_is_a_failure_not_a_withdrawal(drive):
    dart = Dart(one_a_month())
    backfill(dart, drive)
    before = drive.rows(2020)
    dart.filings = [f for f in dart.filings if f["rcept_dt"][4:6] != "03"]
    fails("kr_filings_vanished", backfill, dart, drive)
    assert drive.rows(2020) == before


def test_later_remark_updates_the_original_and_a_blank_stock_code_does_not_erase(drive):
    dart = Dart(one_a_month())
    backfill(dart, drive)
    dart.filings[2] = filing(1, date(2020, 3, 10), rm="정", stock_code="", corp_cls="E")
    dart.corp = corp_zip(("<result><list><corp_code>00000002</corp_code><stock_code>900020</stock_code></list>"
                          "</result>").encode())
    backfill(dart, drive)
    row = drive.rows(2020)["20200310000001"]
    assert (row["rm"], row["stock_code"], row["stock_code_map"], row["listed_state"]) == (
        "정", "900010", "900010", "listed_code")


# ── 쪽 완결 ───────────────────────────────────────────────────────────────────

def _window(dart, day=date(2020, 3, 30), today=date(2021, 6, 10)):
    return kf.fetch_window(dart.client(), day, day, today=today)


def test_count_change_between_pages_restarts_the_window():
    day = date(2020, 3, 30)
    dart = Dart([filing(n, day) for n in range(1, 151)])

    def grow(_params, call):
        if call == 2:
            dart.filings.append(filing(151, day))
    dart.hook = grow
    assert len(_window(dart)) == 151 and [p["page_no"] for p in dart.lists] == [1, 2, 1, 2]


def test_list_that_never_settles_fails():
    day = date(2020, 3, 30)
    dart = Dart([filing(n, day) for n in range(1, 151)])
    dart.hook = lambda _p, call: dart.filings.append(filing(1000 + call, day))
    fails("kr_filings_incomplete", _window, dart)


def test_repeated_number_across_pages_is_not_complete():
    day = date(2020, 3, 30)
    dart = Dart([filing(n, day) for n in range(1, 151)])

    def repeat(params, _call):
        if params["page_no"] == 2:
            page = dart.page(params)
            page["list"][0] = filing(1, day)
            return page
    dart.hook = repeat
    fails("kr_filings_incomplete", _window, dart)


@pytest.mark.parametrize("change,code", [
    ({"page_no": 1}, "kr_filings_incomplete"), ({"total_count": 149}, "kr_filings_incomplete"),
    ({"total_page": 3}, "kr_filings_response_invalid")])
def test_every_page_must_agree_on_the_header(change, code):
    dart = Dart([filing(n, date(2020, 3, 30)) for n in range(1, 151)])
    dart.hook = lambda p, _c: {**dart.page(p), **change} if p["page_no"] == 2 else None
    fails(code, _window, dart)


def test_one_extra_filing_whose_page_repeats_a_known_number():
    """전체 101건, 2쪽의 한 건이 1쪽 번호 — 받은 행은 101개지만 고유 번호는 100개다."""
    day = date(2020, 3, 30)
    dart = Dart([filing(n, day) for n in range(1, 102)])
    dart.hook = lambda p, _c: {**dart.page(p), "list": [filing(1, day)]} if p["page_no"] == 2 else None
    fails("kr_filings_incomplete", _window, dart)


@pytest.mark.parametrize("second,code", [
    ({"status": "900"}, "kr_filings_source_failed"), ({"status": "013"}, "kr_filings_incomplete"),
    ({"status": "000", "page_no": 2, "total_count": 0, "total_page": 0, "list": []}, "kr_filings_incomplete")])
def test_failed_refetch_changes_no_row_and_marks_nothing_missing(drive, second, code):
    day = date(2020, 3, 30)
    dart = Dart([*one_a_month(), *(filing(n, day) for n in range(1, 151))])
    backfill(dart, drive)
    before = (drive.root / "kr_filings_2020.parquet").read_bytes()
    dart.hook = lambda p, _c: second if p["page_no"] == 2 else None
    fails(code, backfill, dart, drive)
    assert (drive.root / "kr_filings_2020.parquet").read_bytes() == before


def test_leading_zeros_survive_the_file(drive):
    day = date(2020, 3, 30)
    dart = Dart([filing(1, day, stock_code="000010"), *other_months()], corp=corp_zip(LISTING.replace("900010", "000020").encode()))
    backfill(dart, drive)
    frame = pq.read_table(drive.root / "kr_filings_2020.parquet").to_pandas()
    assert frame.set_index("rcept_no").loc["20200330000001", ["corp_code", "stock_code", "stock_code_map"]].tolist() == ["00000001", "000010", "000020"]
    assert drive.rows(2020)["20200330000001"]["corp_code"] == "00000001"


def test_no_data_on_a_middle_page_is_not_the_end():
    dart = Dart([filing(n, date(2020, 3, 30)) for n in range(1, 151)])
    dart.hook = lambda p, _c: {"status": "013"} if p["page_no"] == 2 else None
    fails("kr_filings_incomplete", _window, dart)


def test_recent_window_is_read_twice_and_catches_a_same_count_swap():
    """전체 건수는 그대로인데 앞이 빠지고 뒤가 늘면 건수로는 모른다 — 다시 읽어야 드러난다."""
    day = date(2021, 6, 9)
    dart = Dart([filing(n, day) for n in range(1, 202)])

    def swap(_params, call):
        if call == 2:
            dart.filings = [filing(n, day) for n in range(2, 203)]
    dart.hook = swap
    rows = _window(dart, day)
    assert f"{day:%Y%m%d}000202" in rows and f"{day:%Y%m%d}000101" in rows
    assert [p["page_no"] for p in dart.lists] == [1, 2, 3] * 3


def test_mixed_pages_with_an_unchanged_first_page_are_not_complete():
    """2쪽과 3쪽 사이에 101번이 빠지고 202번이 붙으면 건수도 1쪽도 그대로인데 201번이 사라진다."""
    day = date(2021, 6, 9)
    dart = Dart([filing(n, day) for n in range(1, 202)])

    def swap(_params, call):
        if call == 3:
            dart.filings = [filing(n, day) for n in range(1, 203) if n != 101]
    dart.hook = swap
    rows = _window(dart, day)
    assert f"{day:%Y%m%d}000201" in rows and f"{day:%Y%m%d}000101" not in rows


def test_recent_window_without_budget_for_the_second_read_is_not_complete():
    day = date(2021, 6, 9)
    dart = Dart([filing(n, day) for n in range(1, 151)])
    fails("kr_filings_budget_reached", kf.fetch_window, dart.client(budget=3), day, day, today=date(2021, 6, 10))


def test_closed_window_skips_the_reread():
    dart = Dart([filing(n, date(2020, 3, 30)) for n in range(1, 151)])
    _window(dart)
    assert [p["page_no"] for p in dart.lists] == [1, 2]


# ── 외부 응답 ─────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("bad", [
    {"rcept_no": "2020033000001"}, {"rcept_no": 20200330000001}, {"rcept_dt": "20200230"},
    {"rcept_dt": "20200401"}, {"corp_code": "1"}, {"stock_code": "90001"}, {"report_nm": ""},
    {"corp_cls": "YY"}, {"corp_name": ["x"]}, {"flr_nm": "가" * 1001},
])
def test_malformed_row_rejects_the_window(bad):
    dart = Dart()
    dart.hook = lambda *_: {"status": "000", "page_no": 1, "total_count": 1, "total_page": 1,
                            "list": [filing(1, date(2020, 3, 30), **bad)]}
    fails("kr_filings_response_invalid", _window, dart)


def test_contradictory_answers_are_refused():
    day = date(2020, 3, 30)
    one = {"status": "000", "page_no": 1, "total_count": 1, "total_page": 1, "list": [filing(1, day)]}
    for answer, code in [
            ({**one, "status": "013"}, "kr_filings_response_invalid"),
            ({"status": "013", "total_count": 1}, "kr_filings_response_invalid"),
            ({"status": "013", "total_page": 1}, "kr_filings_response_invalid"),
            ({**one, "total_page": 0}, "kr_filings_response_invalid"),
            ({**one, "list": [filing(1, day), filing(1, day, DELISTED)]}, "kr_filings_incomplete"),
            ({**one, "total_count": 2}, "kr_filings_incomplete"),
            ({**one, "total_count": 2, "list": [filing(1, day), filing(1, day, DELISTED)]}, "kr_filings_incomplete"),
            ({**one, "status": []}, "kr_filings_source_failed"), ({**one, "status": 0}, "kr_filings_source_failed")]:
        fails(code, _window, Dart(hook=lambda *_: answer))


@pytest.mark.parametrize("change", [{"list": None}, {"total_count": True}, {"total_page": "x"},
                                    {"total_count": 10 ** 8}, {"page_no": None}])
def test_malformed_header_rejects_the_window(change):
    dart = Dart([filing(1, date(2020, 3, 30))])
    dart.hook = lambda p, _c: {**dart.page(p), **change}
    fails("kr_filings_response_invalid", _window, dart)


@pytest.mark.parametrize("glitch", [Response(status=503), Response(b"<html>"), Response(b"[]"),
                                    ConnectionError(KEY), {"status": "800"}, {"status": "900"}, {}])
def test_transient_failure_is_retried_with_longer_waits_and_a_limit(glitch):
    day = date(2020, 3, 30)
    dart = Dart([filing(1, day)], hook=lambda _p, call: glitch if call < 3 else None)
    assert len(_window(dart)) == 1
    assert [w for w in dart.waits if w != kf.CALL_INTERVAL] == [5, 20]
    dart = Dart([filing(1, day)], hook=lambda *_: glitch)
    fails("kr_filings_source_failed", _window, dart)
    assert len(dart.lists) == 3


@pytest.mark.parametrize("status,code", [("020", "kr_filings_quota_exceeded"), ("010", "kr_filings_key_rejected"),
                                         ("100", "kr_filings_request_rejected")])
def test_answers_that_will_not_change_stop_at_once(status, code):
    dart = Dart(hook=lambda *_: {"status": status, "message": KEY})
    fails(code, _window, dart)
    assert len(dart.lists) == 1


def test_oversized_answer_is_refused(monkeypatch):
    monkeypatch.setattr(kf, "MAX_JSON_BYTES", 50)
    fails("kr_filings_response_too_large", _window, Dart([filing(1, date(2020, 3, 30))]))


LISTING = "<list><corp_code>00000001</corp_code><stock_code>900010</stock_code></list>"


@pytest.mark.parametrize("body", [
    corp_zip(f"<!DOCTYPE result SYSTEM 'x'><result>{LISTING}</result>".encode()),
    corp_zip(f"<!DOCTYPE r [<!ENTITY a 'b'>]><result>{LISTING}</result>".encode()),
    corp_zip(f"<?xml version='1.0' encoding='UTF-16'?><!DOCTYPE r><result>{LISTING}</result>".encode("utf-16")),
    corp_zip(members={"a.xml": b"<r/>", "b.xml": b"<r/>"}),
    corp_zip(f"<result>{LISTING}".encode()), corp_zip(b"<result/>"), b"PKbroken",
    corp_zip(LISTING.replace("00000001", "1").encode()),
])
def test_corp_list_is_refused(body):
    fails("kr_filings_corp_list_invalid", kf.parse_corp_zip, body)


def test_corp_list_expansion_is_capped(monkeypatch):
    monkeypatch.setattr(kf, "MAX_XML_BYTES", 1000)
    fails("kr_filings_corp_list_invalid", kf.parse_corp_zip, corp_zip(b"<result>" + b" " * 5000 + b"</result>"))


def test_corp_list_error_document_uses_the_same_status_rules(drive):
    dart = Dart(one_a_month(), corp=b"<result><status>020</status><message>x</message></result>")
    fails("kr_filings_quota_exceeded", backfill, dart, drive)
    assert drive.uploads == 0


# ── 예산·이어받기 ─────────────────────────────────────────────────────────────

def test_budget_stops_saves_what_is_done_and_the_next_run_continues(drive):
    dart = Dart(one_a_month())
    fails("kr_filings_budget_reached", backfill, dart, drive, budget=6)       # 고유번호 1 + 다섯 달
    assert len(drive.rows(2020)) == 5 and max(drive.months(2020)) == "2020-05"
    dart.lists.clear()
    assert backfill(dart, drive)["windows"] == 7
    assert dart.lists[0]["bgn_de"] == "20200601" and len(drive.rows(2020)) == 12


def test_quota_in_the_middle_of_a_window_keeps_only_finished_windows(drive):
    dart = Dart([filing(1, date(2020, 1, 10)), *(filing(n, date(2020, 2, 10)) for n in range(1, 151))])
    dart.hook = lambda p, _c: {"status": "020"} if p["page_no"] == 2 else None
    fails("kr_filings_quota_exceeded", backfill, dart, drive)
    assert list(drive.rows(2020)) == ["20200110000001"] and list(drive.months(2020)) == ["2020-01"]


def test_one_bad_window_does_not_block_the_others(drive):
    dart = Dart(one_a_month())
    dart.hook = lambda p, _c: ({**dart.page(p), "list": [{}]} if p["bgn_de"] == "20200301" else None)
    fails("kr_filings_response_invalid", backfill, dart, drive)
    assert len(drive.rows(2020)) == 11 and "2020-03" not in drive.months(2020)
    dart.hook = None
    assert backfill(dart, drive)["windows"] == 1 and len(drive.rows(2020)) == 12


def test_closed_month_with_nothing_is_a_failure_and_not_done(drive):
    dart = Dart([f for f in one_a_month() if f["rcept_dt"][4:6] != "07"])
    fails("kr_filings_month_empty", backfill, dart, drive)
    assert "2020-07" not in drive.months(2020) and len(drive.months(2020)) == 11
    fails("kr_filings_month_empty", backfill, Dart(), Drive(drive.root.parent / "blank", (2020,)))


def test_empty_month_in_progress_passes_but_never_moves_the_point(drive):
    backfill(Dart([filing(1, date(2021, month, 10)) for month in range(1, 6)]), drive, 2021)
    assert _through(drive) == date(2021, 5, 31)
    blank = Drive(drive.root.parent / "blank", (2021,))
    now = datetime(2021, 1, 5, 3, tzinfo=timezone.utc)
    assert backfill(Dart(), blank, 2021, now=now)["saved"] == [] and _through(blank) is None


@pytest.mark.parametrize("day", [1, 2])
def test_backfill_leaves_the_first_days_of_a_month_to_the_monthly_job(drive, day):
    dart = Dart()
    fails("kr_filings_blackout_day", backfill, dart, drive, now=datetime(2021, 6, day, 3, tzinfo=timezone.utc))
    assert dart.waits == []


@pytest.mark.parametrize("year,options", [(2015, {}), (2022, {}), (None, {}), (2020, {"sample": 3}),
                                          (2020, {"sample": 21, "plan": True}), (2020, {"sample": -1, "plan": True})])
def test_backfill_arguments(drive, year, options):
    fails("kr_filings_arguments_invalid", backfill, Dart(), drive, year, **options)


# ── 최근분 ────────────────────────────────────────────────────────────────────

def _through(drive, year=2021):
    return kf.decode((drive.root / kf.filename(year)).read_bytes(), year).through()


def daily_filings(start, end):
    return [filing(1, start + timedelta(days=n)) for n in range((end - start).days + 1)]


def ready(dart, drive, *, skip=None):
    """전년도와 올해 과거분을 끝내 둔다. skip 은 실패시킬 올해의 달 시작일."""
    backfill(Dart(one_a_month(2020)), drive, 2020)
    if skip is None:
        return backfill(dart, drive, 2021)
    dart.hook = lambda p, _c: {**dart.page(p), "list": []} if p["bgn_de"] == skip else None
    fails("kr_filings_incomplete", backfill, dart, drive, 2021)
    dart.hook = None


def test_today_is_never_asked(drive):
    """오늘 목록은 계속 바뀐다. 접수일 다음 날부터 받는다."""
    dart = Dart(daily_filings(date(2021, 1, 1), date(2021, 6, 12)))
    ready(dart, drive)
    assert max(p["end_de"] for p in dart.lists) == "20210609" and "20210610000001" not in drive.rows(2021)
    dart.lists.clear()
    recent(dart, drive, now=NOW + timedelta(days=1))
    assert dart.lists[-1]["end_de"] == "20210610" and _through(drive) == date(2021, 6, 10)


def test_new_year_day_does_not_need_the_new_slot(tmp_path):
    """1월 1일에 받을 것은 12월 31일까지다 — 올해 파일이 없어도 정상으로 끝난다."""
    drive = Drive(tmp_path / "drive", (2019, 2020))
    dart = Dart(daily_filings(date(2019, 1, 1), date(2021, 1, 1)))
    backfill(dart, drive, 2019)
    backfill(dart, drive, 2020, now=datetime(2020, 12, 30, 3, tzinfo=timezone.utc))
    recent(dart, drive, now=datetime(2021, 1, 1, 3, tzinfo=timezone.utc))
    assert _through(drive, 2020) == date(2020, 12, 31)


def test_empty_day_is_asked_twice(drive):
    dart, blanked = Dart(daily_filings(date(2021, 1, 1), date(2021, 6, 12))), []
    ready(dart, drive)

    def blank_once(params, _call):
        if params["bgn_de"] == "20210610" and not blanked:
            blanked.append(1)
            return {"status": "013"}
    dart.hook = blank_once
    recent(dart, drive, now=NOW + timedelta(days=1))
    assert "20210610000001" in drive.rows(2021)
    dart.filings = [f for f in dart.filings if f["rcept_dt"] != "20210611"]
    dart.lists.clear()
    recent(dart, drive, now=NOW + timedelta(days=2))
    assert sum(p["bgn_de"] == "20210611" for p in dart.lists) == 2 and _through(drive) == date(2021, 6, 11)


def test_recent_needs_a_backfill_first(drive):
    fails("kr_filings_backfill_required", recent, Dart(), drive, now=NOW)


def test_recent_continues_from_the_last_completed_day_after_a_long_stop(drive):
    dart = Dart(daily_filings(date(2021, 1, 1), date(2021, 7, 10)))
    ready(dart, drive)
    assert _through(drive) == date(2021, 6, 9)       # 오늘(06-10)은 아직 끝나지 않았다
    dart.lists.clear()
    recent(dart, drive, now=NOW + timedelta(days=30), overlap=3)
    assert dart.lists[0]["bgn_de"] == "20210607" and dart.lists[-1]["end_de"] == "20210709"
    assert len(drive.rows(2021)) == 190 and _through(drive) == date(2021, 7, 9)


def test_recent_too_far_behind_asks_for_a_backfill(drive):
    dart = Dart(daily_filings(date(2021, 1, 1), date(2021, 6, 10)))
    ready(dart, drive)
    fails("kr_filings_backfill_required", recent, dart, drive, now=NOW + timedelta(days=100))


def test_recent_stops_at_the_first_failure_so_the_completed_day_has_no_hole(drive):
    dart = Dart(daily_filings(date(2021, 1, 1), date(2021, 6, 20)))
    ready(dart, drive)
    dart.hook = lambda p, _c: {"status": "900"} if p["bgn_de"] == "20210612" else None
    fails("kr_filings_source_failed", recent, dart, drive, now=NOW + timedelta(days=10))
    assert _through(drive) == date(2021, 6, 11) and "20210613000001" not in drive.rows(2021)


def test_recent_writes_when_the_point_advances_and_not_on_a_same_day_rerun(drive):
    dart = Dart(daily_filings(date(2021, 1, 1), date(2021, 6, 9)))
    ready(dart, drive)
    uploads = drive.uploads
    recent(dart, drive, now=NOW + timedelta(days=1))
    assert drive.uploads == uploads + 1 and _through(drive) == date(2021, 6, 10)
    recent(dart, drive, now=NOW + timedelta(days=1, hours=3))
    assert drive.uploads == uploads + 1


def test_recent_refuses_while_an_earlier_month_is_unfinished(drive, caplog):
    """3월이 실패한 채 최근분을 켜면 완료 지점만 보고는 빈 달을 모른다."""
    dart = Dart(daily_filings(date(2021, 1, 1), date(2021, 6, 20)))
    ready(dart, drive, skip="20210301")
    assert "2021-03" not in drive.months(2021) and _through(drive) == date(2021, 6, 9)
    dart.lists.clear()
    with caplog.at_level(logging.INFO):
        fails("kr_filings_backfill_required", recent, dart, drive, now=NOW + timedelta(days=1))
    assert dart.lists == []
    lines = [execution_safety.PublicFormatter().format(r) for r in caplog.records]
    assert any("kr_filings_month_unfinished filings_from=2021-03-01" in line for line in lines)
    backfill(dart, drive, 2021)
    recent(dart, drive, now=NOW + timedelta(days=1))


def test_recent_also_checks_the_previous_year(drive):
    dart = Dart(daily_filings(date(2020, 1, 1), date(2021, 6, 20)))
    backfill(dart, drive, 2021)
    fails("kr_filings_backfill_required", recent, dart, drive, now=NOW + timedelta(days=1))


def test_recent_finishes_the_old_year_before_asking_for_the_new_slot(tmp_path):
    drive = Drive(tmp_path / "drive", (2019, 2020))
    dart = Dart(daily_filings(date(2019, 1, 1), date(2021, 1, 3)))
    backfill(dart, drive, 2019)
    backfill(dart, drive, 2020, now=datetime(2020, 12, 30, 3, tzinfo=timezone.utc))
    fails("kr_filings_slot_absent", recent, dart, drive, now=datetime(2021, 1, 3, 3, tzinfo=timezone.utc))
    assert _through(drive, 2020) == date(2020, 12, 31) and "20201231000001" in drive.rows(2020)
    maker.write(drive.root, [2021])
    recent(dart, drive, now=datetime(2021, 1, 3, 4, tzinfo=timezone.utc))
    assert len(drive.rows(2021)) == 2


def test_new_year_save_failure_keeps_the_old_year_and_the_rerun_continues(drive, monkeypatch):
    dart = Dart(daily_filings(date(2020, 1, 1), date(2021, 1, 3)))
    backfill(dart, drive, 2020, now=datetime(2020, 12, 31, 3, tzinfo=timezone.utc))
    real = drive.upload
    monkeypatch.setattr(drive, "upload", lambda local, remote: None if "2021" in Path(local).name else real(local, remote))
    now = datetime(2021, 1, 3, 3, tzinfo=timezone.utc)
    fails("kr_filings_publish_failed", recent, dart, drive, now=now)
    assert _through(drive, 2020) == date(2020, 12, 31) and drive.rows(2021) == {}
    monkeypatch.setattr(drive, "upload", real)
    recent(dart, drive, now=now)
    assert list(drive.rows(2021)) == ["20210101000001", "20210102000001"]
    assert len(drive.rows(2020)) == 366


def test_recent_with_nothing_at_all_never_moves_the_point(drive):
    dart = Dart(daily_filings(date(2021, 1, 1), date(2021, 5, 20)))
    ready(dart, drive)
    point, uploads = _through(drive), drive.uploads
    dart.filings = dart.filings[:-2]
    drive_rows = drive.rows(2021)
    fails("kr_filings_vanished", recent, dart, drive, now=NOW + timedelta(days=1), overlap=30)
    assert (_through(drive), drive.uploads, drive.rows(2021)) == (point, uploads, drive_rows)


def test_new_year_crosses_into_the_empty_next_file(drive):
    """12-30 까지 받아 둔 뒤 1월 3일에 이어 받는다 — 두 연도 파일에 나눠 담긴다."""
    dart = Dart(daily_filings(date(2020, 1, 1), date(2021, 1, 3)))
    backfill(dart, drive, 2020, now=datetime(2020, 12, 31, 3, tzinfo=timezone.utc))
    assert _through(drive, 2020) == date(2020, 12, 30)
    recent(dart, drive, now=datetime(2021, 1, 3, 3, tzinfo=timezone.utc))
    assert _through(drive, 2020) == date(2020, 12, 31) and _through(drive) == date(2021, 1, 2)
    assert [r["rcept_dt"].isoformat() for r in drive.rows(2021).values()] == ["2021-01-01", "2021-01-02"]


def test_one_number_in_two_years_stops(drive):
    """12-31 과 1-1 응답에 같은 접수번호가 있으면 두 연도 파일에 나눠 담지 않는다."""
    dart = Dart(daily_filings(date(2020, 1, 1), date(2021, 1, 2)))
    backfill(dart, drive, 2020, now=datetime(2020, 12, 31, 3, tzinfo=timezone.utc))
    dart.filings[-2] = {**dart.filings[-2], "rcept_no": "20201231000001"}
    now = datetime(2021, 1, 3, 3, tzinfo=timezone.utc)
    fails("kr_filings_conflict", recent, dart, drive, now=now)
    assert drive.rows(2021) == {}
    row = {**drive.rows(2020)["20201231000001"], "rcept_dt": date(2021, 1, 1)}
    (drive.root / "kr_filings_2021.parquet").write_bytes(kf.encode(kf.YearFile(2021, {row["rcept_no"]: row})))
    dart.lists.clear()
    fails("kr_filings_conflict", recent, dart, drive, now=now)       # 이미 겹친 기준본도 받기 전에 멈춘다
    assert dart.lists == []


@pytest.mark.parametrize("entry", [
    {"through": "2021-06-10", "checked_at": ""}, {"through": "2021-06-30", "checked_at": ""},
    {"through": "2021-06-09", "checked_at": None}, {"through": "2021-06-09", "checked_at": "2021-06-10T00:00:00"},
    {"through": "2021-06-09", "checked_at": "x"}])
def test_impossible_completion_record_is_not_a_baseline(drive, entry):
    schema = kf.SCHEMA.with_metadata({kf._META_KEY: json.dumps({"2021-06": entry}).encode()})
    pq.write_table(schema.empty_table(), drive.root / "kr_filings_2021.parquet")
    dart = Dart()
    fails("kr_filings_baseline_invalid", backfill, dart, drive, 2021)
    assert dart.waits == []


# ── Drive ─────────────────────────────────────────────────────────────────────

def test_absent_slot_stops_before_any_call_and_names_the_file(tmp_path, caplog):
    dart = Dart(one_a_month())
    with caplog.at_level(logging.INFO):
        fails("kr_filings_slot_absent", backfill, dart, Drive(tmp_path / "empty"))
    assert dart.waits == []
    lines = [execution_safety.PublicFormatter().format(r) for r in caplog.records]
    assert any("code=kr_filings_slot_absent filings_file=kr_filings_2020.parquet" in line for line in lines)


def test_another_writer_in_between_is_not_overwritten(drive):
    other = Dart([filing(7, date(2020, month, 5)) for month in range(1, 13)])

    def intrude(count):
        if count == 2:                      # 1=기준본, 2=교체 직전 대조
            drive.before_download = None
            backfill(other, drive)
    drive.before_download = intrude
    fails("kr_filings_file_changed", backfill, Dart(one_a_month()), drive)
    assert len(drive.rows(2020)) == 12 and "20200505000007" in drive.rows(2020)


def test_unconfirmed_and_altered_uploads_fail(drive, monkeypatch):
    dart = Dart(one_a_month())
    monkeypatch.setattr(drive, "upload", lambda *_: None)
    fails("kr_filings_publish_failed", backfill, dart, drive)
    monkeypatch.setattr(drive, "upload", lambda *_: "synthetic-id")       # 올렸다는데 내용은 옛것
    fails("kr_filings_publish_unverified", backfill, dart, drive)


def test_check_after_saving_never_reads_our_own_copy(drive, monkeypatch):
    """업로드가 됐다고만 하고, 확인용 받기가 조용히 아무것도 안 하면 방금 만든 파일을 보고 통과할 수 있다."""
    real, state = drive.download, {"silent": False}

    def upload(*_):
        state["silent"] = True
        return "synthetic-id"
    monkeypatch.setattr(drive, "upload", upload)
    monkeypatch.setattr(drive, "download", lambda *a: False if state["silent"] else real(*a))
    fails("kr_filings_drive_failed", backfill, Dart(one_a_month()), drive)


def test_damaged_baseline_blocks_before_any_call(drive):
    dart = Dart(one_a_month())
    backfill(dart, drive)
    good = kf.decode((drive.root / "kr_filings_2020.parquet").read_bytes(), 2020)
    dart.waits.clear()
    for body in (b"PAR1", b"", kf.encode(kf.YearFile(2020, {k: {**v, "rcept_dt": date(2019, 1, 1)}
                                                           for k, v in good.rows.items()}))):
        (drive.root / "kr_filings_2020.parquet").write_bytes(body)
        fails("kr_filings_baseline_invalid", backfill, dart, drive)
    assert dart.waits == []


def test_without_drive_the_local_file_is_used(tmp_path, monkeypatch):
    monkeypatch.setattr(kf.config, "LOCAL_DATA_DIR", str(tmp_path))
    kf.run_backfill(2020, upload=False, client=Dart(one_a_month()).client(), now=NOW)
    path = tmp_path / "kr_dart" / "kr_filings_2020.parquet"
    assert len(kf.decode(path.read_bytes(), 2020).rows) == 12
    assert [p.name for p in path.parent.iterdir()] == [path.name]


# ── 읽기 전용·표본 대조 ───────────────────────────────────────────────────────

def test_read_only_never_writes_and_compares_a_company_sample(drive):
    day = date(2020, 3, 30)
    names = ["사업보고서 (2019.12)", "[기재정정]사업보고서 (2019.12)", "[첨부정정]사업보고서 (2019.12)"]
    dart = Dart([filing(n, day, name=name) for n, name in enumerate(names)]
                + [filing(10 + n, day, DELISTED, name=name) for n, name in enumerate(names[1:])]
                + [filing(20, day, PRIVATE)] + other_months())
    result = backfill(dart, drive, plan=True, sample=5)
    assert drive.uploads == 0 and result["saved"] == []
    assert result["sample"] == {"sample_companies": 2, "sample_matched": 2, "sample_window_only": 0,
                                "sample_company_only": 0, "sample_amended": 2, "sample_with_original": 1}


def test_sample_mismatch_that_persists_is_logged_and_fails(drive, caplog):
    dart = Dart(one_a_month() + [filing(n, date(2020, 3, 30), DELISTED, name="[기재정정]사업보고서 (2019.12)")
                                 for n in (2, 3)])
    original = filing(1, date(2020, 3, 30), DELISTED)

    def only_by_company(params, _call):
        if params.get("corp_code"):
            found = [original, *dart.filings[-2:]]
            return {"status": "000", "page_no": 1, "total_count": 3, "total_page": 1, "list": found}
    dart.hook = only_by_company
    with caplog.at_level(logging.INFO):
        fails("kr_filings_sample_mismatch", backfill, dart, drive, plan=True, sample=1)
    metrics = next(r.public_metrics for r in caplog.records if r.getMessage() == "kr_filings_sample_compared")
    assert (metrics["sample_matched"], metrics["sample_company_only"], metrics["sample_with_original"]) == (0, 1, 0)
    assert sum("corp_code" in p for p in dart.lists) == 2


def test_sample_mismatch_that_clears_on_the_second_look_passes(drive):
    dart = Dart(one_a_month() + [filing(n, date(2020, 3, 30), DELISTED, name="[기재정정]사업보고서 (2019.12)")
                                 for n in (2, 3)])
    dart.hook = lambda p, _c: ({"status": "013"} if p.get("corp_code") and not any(
        "corp_code" in earlier for earlier in dart.lists[:-1]) else None)
    assert backfill(dart, drive, plan=True, sample=1)["sample"]["sample_matched"] == 1


# ── 공개 로그 ─────────────────────────────────────────────────────────────────

@pytest.fixture
def restored_logging():
    root, factory = logging.getLogger(), logging.getLogRecordFactory()
    handlers, level = root.handlers[:], root.level
    yield
    for handler in root.handlers:
        handler.close()
    root.handlers[:], root.level = handlers, level
    logging.setLogRecordFactory(factory)


def test_http_library_debug_output_never_reaches_screen_or_log(tmp_path, monkeypatch, capfd, restored_logging):
    """진짜 requests 를 로컬 서버에 대고 상세 로그까지 켠다. 요청 줄에는 키가 들어 있다."""
    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(self.path)
            body = corp_zip() if "corpCode" in self.path else json.dumps({"status": "010", "message": KEY}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass
    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log = tmp_path / "collection.log"
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setattr(kf, "_BASE", f"http://127.0.0.1:{server.server_port}/SECRET-PATH/")
    monkeypatch.setattr(kf, "_now", lambda: NOW)
    monkeypatch.setattr(kf.config, "DART_API_KEY", KEY)
    monkeypatch.setattr(kf.config, "LOCAL_DATA_DIR", str(tmp_path / "local"))
    monkeypatch.setattr(kf, "RETRY_WAITS", (0, 0))
    monkeypatch.setattr(http.client.HTTPConnection, "debuglevel", 1)
    monkeypatch.setattr("sys.argv", ["main.py", "--mode", "kr-filings-backfill", "--year", "2020"])
    noisy = logging.getLogger("urllib3")
    noisy.addHandler(logging.StreamHandler())          # 라이브러리가 따로 단 처리기
    noisy.setLevel(logging.DEBUG)
    try:
        execution_safety.configure_logging(log)
        assert execution_safety.cli_entry(entry.main) == 1
    finally:
        noisy.setLevel(logging.NOTSET)
        noisy.handlers.clear()
        server.shutdown()
        server.server_close()
    # 횟수는 보지 않는다(PC 의 웹 감시 프로그램이 로컬 요청을 되풀이하기도 한다).
    assert {path.split("?")[0].rsplit("/")[-1] for path in seen} == {"corpCode.xml", "list.json"}
    assert all(KEY in path for path in seen)
    screen = capfd.readouterr()
    text = log.read_text(encoding="utf-8")
    assert "external:" in text and "code=kr_filings_key_rejected" in text      # 상세 로그가 실제로 지나갔다
    for output in (text, screen.out, screen.err):
        assert not [s for s in (KEY, "crtfc_key", "SECRET-PATH", "127.0.0.1", "corpCode") if s in output]


def test_public_log_has_no_key_address_company_or_exception_text(tmp_path, monkeypatch, restored_logging):
    """실제 CLI 경로로 돌려 로그 파일 원문을 본다. 원천과 Drive 의 예외에는 키·주소·식별자를 심는다."""
    secrets = [KEY, "opendart", "https://", "crtfc_key", "SECRET-DRIVE-ID", "가상", "900010", "00000001"]
    log = tmp_path / "collection.log"
    drive = Drive(tmp_path / "drive", (2020,))
    dart = Dart(one_a_month(), hook=lambda _p, call: ConnectionError(f"https://opendart?crtfc_key={KEY}") if call > 3 else None)
    monkeypatch.setattr(kf.config, "LOCAL_DATA_DIR", str(tmp_path / "local"))
    monkeypatch.setattr(kf.config, "DART_API_KEY", KEY)
    monkeypatch.setattr(kf, "_now", lambda: NOW)
    real = kf.DartClient
    monkeypatch.setattr(kf, "DartClient", lambda key, budget: real(
        key, budget=budget, get=dart, sleep=dart.waits.append))
    monkeypatch.setattr(drive_uploader, "DriveUploader", lambda **_: drive)
    monkeypatch.setattr("sys.argv", ["main.py", "--mode", "kr-filings-backfill", "--year", "2020", "--upload-drive"])
    execution_safety.configure_logging(log)
    assert execution_safety.cli_entry(entry.main) == 1

    def refuse(*_):
        raise RuntimeError("SECRET-DRIVE-ID https://drive")
    drive.download = refuse
    assert execution_safety.cli_entry(entry.main) == 1
    uploaded = (drive.root / "kr_filings_2020.parquet").read_bytes()
    assert drive.uploads == 1 and not [s for s in (KEY, "crtfc_key", "https://") if s.encode() in uploaded]
    text = log.read_text(encoding="utf-8")
    assert not [secret for secret in secrets if secret in text]
    assert "kr_filings_window_matched filings_from=2020-01-01 filings_to=2020-01-31 filings_rows=1" in text
    assert "operation_failed code=kr_filings_source_failed" in text
    assert "operation_failed code=kr_filings_drive_failed" in text


@pytest.mark.parametrize("mode", ["kr-filings-backfill", "kr-filings-recent"])
def test_dry_run_calls_and_writes_nothing(tmp_path, monkeypatch, mode):
    def refuse(*_args, **_kwargs):
        raise AssertionError("dry-run 이 수집에 들어갔다")
    monkeypatch.setattr(kf, "_run", refuse)
    monkeypatch.setattr(kf, "_open_store", refuse)
    monkeypatch.setattr(kf.config, "LOCAL_DATA_DIR", str(tmp_path / "local"))
    monkeypatch.setattr("sys.argv", ["main.py", "--mode", mode, "--year", "2020", "--upload-drive", "--dry-run"])
    assert entry.main() == 0 and not (tmp_path / "local").exists()


def test_recent_rejects_a_sample_request(tmp_path, monkeypatch):
    monkeypatch.setattr(kf.config, "LOCAL_DATA_DIR", str(tmp_path / "local"))
    monkeypatch.setattr("sys.argv", ["main.py", "--mode", "kr-filings-recent", "--plan", "--sample", "3"])
    fails("kr_filings_arguments_invalid", entry.main)


def test_every_event_and_metric_is_allowed(drive, caplog):
    """허용목록에 없는 이름은 조용히 지워진다 — 쓰는 것이 모두 남는지 본다."""
    dart = Dart([filing(n, date(2020, 3, 30), name="[기재정정]사업보고서 (2019.12)") for n in (1, 2)]
                + other_months())
    with caplog.at_level(logging.INFO):
        backfill(dart, drive, plan=True, sample=1)
        backfill(dart, drive)
        backfill(dart, drive)
    records = [r for r in caplog.records if r.name == kf.logger.name]
    assert Counter(r.getMessage() for r in records)["kr_filings_window_matched"] == 36
    for record in records:
        line = execution_safety.PublicFormatter().format(record)
        assert f" {record.getMessage()} " in line and "kr_filings.py:" in line
        assert all(f" {name}=" in line for name in record.public_metrics)


# ── 빈 파일·다른 수집과의 격리 ─────────────────────────────────────────────────

@pytest.mark.parametrize("year", range(2016, 2031))
def test_committed_slots_are_empty_and_readable(year):
    path = Path(maker.__file__).resolve().parents[1] / "kr_filings_placeholders" / kf.filename(year)
    state = kf.decode(path.read_bytes(), year)
    assert state.rows == {} and state.months == {} and pq.read_schema(path).equals(kf.SCHEMA)


def test_placeholder_tool_never_overwrites(tmp_path):
    """받아 둔 자료가 있는 폴더에 대고 돌려도 0행으로 덮지 않고, 일부만 만들지도 않는다."""
    path = tmp_path / kf.filename(2021)
    path.write_bytes(b"collected")
    with pytest.raises(FileExistsError):
        maker.write(tmp_path, [2020, 2021])
    assert path.read_bytes() == b"collected" and [p.name for p in tmp_path.iterdir()] == [path.name]


def test_placeholder_tool_leaves_nothing_behind_when_it_fails(tmp_path, monkeypatch):
    real = kf.encode
    monkeypatch.setattr(kf, "encode", lambda state: real(state) if state.year < 2022 else 1 / 0)
    with pytest.raises(ZeroDivisionError):
        maker.write(tmp_path, [2021, 2022])
    assert list(tmp_path.iterdir()) == []
    monkeypatch.setattr(kf, "encode", lambda state: real(state) if state.year < 2022 else "not bytes")
    with pytest.raises(TypeError):
        maker.write(tmp_path, [2021, 2022])
    assert list(tmp_path.iterdir()) == []


def test_placeholder_tool_takes_an_iterator_and_repeated_years(tmp_path):
    assert [p.name for p in maker.write(tmp_path, iter([2021, 2022, 2021]))] == [
        "kr_filings_2021.parquet", "kr_filings_2022.parquet"]
    assert len(list(tmp_path.iterdir())) == 2


def test_placeholder_tool_sees_a_broken_link(tmp_path, monkeypatch):
    link = tmp_path / kf.filename(2022)
    monkeypatch.setattr("os.path.lexists", lambda path: Path(path) == link)      # 링크 권한이 없는 PC 에서도 본다
    with pytest.raises(FileExistsError):
        maker.write(tmp_path, [2021, 2022])
    assert list(tmp_path.iterdir()) == []


def test_existing_readers_never_see_the_new_folder(tmp_path, monkeypatch):
    """새 폴더에 다른 형식의 파일이 있어도 kr·kr/financials 기준본 읽기가 그대로 끝난다."""
    from data import financials_db, kr_db
    asked = []

    class Tree(drive_uploader.DriveUploader):
        """실제 조회 코드로 도는 폴더 나무. 이름 조회는 부모 폴더의 직속 자식만 본다."""
        children = {"root": {"kr": "kr", "kr_dart": "dart"}, "kr": {"financials": "fin"},
                    "fin": {"kr_financials_2020.parquet": "file"}, "dart": {"kr_filings_2020.parquet": "filings"}}

        def _list(self, query):
            parent = next(p for p in self.children if f"'{p}' in parents" in query)
            return [{"id": identity, "name": name,
                     "mimeType": drive_uploader.MIME_FOLDER if identity in self.children else "x"}
                    for name, identity in self.children[parent].items()
                    if "name=" not in query or f"name='{name}'" in query]

        def _download_id(self, identity, _name, destination):
            asked.append(identity)
            source = Path(financials_db.__file__).resolve().parents[1] / "kr_financials_placeholders"
            shutil.copyfile(source / "kr_financials_2027.parquet", destination)

    monkeypatch.setattr(financials_db, "_LOCAL_ROOT", tmp_path / "ohlc_db")
    monkeypatch.setattr(kr_db, "_LOCAL_ROOT", tmp_path / "ohlc_db" / "kr")
    tree = Tree(root_folder_id="root")
    financials_db.ensure_drive_baseline("kr", ("financials",), uploader=tree)
    assert asked == ["file"]
    assert kr_db.ensure_year_baselines([2020], download=True, uploader=tree) == {2020: "absent"}
    assert asked == ["file"]


def test_drive_path_is_its_own_top_level_folder():
    from data.kr_filings import config
    others = [path for key, path in config.DRIVE_PATHS.items() if key != "kr_filings"]
    assert config.DRIVE_PATHS["kr_filings"] == "kr_dart"
    assert not [path for path in others if path.split("/")[0] == "kr_dart"]
