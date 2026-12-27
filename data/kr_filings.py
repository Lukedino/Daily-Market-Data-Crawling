"""
data/kr_filings.py — 한국 정기보고서(사업·반기·분기)의 접수 기록 (2026-12-27)

왜: DART 재무 API 는 늘 마지막 정정본을 준다. 과거 어느 날에 볼 수 있던 재무를 다시 만들려면
정정 전 접수번호가 있어야 한다. 이 모듈은 금액 없이 "무엇이 언제 접수됐나" 만 모은다.

저장: 접수 연도별 parquet. 기본 키는 접수번호 하나다.
  Drive kr_dart/kr_filings_YYYY.parquet            (config.DRIVE_PATHS["kr_filings"])
  로컬  data/local/kr_dart/kr_filings_YYYY.parquet  (--upload-drive 없이 돌릴 때만)

규칙
  1) 정기공시로 받은 행은 버리지 않는다. 상장 여부(listed_state)와 이름 해석 실패(report_kind=unknown)는
     열로 남긴다. 한 번 본 접수번호는 지우지 않고 source_state 만 missing 으로 바꾼다.
  2) 구간은 "원천이 알려 준 건수와 일치" 할 때만 저장한다. 원천이 빠뜨린 것까지 증명하지는 못한다.
  3) 같은 입력이면 파일을 쓰지 않는다. 구간별 완료 지점(through)과 확인 시각(checked_at)은 같은 파일의
     스키마 메타데이터에 둔다. 자료와 한 파일이라 저장이 실패하면 완료 지점도 옮겨지지 않는다.
     완료 지점이 나아가면 행이 그대로여도 쓴다(최근분은 하루 한 번꼴). 확인 시각만 새로워졌으면 쓰지 않는다.
  4) 공개 저장소다. 로그에는 건수·날짜·고정 코드만 남기고 요청 주소(키 포함)와 예외 원문은 남기지 않는다.

열의 뜻과 한계, 켜는 순서는 docs/kr-dart-filings.md.
"""
from __future__ import annotations

import calendar
import hashlib
import io
import json
import logging
import os
import re
import tempfile
import time
import zipfile
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Optional
from xml.parsers import expat

import pyarrow as pa
import pyarrow.parquet as pq

import config

logger = logging.getLogger(__name__)

FIRST_YEAR = 2016
DEFAULT_BUDGET = 5_000          # 한 번 실행의 호출 상한(재시도 포함). 공식 한도가 아니라 운영 예산이다
MAX_BUDGET = 15_000             # 같은 키를 월간 재무 수집이 함께 쓴다(공식 한도는 보통 하루 20,000)
BLACKOUT_DAYS = (1, 2)          # 매달 1~2일(KST)은 월간 재무 수집에 한도를 비워 둔다
OVERLAP_DAYS = 7                # 최근분: 마지막 완료 지점 앞으로 다시 받는 날 수
MAX_RECENT_SPAN_DAYS = 85       # 이보다 오래 멈췄으면 연도 지정 실행으로 메운다
VOLATILE_DAYS = 7               # 끝이 이만큼 가까운 여러 쪽 구간은 전체를 한 번 더 읽어 견준다
PAGE_SIZE = 100
REQUEST_ATTEMPTS = 3
WINDOW_ATTEMPTS = 4             # 바뀔 수 있는 구간은 두 번 같아야 하므로 한 번 어긋나도 끝낼 수 있게
RETRY_WAITS = (5, 20)
CALL_INTERVAL = 0.15
MAX_JSON_BYTES = 4 * 1024 * 1024
MAX_ZIP_BYTES = 32 * 1024 * 1024
MAX_XML_BYTES = 128 * 1024 * 1024
MAX_FILE_ROWS = 500_000
MAX_WINDOW_ROWS = 100_000

_BASE = "https://opendart.fss.or.kr/api/"
_KST = timezone(timedelta(hours=9))
_META_KEY = b"kr_filings_months"

SCHEMA = pa.schema([
    ("rcept_no", pa.string()), ("rcept_dt", pa.date32()), ("corp_code", pa.string()),
    ("stock_code", pa.string()),        # 공시검색 응답의 종목코드
    ("stock_code_map", pa.string()),    # 고유번호 목록의 종목코드(폐지 뒤에도 남는다)
    ("listed_state", pa.string()),      # listed_code / no_code / unknown
    ("corp_name", pa.string()), ("corp_cls", pa.string()), ("report_nm", pa.string()),
    ("rm", pa.string()), ("flr_nm", pa.string()),
    ("report_kind", pa.string()),       # annual / half / quarter / unknown
    ("period_ym", pa.string()), ("is_amendment", pa.bool_()), ("amend_kind", pa.string()),
    ("first_seen_at", pa.timestamp("us", tz="UTC")),
    ("source_state", pa.string()),      # seen / missing
    ("state_changed_at", pa.timestamp("us", tz="UTC")),
])

_DIGITS = {"rcept_no": re.compile(r"[0-9]{14}"), "corp_code": re.compile(r"[0-9]{8}")}
_STOCK = re.compile(r"[0-9A-Z]{6}")
_MONTH = re.compile(r"[0-9]{4}-[0-9]{2}")


class KrFilingsError(RuntimeError):
    """args[0] = 공개 고정 코드(execution_safety._ERROR_CODES)."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


class WindowError(KrFilingsError):
    """그 구간만의 문제. 다른 구간은 계속 받을 수 있다."""


# ══════════════════════════════════════════════════════════════════════════════
# 보고서 이름
# ══════════════════════════════════════════════════════════════════════════════

_KINDS = {"사업": "annual", "반기": "half", "분기": "quarter"}
_BODY = re.compile(r"(사업|반기|분기)보고서\s*\(([0-9]{4})\.(0[1-9]|1[0-2])\)")
_PREFIX = re.compile(r"\[([^\[\]]{1,20})\]\s*")
# 다시 제출된 보고서에 붙는 머리말과, 원래 보고서에 붙는 표시. 첨부추가는 공식 안내로는 "첨부서류가 추가되어 제출" 이지만
# 2016~2026 접수 1,119건 모두 일반 원본이 따로 없고 모두 첫 접수다 — 원본의 이름이 바뀐 것으로 보고 원본으로 센다.
_RESUBMITTED = {"기재정정", "첨부정정", "변경등록", "연장결정", "발행조건확정"}
_MARKED = {"첨부추가", "정정명령부과", "정정제출요구"}


def parse_report_name(name: str) -> dict:
    """이름 → 종류·결산월·정정 여부. 모르는 모양이면 report_kind=unknown, is_amendment=None."""
    rest, prefixes = name.strip(), []
    while match := _PREFIX.match(rest):
        prefixes.append(match.group(1).strip())
        rest = rest[match.end():]
    amend_kind = ",".join(prefixes) or None
    body = _BODY.fullmatch(rest)
    if body is None or not set(prefixes) <= _RESUBMITTED | _MARKED:
        return {"report_kind": "unknown", "period_ym": None, "is_amendment": None, "amend_kind": amend_kind}
    return {"report_kind": _KINDS[body.group(1)], "period_ym": f"{body.group(2)}-{body.group(3)}",
            "is_amendment": bool(set(prefixes) & _RESUBMITTED), "amend_kind": amend_kind}


# ══════════════════════════════════════════════════════════════════════════════
# 원천
# ══════════════════════════════════════════════════════════════════════════════

class DartClient:
    """호출 예산·간격·재시도를 한곳에서 지키는 DART 조회기."""

    def __init__(self, key: str, *, budget: int = DEFAULT_BUDGET, get=None, sleep=time.sleep):
        if not key:
            raise KrFilingsError("kr_filings_key_absent")
        if not 1 <= budget <= MAX_BUDGET:
            raise KrFilingsError("kr_filings_arguments_invalid")
        if get is None:
            import requests
            get = requests.get
        self._key, self._get, self._sleep = key, get, sleep
        self.budget, self.calls = budget, 0

    def _once(self, name, params, limit) -> Optional[bytes]:
        """한 번 부른다. 일시 오류로 볼 것은 None. 예외 원문에는 키가 든 주소가 실리므로 삼킨다."""
        if self.calls >= self.budget:
            raise KrFilingsError("kr_filings_budget_reached")
        self.calls += 1
        self._sleep(CALL_INTERVAL)
        try:
            with self._get(_BASE + name, params={"crtfc_key": self._key, **params},
                           timeout=(5, 60), stream=True, allow_redirects=False) as response:
                if response.status_code != 200:
                    return None
                body = bytearray()
                for chunk in response.iter_content(64 * 1024):
                    body += chunk
                    if len(body) > limit:
                        break
        except Exception:
            return None
        if len(body) > limit:
            raise KrFilingsError("kr_filings_response_too_large")
        return bytes(body)

    @staticmethod
    def _check_status(status) -> bool:
        """000 이면 True, 다시 부를 만하면 False. 다시 불러도 같은 답이면 바로 멈춘다."""
        if status == "000":
            return True
        if status == "020":
            raise KrFilingsError("kr_filings_quota_exceeded")
        if status in {"010", "011", "012", "901"}:
            raise KrFilingsError("kr_filings_key_rejected")
        if status in {"100", "101"}:
            raise KrFilingsError("kr_filings_request_rejected")
        return False

    def _attempts(self):
        for attempt in range(REQUEST_ATTEMPTS):
            if attempt:
                self._sleep(RETRY_WAITS[attempt - 1])
            yield attempt

    def list_page(self, start: date, end: date, page: int, corp_code: Optional[str] = None) -> Optional[dict]:
        """공시검색 한 쪽. 자료 없음(013)은 None. 재시도는 그 쪽을 통째로 대신한다."""
        params = {"bgn_de": f"{start:%Y%m%d}", "end_de": f"{end:%Y%m%d}", "pblntf_ty": "A",
                  "last_reprt_at": "N", "sort": "date", "sort_mth": "asc",
                  "page_no": page, "page_count": PAGE_SIZE}
        if corp_code:
            params["corp_code"] = corp_code
        for _ in self._attempts():
            body = self._once("list.json", params, MAX_JSON_BYTES)
            if body is None:
                continue
            try:
                payload = json.loads(body)
            except (ValueError, RecursionError):
                continue
            if not isinstance(payload, dict) or not isinstance(payload.get("status"), str):
                continue
            if payload["status"] == "013":
                if payload.get("list") or any(payload.get(name) not in (None, 0, "0")
                                              for name in ("total_count", "total_page")):
                    raise WindowError("kr_filings_response_invalid")
                return None
            if self._check_status(payload["status"]):
                return payload
        raise KrFilingsError("kr_filings_source_failed")

    def corp_codes(self) -> dict[str, str]:
        """고유번호 → 종목코드(없으면 빈 문자열). 모든 회사를 담는다."""
        for _ in self._attempts():
            body = self._once("corpCode.xml", {}, MAX_ZIP_BYTES)
            if body is None:
                continue
            if body[:2] == b"PK":
                return parse_corp_zip(body)
            status = re.search(rb"<status>\s*([0-9]{3})\s*</status>", body[:4096])
            if status:
                self._check_status(status.group(1).decode())
        raise KrFilingsError("kr_filings_source_failed")


def parse_corp_zip(body: bytes) -> dict[str, str]:
    """고유번호 ZIP → {고유번호: 종목코드}. 문서형 선언이 있거나 상한을 넘으면 거부한다."""
    result: dict[str, str] = {}
    row: dict[str, str] = {}
    current: list = [None]

    def refuse(*_):
        raise KrFilingsError("kr_filings_corp_list_invalid")

    def opened(tag, _attributes):
        if tag == "list":
            row.clear()
        current[0] = tag if tag in {"corp_code", "stock_code"} else None

    def text(value):
        if current[0]:
            row[current[0]] = row.get(current[0], "") + value
            if len(row[current[0]]) > 64:
                refuse()

    def closed(tag):
        current[0] = None
        if tag != "list":
            return
        corp, stock = row.get("corp_code", "").strip(), row.get("stock_code", "").strip()
        if not _DIGITS["corp_code"].fullmatch(corp) or (stock and not _STOCK.fullmatch(stock)):
            refuse()
        result[corp] = stock or result.get(corp, "")

    parser = expat.ParserCreate()
    # 문자열 검색이 아니라 파서가 알려 주는 선언을 막는다(UTF-16 으로 숨겨도 걸린다).
    parser.StartDoctypeDeclHandler = parser.EntityDeclHandler = parser.ExternalEntityRefHandler = refuse
    parser.StartElementHandler, parser.EndElementHandler = opened, closed
    parser.CharacterDataHandler = text
    try:
        with zipfile.ZipFile(io.BytesIO(body)) as archive:
            members = archive.infolist()
            # zipfile 은 여기 적힌 크기까지만 풀어 준다
            if len(members) != 1 or members[0].file_size > MAX_XML_BYTES:
                refuse()
            with archive.open(members[0]) as stream:
                while chunk := stream.read(1024 * 1024):
                    parser.Parse(chunk, False)
                parser.Parse(b"", True)
    except KrFilingsError:
        raise
    except Exception:
        raise KrFilingsError("kr_filings_corp_list_invalid") from None
    if not any(result.values()):
        refuse()
    return result


def _count(value) -> int:
    if isinstance(value, bool) or not re.fullmatch(r"[0-9]{1,9}", str(value)):
        raise WindowError("kr_filings_response_invalid")
    return int(value)


def _parse_item(item, start: date, end: date) -> dict:
    """응답 한 행을 검사해 원문 열만 뽑는다. 이름의 뜻은 여기서 판단하지 않는다."""
    if not isinstance(item, dict):
        raise WindowError("kr_filings_response_invalid")
    row = {}
    for name in ("rcept_no", "rcept_dt", "corp_code", "stock_code", "corp_name", "corp_cls",
                 "report_nm", "rm", "flr_nm"):
        value = item.get(name)
        value = "" if value is None else value
        if not isinstance(value, str) or len(value) > 1000:
            raise WindowError("kr_filings_response_invalid")
        row[name] = value.strip()
    try:
        if not re.fullmatch(r"[0-9]{8}", row["rcept_dt"]):
            raise ValueError()
        row["rcept_dt"] = datetime.strptime(row["rcept_dt"], "%Y%m%d").date()
    except ValueError:
        raise WindowError("kr_filings_response_invalid") from None
    if (not all(pattern.fullmatch(row[name]) for name, pattern in _DIGITS.items())
            or (row["stock_code"] and not _STOCK.fullmatch(row["stock_code"]))
            or not re.fullmatch(r"[A-Z]?", row["corp_cls"]) or not row["report_nm"]
            or not start <= row["rcept_dt"] <= end):
        raise WindowError("kr_filings_response_invalid")
    return row


def _read_window(client, start, end, corp_code) -> Optional[dict]:
    """구간을 처음부터 끝까지 한 번 읽는다. 쪽끼리 맞지 않거나 번호가 겹치면 None."""
    rows, first, number = {}, None, 1
    while first is None or number <= first[1]:
        payload = client.list_page(start, end, number, corp_code)
        if payload is None:          # 첫 쪽의 "자료 없음" 만 0건이다. 중간 쪽이면 목록이 바뀐 것이다
            return {} if number == 1 else None
        items = payload.get("list")
        head = total, pages = _count(payload.get("total_count")), _count(payload.get("total_page"))
        if not isinstance(items, list) or total > MAX_WINDOW_ROWS or pages != -(-total // PAGE_SIZE):
            raise WindowError("kr_filings_response_invalid")
        first = first or head
        if (_count(payload.get("page_no")) != number or head != first
                or len(items) != min(PAGE_SIZE, total - (number - 1) * PAGE_SIZE)):
            return None
        rows.update((row["rcept_no"], row) for row in (_parse_item(item, start, end) for item in items))
        number += 1
    return rows if rows and len(rows) == first[0] else None


def fetch_window(client, start: date, end: date, *, today: date, corp_code: Optional[str] = None) -> dict:
    """[start, end] 의 접수 기록 {접수번호: 행}. 원천이 알려 준 건수와 다르면 처음부터 다시 받는다.

    아직 바뀔 수 있는 구간이 여러 쪽이면, 잇달아 두 번 읽은 접수번호 집합이 같아야 받아들인다. 쪽을 넘기는
    사이 한 건이 빠지고 한 건이 붙으면 건수는 그대로인 채 엉뚱한 번호가 사라지기 때문이다. 0건도 잇달아 두 번
    확인한다.
    """
    recheck, previous = end >= today - timedelta(days=VOLATILE_DAYS), None
    for attempt in range(WINDOW_ATTEMPTS):
        if attempt:
            client._sleep(RETRY_WAITS[0])
        rows = _read_window(client, start, end, corp_code)
        if rows is None:
            previous = None
        elif rows.keys() == previous or rows and (not recheck or previous is None and len(rows) <= PAGE_SIZE):
            return rows
        else:
            previous = rows.keys()
    raise WindowError("kr_filings_incomplete")


# ══════════════════════════════════════════════════════════════════════════════
# 연도 파일
# ══════════════════════════════════════════════════════════════════════════════

@dataclass
class YearFile:
    year: int
    rows: dict = field(default_factory=dict)       # {접수번호: 행}
    months: dict = field(default_factory=dict)     # {"YYYY-MM": {"through": date, "checked_at": str}}
    digest: Optional[str] = None                   # 읽었을 때의 파일 해시. 로컬 새 파일이면 None

    def through(self) -> Optional[date]:
        return max((entry["through"] for entry in self.months.values()), default=None)


def filename(year: int) -> str:
    return f"kr_filings_{year}.parquet"


def _digest(body: Optional[bytes]) -> Optional[str]:
    return None if body is None else hashlib.sha256(body).hexdigest()


def month_end(day: date) -> date:
    return day.replace(day=calendar.monthrange(day.year, day.month)[1])


def encode(state: YearFile) -> bytes:
    months = {name: {"through": entry["through"].isoformat(), "checked_at": entry["checked_at"]}
              for name, entry in sorted(state.months.items())}
    schema = SCHEMA.with_metadata({_META_KEY: json.dumps(months).encode()} if months else None)
    table = pa.Table.from_pylist([state.rows[key] for key in sorted(state.rows)], schema=schema)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    return buffer.getvalue()


def decode(body: bytes, year: int) -> YearFile:
    """파일을 엄격하게 읽는다. 형식·키·연도·상태가 하나라도 어긋나면 기준본으로 쓰지 않는다."""
    try:
        source = pq.ParquetFile(io.BytesIO(body))
        if source.metadata.num_rows > MAX_FILE_ROWS or not source.schema_arrow.equals(SCHEMA, check_metadata=False):
            raise ValueError()
        items = source.read().to_pylist()
        rows = {item["rcept_no"]: item for item in items}
        if len(rows) != len(items):
            raise ValueError()
        for row in items:
            if (not all(pattern.fullmatch(row[name]) for name, pattern in _DIGITS.items())
                    or row["rcept_dt"].year != year or row["first_seen_at"] is None
                    or row["source_state"] not in {"seen", "missing"}
                    or row["listed_state"] not in {"listed_code", "no_code", "unknown"}
                    or row["report_kind"] not in {*_KINDS.values(), "unknown"}):
                raise ValueError()
        months = {}
        for name, entry in json.loads((source.schema_arrow.metadata or {}).get(_META_KEY, b"{}")).items():
            through = date.fromisoformat(entry["through"])
            if not _MONTH.fullmatch(name) or f"{through:%Y-%m}" != name or through.year != year:
                raise ValueError()
            checked = entry["checked_at"]
            if checked != "" and datetime.fromisoformat(checked).tzinfo is None:
                raise ValueError()
            months[name] = {"through": through, "checked_at": checked}
        return YearFile(year, rows, months, _digest(body))
    except Exception:
        raise KrFilingsError("kr_filings_baseline_invalid") from None


class Store:
    """연도 파일을 읽고, 읽은 뒤 바뀌지 않았을 때만 바꾼다. uploader 가 있으면 Drive 가 정본이다."""

    def __init__(self, directory: Path, today: date, uploader=None):
        self._directory, self._today, self._uploader = Path(directory), today, uploader
        self._remote = config.DRIVE_PATHS["kr_filings"]

    def _read(self, year: int) -> Optional[bytes]:
        if self._uploader is None:
            path = self._directory / filename(year)
            return path.read_bytes() if path.is_file() else None
        # 업로드할 파일과 다른, 비어 있는 자리에 받는다. 같은 자리면 우리가 만든 파일을 보고 통과할 수 있다.
        path = self._directory / "download" / filename(year)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.unlink(missing_ok=True)
        code = "kr_filings_drive_failed"
        try:
            self._uploader.download(self._remote, filename(year), str(path))
            if path.is_file():
                return path.read_bytes()
        except FileNotFoundError:
            code = "kr_filings_slot_absent"
        except Exception:
            pass
        logger.error("kr_filings_file_failed", extra={
            "failure_code": code, "public_metrics": {"filings_file": filename(year)}})
        if code == "kr_filings_slot_absent":
            raise KrFilingsError("kr_filings_slot_absent")
        raise KrFilingsError("kr_filings_drive_failed")

    def load(self, year: int) -> YearFile:
        body = self._read(year)
        state = YearFile(year) if body is None else decode(body, year)
        if (state.through() or date.min) >= self._today:      # 끝나지 않은 날이 완료로 적힌 파일은 믿지 않는다
            raise KrFilingsError("kr_filings_baseline_invalid")
        return state

    def save(self, state: YearFile) -> None:
        """검사한 임시 파일 → 읽을 때와 같은지 확인 → 교체 → 다시 읽어 해시 확인.

        확인과 교체 사이의 아주 짧은 틈은 남는다(Drive 업로드에 조건부 교체를 쓰지 않는다). 작성자를
        워크플로 전용 줄 하나로 묶어 막는다.
        """
        body = encode(state)
        again = decode(body, state.year)
        if (again.rows, again.months) != (state.rows, state.months):
            raise KrFilingsError("kr_filings_stage_invalid")
        if _digest(self._read(state.year)) != state.digest:
            raise KrFilingsError("kr_filings_file_changed")
        self._directory.mkdir(parents=True, exist_ok=True)
        path = self._directory / filename(state.year)
        descriptor, temporary = tempfile.mkstemp(prefix=".filings-", suffix=".tmp", dir=self._directory)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(body)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            Path(temporary).unlink(missing_ok=True)
        if self._uploader is not None:
            try:
                confirmed = self._uploader.upload(str(path), self._remote)
            except Exception:
                confirmed = None
            if not confirmed:
                raise KrFilingsError("kr_filings_publish_failed")
        if _digest(self._read(state.year)) != _digest(body):
            raise KrFilingsError("kr_filings_publish_unverified")
        state.digest = _digest(body)


# ══════════════════════════════════════════════════════════════════════════════
# 합치기
# ══════════════════════════════════════════════════════════════════════════════

def merge_window(state: YearFile, start: date, end: date, fetched: dict, corps: dict, now: datetime) -> None:
    """완결로 받은 구간 하나를 연도 자료에 합친다. 어긋나면 아무것도 바꾸지 않고 실패한다."""
    stored = {key: row for key, row in state.rows.items() if start <= row["rcept_dt"] <= end}
    if not fetched and any(row["source_state"] == "seen" for row in stored.values()):
        raise WindowError("kr_filings_vanished")       # 전에 있던 구간이 0건 — 철회가 아니라 원천 이상으로 본다
    changes = {}
    for key, item in fetched.items():
        old = state.rows.get(key)
        if old and (old["rcept_dt"], old["corp_code"]) != (item["rcept_dt"], item["corp_code"]):
            raise WindowError("kr_filings_conflict")
        # 한 번 확인한 종목코드는 원천이 비워도 지우지 않는다.
        stock = item["stock_code"] or (old["stock_code"] if old else None) or None
        mapped = corps.get(item["corp_code"]) or (old["stock_code_map"] if old else None) or None
        listed = ("listed_code" if stock or mapped else
                  "no_code" if item["corp_code"] in corps else "unknown")
        row = {**item, "stock_code": stock, "stock_code_map": mapped, "listed_state": listed,
               **parse_report_name(item["report_nm"]), "source_state": "seen",
               "first_seen_at": old["first_seen_at"] if old else now,
               "state_changed_at": old["state_changed_at"] if old else None}
        if old and old["source_state"] != "seen":
            row["state_changed_at"] = now
        if old != row:
            changes[key] = {name: row[name] for name in SCHEMA.names}
    for key, row in stored.items():
        if key not in fetched and row["source_state"] == "seen":
            changes[key] = {**row, "source_state": "missing", "state_changed_at": now}
    state.rows.update(changes)


def mark_through(state: YearFile, start: date, end: date) -> None:
    """완료 지점을 옮긴다. 앞이 비면 옮기지 않는다."""
    name = f"{start:%Y-%m}"
    entry = state.months.get(name)
    if entry is None and start.day != 1 or entry and start > entry["through"] + timedelta(days=1):
        return
    if entry is None or end > entry["through"]:
        state.months[name] = {"through": end, "checked_at": entry["checked_at"] if entry else ""}


def _split(start: date, end: date, *, daily: bool) -> list[tuple[date, date]]:
    windows = []
    while start <= end:
        stop = start if daily else min(month_end(start), end)
        windows.append((start, stop))
        start = stop + timedelta(days=1)
    return windows


# ══════════════════════════════════════════════════════════════════════════════
# 실행
# ══════════════════════════════════════════════════════════════════════════════

def _now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def _open_store(upload: bool, uploader, workspace: str, today: date) -> Store:
    if not upload:
        return Store(Path(config.LOCAL_DATA_DIR) / "kr_dart", today)
    if uploader is None:
        from data.drive_uploader import DriveUploader
        uploader = DriveUploader(root_folder_id=config.GDRIVE_OHLC_FOLDER_ID or None)
    # Drive 가 정본이다. 로컬에서 따로 모으던 파일을 덮지 않게 임시 폴더에서 일한다.
    return Store(Path(workspace), today, uploader)


def _needs_write(before: YearFile, after: YearFile) -> bool:
    """행이나 완료 지점이 달라졌을 때만 쓴다. 확인 시각만 새로워진 것은 쓸 이유가 아니다."""
    def points(state):
        return {name: entry["through"] for name, entry in state.months.items()}
    return after.rows != before.rows or points(after) != points(before)


def _report(before: YearFile, after: YearFile, event: str) -> dict:
    touched = [row for key, row in after.rows.items() if before.rows.get(key) != row]
    metrics = {
        "filings_file": filename(after.year), "filings_rows": len(after.rows),
        "filings_added": sum(row["rcept_no"] not in before.rows for row in touched),
        "filings_changed": sum(row["rcept_no"] in before.rows for row in touched),
        "filings_missing": sum(row["source_state"] == "missing" for row in after.rows.values()),
        "filings_unparsed": sum(row["report_kind"] == "unknown" for row in after.rows.values()),
        "filings_unparsed_listed": sum(row["report_kind"] == "unknown" and row["listed_state"] == "listed_code"
                                       for row in after.rows.values()),
        "filings_no_code": sum(row["listed_state"] == "no_code" for row in after.rows.values()),
        "filings_unknown_corp": sum(row["listed_state"] == "unknown" for row in after.rows.values()),
    }
    logger.info(event, extra={"public_metrics": metrics})
    return metrics


def _run(windows, states, store, client, *, now, today, plan, recent, sample=0) -> dict:
    """구간을 차례로 받아 합치고, 끝난 만큼 저장한 뒤 첫 실패를 올린다."""
    before = {year: YearFile(year, dict(state.rows), dict(state.months)) for year, state in states.items()}
    done, collected, failure = [], {}, None
    corps = client.corp_codes()
    for start, end in windows:
        try:
            fetched = fetch_window(client, start, end, today=today)
            others = [state.rows for year, state in states.items() if year != start.year]
            if any(key in rows for rows in others for key in fetched):
                raise KrFilingsError("kr_filings_conflict")
            merge_window(states[start.year], start, end, fetched, corps, now)
            if not fetched and not recent and end == month_end(start):
                raise WindowError("kr_filings_month_empty")     # 끝난 달이 통째로 0건이면 원천 이상으로 본다
        except KrFilingsError as error:
            failure = failure or error
            logger.error("kr_filings_window_failed", extra={"failure_code": error.code, "public_metrics": {
                "filings_from": start.isoformat(), "filings_to": end.isoformat()}})
            # 최근분은 순서대로 이어야 완료 지점에 구멍이 생기지 않는다.
            if recent or not isinstance(error, WindowError):
                break
            continue
        done.append((start, end))
        if fetched or recent:       # 과거분에서 이번 달이 아직 0건이면 자료 없이 완료 지점만 앞서게 하지 않는다
            mark_through(states[start.year], start, end)
        collected.update(fetched)
        logger.info("kr_filings_window_matched", extra={"public_metrics": {
            "filings_from": start.isoformat(), "filings_to": end.isoformat(), "filings_rows": len(fetched)}})

    saved, reports = [], {}
    for year, state in sorted(states.items()):
        touched = {f"{start:%Y-%m}" for start, _ in done if start.year == year}
        if not touched:
            continue
        write = _needs_write(before[year], state)
        reports[year] = _report(before[year], state, "kr_filings_planned" if plan else
                                "kr_filings_checked" if write else "kr_filings_unchanged")
        if plan or not write:
            continue
        for name in touched & set(state.months):
            state.months[name] = {**state.months[name], "checked_at": now.isoformat()}
        store.save(state)
        saved.append(year)
        logger.info("kr_filings_saved", extra={"public_metrics": {"filings_file": filename(year)}})

    result = {"saved": saved, "reports": reports, "windows": len(windows), "windows_done": len(done)}
    if sample and failure is None:
        try:
            result["sample"] = verify_sample(client, collected, windows[0][0], windows[-1][1], sample, today=today)
        except KrFilingsError as error:
            failure = error
    result["calls"] = client.calls
    logger.info("kr_filings_finished", extra={"public_metrics": {
        "filings_calls": client.calls, "filings_windows": len(windows),
        "filings_windows_left": len(windows) - len(done)}})
    if failure is not None:
        raise failure
    return result


def verify_sample(client, collected: dict, start: date, end: date, size: int, *, today: date) -> dict:
    """정정이 여러 번 있는 회사 몇 곳을 회사 지정 조회로 다시 받아 접수번호 집합을 견준다. 건수만 남긴다.

    한 번 더 받아도 다르면 실패다. 정정 전 접수번호가 없는 것은 앞 해에 접수됐을 수 있어 실패로 보지 않는다.
    """
    amended, by_corp, groups = Counter(), {}, {}
    for number, item in collected.items():
        name = parse_report_name(item["report_nm"])
        by_corp.setdefault(item["corp_code"], set()).add(number)
        if name["is_amendment"] is not None:
            key = (item["corp_code"], name["report_kind"], name["period_ym"])
            groups.setdefault(key, []).append(name["is_amendment"])
        amended[item["corp_code"]] += bool(name["is_amendment"])
    chosen = sorted((corp for corp, count in amended.items() if count >= 2),
                    key=lambda corp: (-amended[corp], corp))[:size]
    metrics = Counter({name: 0 for name in (
        "sample_matched", "sample_window_only", "sample_company_only", "sample_amended", "sample_with_original")})
    for corp in chosen:
        for _ in range(2):
            direct = set(fetch_window(client, start, end, today=today, corp_code=corp))
            if direct == by_corp[corp]:
                break
        metrics["sample_matched"] += direct == by_corp[corp]
        metrics["sample_window_only"] += len(by_corp[corp] - direct)
        metrics["sample_company_only"] += len(direct - by_corp[corp])
    for (corp, _, _), flags in groups.items():
        if corp in chosen and any(flags):
            metrics["sample_amended"] += 1                    # 정정이 있는 보고서(회사·종류·결산월)
            metrics["sample_with_original"] += not all(flags)  # 그중 정정 전 접수번호도 받은 것
    result = {"sample_companies": len(chosen), **metrics}
    logger.info("kr_filings_sample_compared", extra={"public_metrics": result})
    if metrics["sample_matched"] != len(chosen):
        raise KrFilingsError("kr_filings_sample_mismatch")
    return result


def _require_finished_months(states: dict, through: date) -> None:
    """완료 지점보다 앞선 달이 하나라도 덜 끝났으면 멈춘다. 최근분은 그 달로 돌아가지 않기 때문이다."""
    for year, state in sorted(states.items()):
        for month in range(1, 13):
            first = date(year, month, 1)
            if first >= through.replace(day=1):
                return
            if state.months.get(f"{first:%Y-%m}", {}).get("through") != month_end(first):
                logger.error("kr_filings_month_unfinished", extra={"public_metrics": {
                    "filings_from": first.isoformat(), "filings_to": month_end(first).isoformat()}})
                raise KrFilingsError("kr_filings_backfill_required")


def _prepare(client, budget):
    return client or DartClient(config.DART_API_KEY, budget=budget)


def run_backfill(year: int, *, upload: bool, plan: bool = False, sample: int = 0, budget: int = DEFAULT_BUDGET,
                 client=None, uploader=None, now: Optional[datetime] = None) -> dict:
    """접수 연도 하나. 덜 끝난 연도면 남은 달만 이어 받고, 다 끝난 연도면 전부 다시 확인한다."""
    now = now or _now()
    today = now.astimezone(_KST).date()
    if (isinstance(year, bool) or not isinstance(year, int) or not FIRST_YEAR <= year <= today.year
            or not 0 <= sample <= 20 or (sample and not plan)):
        raise KrFilingsError("kr_filings_arguments_invalid")
    if today.day in BLACKOUT_DAYS:
        raise KrFilingsError("kr_filings_blackout_day")
    with tempfile.TemporaryDirectory(prefix="kr-filings-") as workspace:
        store = _open_store(upload, uploader, workspace, today)
        state = store.load(year)
        windows = _split(date(year, 1, 1), min(date(year, 12, 31), today - timedelta(days=1)), daily=False)
        pending = [window for window in windows
                   if state.months.get(f"{window[0]:%Y-%m}", {}).get("through") != month_end(window[0])]
        # 읽기 전용은 전체를 본다. 남은 것이 아직 안 끝난 이번 달뿐이면 이어받기가 아니라 재확인이다.
        if not plan and any(end == month_end(start) for start, end in pending):
            windows = pending
        return _run(windows, {year: state}, store, _prepare(client, budget), now=now, today=today,
                    plan=plan, recent=False, sample=sample)


def run_recent(*, upload: bool, overlap: int = OVERLAP_DAYS, plan: bool = False, budget: int = DEFAULT_BUDGET,
               client=None, uploader=None, now: Optional[datetime] = None) -> dict:
    """마지막 완료 지점에서 overlap 일 앞부터 어제(KST)까지 하루씩. 며칠 멈췄어도 비지 않는다.

    오늘 목록은 계속 바뀌므로 받지 않는다. 어제가 든 해와 그 앞 해에서 완료 지점 앞의 달이 모두 끝나 있어야
    한다. 새해 파일이 아직 없으면 앞 해 몫까지 저장한 뒤 실패한다.
    """
    now = now or _now()
    today = now.astimezone(_KST).date()
    if isinstance(overlap, bool) or not isinstance(overlap, int) or not 1 <= overlap <= 60:
        raise KrFilingsError("kr_filings_arguments_invalid")
    with tempfile.TemporaryDirectory(prefix="kr-filings-") as workspace:
        store = _open_store(upload, uploader, workspace, today)
        last = today - timedelta(days=1)
        states, absent = {last.year - 1: store.load(last.year - 1)}, None
        try:
            states[last.year] = store.load(last.year)
        except KrFilingsError as error:
            if error.code != "kr_filings_slot_absent":
                raise
            absent = error
        through = max(filter(None, (state.through() for state in states.values())), default=None)
        if through is None:
            raise KrFilingsError("kr_filings_backfill_required")
        if absent is None and states[last.year].rows.keys() & states[last.year - 1].rows.keys():
            raise KrFilingsError("kr_filings_conflict")
        _require_finished_months(states, through)
        start = max(through - timedelta(days=overlap - 1), date(FIRST_YEAR, 1, 1))
        if (today - start).days > MAX_RECENT_SPAN_DAYS:
            raise KrFilingsError("kr_filings_backfill_required")
        windows = [window for window in _split(start, last, daily=True) if window[0].year in states]
        result = _run(windows, states, store, _prepare(client, budget),
                      now=now, today=today, plan=plan, recent=True)
        if absent:
            raise absent
        return result
