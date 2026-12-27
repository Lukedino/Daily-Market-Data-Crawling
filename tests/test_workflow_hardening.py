"""공개 저장소 워크플로 보강 (2026-W50 보안 점검 dmdc #1).

1. 액션은 커밋 SHA 로 고정하고 버전은 주석으로 남긴다. 갱신은 Dependabot(월 1회·PR 1개·메이저 무시).
2. workflow_dispatch 입력은 `run:` 스크립트에 직접 보간하지 않는다. env 로 받아 허용값을 확인하고
   배열 인자로 넘긴다 — 입력 타입이 바뀌어도 셸 주입 지점이 되지 않게.
3. 공개 저장소 아티팩트는 로그인한 누구나 받는다. 업로드에는 보존 기간(14일 이하)을 명시한다.

PyYAML 을 쓰지 않는다(test_workflow_artifact_guard.py 머리말 참고). 스텝은 들여쓰기로만 가른다.
"""
from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from test_workflow_artifact_guard import WORKFLOW_DIR, _files, _indent, _steps

PIN = re.compile(r"^[\w.-]+/[\w.-]+@[0-9a-f]{40} # v\d+(?:\.\d+)*$")
MAX_RETENTION_DAYS = 14


def _run_blocks(text: str) -> list[list[str]]:
    """각 스텝의 `run:` 본문(같은 줄 + 더 깊게 들여 쓴 줄)."""
    result = []
    for block in _steps(text):
        for index, line in enumerate(block):
            stripped = line.strip()
            if not (stripped.startswith("run:") or stripped.startswith("- run:")):
                continue
            body = [line]
            for following in block[index + 1:]:
                if following.strip() and _indent(following) <= _indent(line):
                    break
                body.append(following)
            result.append(body)
    return result


def _run_script(path: Path, step_name: str) -> str:
    for block in _steps(path.read_text(encoding="utf-8")):
        if block[0].strip() == f"- name: {step_name}":
            for body in _run_blocks("steps:\n" + "\n".join(block)):
                lines = body[1:]
                width = min(_indent(line) for line in lines if line.strip())
                return "\n".join(line[width:] for line in lines) + "\n"
    raise AssertionError(f"{path.name}: {step_name} 스텝의 run 본문을 못 찾았다")


@pytest.mark.parametrize("path", _files(), ids=lambda p: p.name)
def test_every_action_is_pinned_to_a_full_sha_with_version_comment(path):
    uses = re.findall(r"^\s*(?:-\s*)?uses:\s*(.+)$", path.read_text(encoding="utf-8"), re.M)
    assert uses, f"{path.name}: uses 가 없다"
    for value in uses:
        assert PIN.fullmatch(value.strip()), f"{path.name}: {value.strip()}"


def test_dependabot_updates_actions_monthly_with_one_pr_and_no_major():
    text = (WORKFLOW_DIR.parent / "dependabot.yml").read_text(encoding="utf-8")
    assert 'package-ecosystem: "github-actions"' in text
    assert 'interval: "monthly"' in text
    assert "open-pull-requests-limit: 1" in text
    assert "version-update:semver-major" in text


@pytest.mark.parametrize("path", _files(), ids=lambda p: p.name)
def test_run_scripts_never_interpolate_expressions(path):
    """`${{ }}` 는 셸이 보기 전에 치환된다. 입력·이벤트 값은 env 로만 넘긴다."""
    blocks = _run_blocks(path.read_text(encoding="utf-8"))
    assert blocks, f"{path.name}: run 스텝을 못 찾았다"
    for body in blocks:
        assert not [line for line in body if "${{" in line], f"{path.name}: {body[0].strip()}"


def test_run_block_reader_sees_the_old_interpolation():
    old = ("steps:\n      - name: Financials Update\n        run: |\n"
           "          ARGS=\"--market ${{ inputs.market || 'all' }}\"\n          python main.py $ARGS\n")
    assert any("${{" in line for body in _run_blocks(old) for line in body)


@pytest.mark.parametrize("path", _files(), ids=lambda p: p.name)
def test_artifact_uploads_have_short_retention(path):
    uploads = [b for b in _steps(path.read_text(encoding="utf-8")) if "upload-artifact" in " ".join(b)]
    for block in uploads:
        days = [int(m) for m in re.findall(r"retention-days:\s*(\d+)", "\n".join(block))]
        assert days and 1 <= days[0] <= MAX_RETENTION_DAYS, f"{path.name}: retention-days 없음/과다"


# ── 입력 처리 스크립트를 실제 bash 로 돌려 인자 전달을 확인한다(가짜 python 함수) ──────────────

BASH = shutil.which("bash")


def _execute(script: str, env: dict[str, str]) -> subprocess.CompletedProcess:
    fake = "python() { printf 'ARG<%s>\\n' \"$@\"; }\n"
    environ = {"PATH": os.environ.get("PATH", ""), **env}
    for key in ("SYSTEMROOT", "WINDIR"):
        if key in os.environ:
            environ[key] = os.environ[key]
    return subprocess.run([BASH, "-c", fake + script], env=environ, capture_output=True, text=True,
                          encoding="utf-8", timeout=30)


def _args(done: subprocess.CompletedProcess) -> list[str]:
    return re.findall(r"ARG<(.*)>", done.stdout)


@pytest.mark.skipif(BASH is None, reason="bash 없음")
@pytest.mark.parametrize("market,dry_run,expected", [
    ("all", "false", ["main.py", "--mode", "financials-update", "--upload-drive", "--market", "all"]),
    ("kr", "true", ["main.py", "--mode", "financials-update", "--upload-drive", "--market", "kr", "--dry-run"]),
])
def test_financials_update_passes_inputs_as_array_arguments(market, dry_run, expected):
    script = _run_script(WORKFLOW_DIR / "financials-update.yml", "Financials Update")
    done = _execute(script, {"MARKET": market, "DRY_RUN": dry_run})
    assert done.returncode == 0, done.stderr
    assert _args(done) == expected


@pytest.mark.skipif(BASH is None, reason="bash 없음")
@pytest.mark.parametrize("market", ["us; touch pwned", "$(id)", "", "US", "all --dry-run"])
def test_financials_update_rejects_values_outside_the_choice_list(market):
    script = _run_script(WORKFLOW_DIR / "financials-update.yml", "Financials Update")
    done = _execute(script, {"MARKET": market, "DRY_RUN": "false"})
    assert done.returncode != 0
    assert _args(done) == []


@pytest.mark.skipif(BASH is None, reason="bash 없음")
@pytest.mark.parametrize("step,mode", [("KR Daily Snapshot", "kr-daily"), ("KR Index Daily", "kr-index-daily")])
@pytest.mark.parametrize("dry_run", ["false", "true", "$(id)"])
def test_kr_daily_dry_run_flag_is_only_added_for_literal_true(step, mode, dry_run):
    script = _run_script(WORKFLOW_DIR / "kr-daily.yml", step)
    done = _execute(script, {"DRY_RUN": dry_run})
    assert done.returncode == 0, done.stderr
    expected = ["main.py", "--mode", mode, "--upload-drive"] + (["--dry-run"] if dry_run == "true" else [])
    assert _args(done) == expected


@pytest.mark.skipif(BASH is None, reason="bash 없음")
@pytest.mark.parametrize("mode,year,read_only,sample,expected", [
    ("backfill", "2019", "true", "5", ["--mode", "kr-filings-backfill", "--upload-drive", "--year", "2019",
                                       "--sample", "5", "--plan"]),
    ("backfill", "2019", "false", "0", ["--mode", "kr-filings-backfill", "--upload-drive", "--year", "2019",
                                        "--sample", "0"]),
    ("recent", "", "false", "0", ["--mode", "kr-filings-recent", "--upload-drive"]),
    ("recent", "", "", "0", ["--mode", "kr-filings-recent", "--upload-drive", "--plan"]),   # 모르는 값은 읽기 전용
    ("backfill", "", "true", "0", None), ("backfill", "2019; id", "true", "0", None),
    ("$(id)", "2019", "true", "0", None), ("backfill", "2019", "true", "1; id", None),
    ("recent", "x", "false", "x", ["--mode", "kr-filings-recent", "--upload-drive"]),   # 쓰지 않는 입력은 보지 않는다
])
def test_kr_filings_input_handling(mode, year, read_only, sample, expected):
    script = _run_script(WORKFLOW_DIR / "kr-filings.yml", "KR Filings")
    done = _execute(script, {"MODE": mode, "YEAR": year, "READ_ONLY": read_only, "SAMPLE": sample})
    assert (done.returncode == 0) == (expected is not None), done.stderr
    assert _args(done) == (["main.py", *expected] if expected else [])


def test_kr_filings_runs_daily_and_has_its_own_writer_line():
    """매일 07:40 KST 한 번만 예약하고, 시세 수집이 기다리는 줄에 서지 않는다."""
    lines = (WORKFLOW_DIR / "kr-filings.yml").read_text(encoding="utf-8").splitlines()
    active = [line.strip() for line in lines if not line.strip().startswith("#")]
    assert "workflow_dispatch:" in active and "schedule:" in active
    crons = [line.split("#")[0].strip() for line in active if line.startswith("- cron:")]
    assert crons == ["- cron: '40 22 * * *'"]
    # 예약에는 입력이 없다. 그때 최근분·쓰기로 정해지지 않으면 과거분이 돌거나 저장 없이 조용히 끝난다.
    env = {key: value.strip() for key, _, value in (line.partition(":") for line in active)}
    assert env["MODE"] == "${{ inputs.mode || 'recent' }}"
    assert env["READ_ONLY"] == "${{ github.event_name == 'schedule' && 'false' || inputs.read_only }}"
    assert env["YEAR"] == "${{ inputs.year }}" and env["SAMPLE"] == "${{ inputs.sample || '0' }}"
    assert "group: daily-market-kr-filings-writer" in active and "cancel-in-progress: false" in active
    assert "queue: max" in active  # 과거분을 여러 번 걸어 둔 사이 예약이 들어와도 기다리던 실행이 취소되지 않게


def test_full_drive_oauth_issuance_script_is_gone():
    """Drive 전체 범위 OAuth 토큰을 새로 발급하던 예전 스크립트를 없앤다(2026-W50 낮음 setup_oauth.py:29).
    운영은 서비스 계정만 쓴다. 이미 발급된 토큰의 폐기는 사용자 조치(C5)다."""
    root = WORKFLOW_DIR.parent.parent
    assert not (root / "scripts" / "setup_oauth.py").exists()
    for path in list(root.glob("*.py")) + list((root / "data").glob("*.py")) + list((root / "scripts").glob("*.py")):
        assert "setup_oauth" not in path.read_text(encoding="utf-8"), path.name
