"""한국 정기보고서 접수 기록의 연도 슬롯용 빈(0행) parquet 을 만든다 — Drive 에 사람이 한 번 올리는 용도.

서비스 계정은 Drive 에 새 파일을 만들 수 없다(storageQuotaExceeded). 슬롯이 없으면 수집 전에
`kr_filings_slot_absent` 로 멈춘다. 만든 파일을 Drive `[Database] Market Crawling Data/kr_dart/` 에
올리면 이후 SA 가 update 만 한다. 최근분 수집은 전년도 파일도 함께 읽는다.

    python scripts/make_kr_filings_placeholders.py            # 2016~2030 → kr_filings_placeholders/
    python scripts/make_kr_filings_placeholders.py --years 2031

이미 있는 파일이 하나라도 있으면 아무것도 쓰지 않고 실패한다(모은 자료를 0행으로 덮지 않게).
네트워크·Drive 접근 없음(로컬 파일만 쓴다).
"""
import argparse
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT))

from data import kr_filings  # noqa: E402


def write(directory: Path, years) -> list[Path]:
    directory.mkdir(parents=True, exist_ok=True)
    paths = {directory / kr_filings.filename(year): year for year in years}
    existing = [path.name for path in paths if path.exists()]
    if existing:
        raise FileExistsError(f"already exists: {', '.join(existing)}")
    for path, year in paths.items():
        with path.open("xb") as stream:
            stream.write(kr_filings.encode(kr_filings.YearFile(year)))
    return list(paths)


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--years", type=int, nargs="+", default=list(range(kr_filings.FIRST_YEAR, 2031)))
    parser.add_argument("--out", type=Path, default=_ROOT / "kr_filings_placeholders")
    args = parser.parse_args(argv)
    for path in write(args.out, args.years):
        print(path.name)


if __name__ == "__main__":
    main()
