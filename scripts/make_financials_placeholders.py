"""US 재무·US 비율·크립토 비율의 연도 슬롯용 빈(0행) parquet 을 만든다 — Drive 에 사람이 한 번 올리는 용도.

서비스 계정은 Drive 에 새 파일을 만들 수 없다(storageQuotaExceeded). 그해 파일이 없으면 월간 재무의
게시가 `financials_publish_failed` 로 실패한다. 만든 파일을 Drive `[Database] Market Crawling Data/`
아래 같은 이름의 폴더(`us/financials`·`us/ratios`·`crypto/ratios`)에 올리면 이후 SA 가 update 만 한다.

    python scripts/make_financials_placeholders.py            # 2027~2030 → financials_placeholders/
    python scripts/make_financials_placeholders.py --years 2031 2032

네트워크·Drive 접근 없음(로컬 파일만 쓴다).
"""
import argparse
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT))

from data import financials_db  # noqa: E402

SLOTS = (("us", "financials"), ("us", "ratios"), ("crypto", "ratios"))
_TYPES = {"Ticker": pa.string(), "Name": pa.string(), "Sector": pa.string(), "Industry": pa.string(),
          "PeriodDate": pa.date32(), "SnapDate": pa.date32(), "Year": pa.int64(), "Quarter": pa.int64(),
          **dict.fromkeys(financials_db._RATIOS_DATE_COLS, pa.date32()),
          **dict.fromkeys(financials_db._RATIOS_TEXT_COLS, pa.string())}


def write(directory: Path, years) -> list[Path]:
    paths = []
    for market, kind in SLOTS:
        folder = directory / market / kind
        folder.mkdir(parents=True, exist_ok=True)
        schema = pa.schema([(c, _TYPES.get(c, pa.float64())) for c in financials_db._columns(kind)])
        for year in years:
            path = folder / f"{market}_{kind}_{year}.parquet"
            pq.write_table(schema.empty_table(), str(path), compression="snappy")
            paths.append(path)
    return paths


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--years", type=int, nargs="+", default=list(range(2027, 2031)))
    parser.add_argument("--out", type=Path, default=_ROOT / "financials_placeholders")
    args = parser.parse_args(argv)
    for path in write(args.out, args.years):
        print(path.relative_to(args.out).as_posix())


if __name__ == "__main__":
    main()
