"""KR 지수 연도 슬롯용 빈(0행) parquet 을 만든다 — Drive 에 사람이 한 번 올리는 용도.

서비스 계정은 Drive 에 새 파일을 만들 수 없다(storageQuotaExceeded). `kr_index` 수집은
연도 슬롯이 Drive 에 없으면 수집 전에 `kr_index_slot_absent` 로 멈춘다. 이 스크립트가 만든
파일을 Drive `[Database] Market Crawling Data/kr_index/` 폴더에 업로드하면 이후 SA 가 update 만 한다.

    python scripts/make_kr_index_placeholders.py            # 2024~2030 → kr_index_placeholders/
    python scripts/make_kr_index_placeholders.py --years 2031 2032

네트워크·Drive 접근 없음(로컬 파일만 쓴다).
"""
import argparse
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT))

from data import kr_index  # noqa: E402

SCHEMA = pa.schema([("Ticker", pa.string()), ("Date", pa.date32())]
                   + [(name, pa.float64()) for name in kr_index._SCHEMA_COLS[2:]])


def write(directory: Path, years) -> list[Path]:
    directory.mkdir(parents=True, exist_ok=True)
    paths = []
    for year in years:
        path = directory / f"{kr_index.MARKET}_{year}.parquet"
        pq.write_table(SCHEMA.empty_table(), str(path), compression="snappy")
        paths.append(path)
    return paths


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--years", type=int, nargs="+", default=list(range(2024, 2031)))
    parser.add_argument("--out", type=Path, default=_ROOT / "kr_index_placeholders")
    args = parser.parse_args(argv)
    for path in write(args.out, args.years):
        print(path.name)


if __name__ == "__main__":
    main()
