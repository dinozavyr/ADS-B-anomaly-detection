#!/usr/bin/env python3
"""
ADS-B Data Pipeline

Downloads ADS-B globe history archives from the adsblol GitHub repository for a
specified date range, stores the split tar parts locally, then streams them into
Parquet files organized by date.

Archive layout on disk:
  $S3_BASE/zip/
    2024-01-01/
      v2024.01.01-planes-readsb-prod-0.tar.aa
      v2024.01.01-planes-readsb-prod-0.tar.ab
      ...

Parquet output:
  $S3_BASE/parquet/
    2024-01-01/
      prod.parquet

Usage:
    python adsb-pipeline.py --start=2024-01-01 --end=2024-01-07
    python adsb-pipeline.py --start=2024-01-01 --end=2024-01-07 --env=staging
    python adsb-pipeline.py --start=2024-01-01 --end=2024-01-07 --no-download
    python adsb-pipeline.py --start=2024-01-01 --end=2024-01-07 --no-convert
"""

import datetime
import getopt
import io
import json
import logging
import os
import string
import sys
import tarfile
import types
import zlib

from dotenv import load_dotenv

load_dotenv()
from multiprocessing import Pool, cpu_count
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from tqdm import tqdm

# ── Constants ─────────────────────────────────────────────────────────────────

S3_BASE     = os.getenv("S3_BASE", "s3://bucket/adsb-data")
ZIP_DIR     = Path(S3_BASE) / "zip"
PARQUET_DIR = Path(S3_BASE) / "parquet"

# GitHub Releases URL pattern.
# Tag:   v{date_dot}-planes-readsb-{env}-0
# Files: v{date_dot}-planes-readsb-{env}-0.tar.aa, .tar.ab, ...
GITHUB_BASE      = "https://github.com/adsblol/globe_history_{year}/releases/download"
RELEASE_TEMPLATE = "v{date_dot}-planes-readsb-{env}-0"

DOWNLOAD_CHUNK   = 1024 * 1024   # 1 MB per HTTP chunk
BATCH_ROWS       = 100_000        # rows buffered before each parquet write

# Fixed output schema – 'extras' captures any per-point nested dict as JSON.
SCHEMA = pa.schema([
    pa.field("icao",      pa.string()),
    pa.field("reg",       pa.string()),
    pa.field("type",      pa.string()),
    pa.field("desc",      pa.string()),
    pa.field("noRegData", pa.bool_()),
    pa.field("timestamp", pa.float64()),
    pa.field("lat",       pa.float64()),
    pa.field("lon",       pa.float64()),
    pa.field("altitude",  pa.float64()),
    pa.field("on_ground", pa.bool_()),
    pa.field("speed",     pa.float64()),
    pa.field("heading",   pa.float64()),
    pa.field("flags",     pa.int64()),
    pa.field("extras",    pa.string()),
])

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

def date_range(start: datetime.date, end: datetime.date):
    d = start
    while d <= end:
        yield d
        d += datetime.timedelta(days=1)


def dotted(d: datetime.date) -> str:
    """Return date formatted as YYYY.MM.DD (adsblol release convention)."""
    return d.strftime("%Y.%m.%d")


def split_suffixes():
    """Generate alphabetic split suffixes: aa, ab, ..., az, ba, ..."""
    for a in string.ascii_lowercase:
        for b in string.ascii_lowercase:
            yield a + b


def _download_one(url: str, local: Path, session: requests.Session) -> bool:
    """Download url → local. Returns True on success, False on 404."""
    if local.exists():
        return True
    try:
        resp = session.get(url, stream=True, allow_redirects=True, timeout=120)
        if resp.status_code == 404:
            return False
        resp.raise_for_status()
        local.parent.mkdir(parents=True, exist_ok=True)
        total = int(resp.headers.get("content-length", 0))
        with open(local, "wb") as f, tqdm(
            total=total, unit="B", unit_scale=True, desc=local.name, leave=False
        ) as bar:
            for chunk in resp.iter_content(DOWNLOAD_CHUNK):
                f.write(chunk)
                bar.update(len(chunk))
        logger.info(f"Downloaded {local.name}  ({local.stat().st_size / 1024**2:.1f} MB)")
        return True
    except requests.RequestException as e:
        logger.error(f"Download failed {url}: {e}")
        local.unlink(missing_ok=True)
        return False


def download_date(date: datetime.date, env: str, zip_dir: Path) -> list[Path]:
    """Download all split tar parts for date + environment. Returns local paths."""
    date_dot = dotted(date)
    release  = RELEASE_TEMPLATE.format(date_dot=date_dot, env=env)
    base_url = f"{GITHUB_BASE.format(year=date.year)}/{release}"
    local_dir = zip_dir / date.strftime("%Y-%m-%d")

    parts = []
    with requests.Session() as session:
        for suffix in split_suffixes():
            filename = f"{release}.tar.{suffix}"
            local    = local_dir / filename
            if _download_one(f"{base_url}/{filename}", local, session):
                parts.append(local)
            else:
                break   # 404 → no more parts for this release

    if not parts:
        logger.warning(f"No archives found for {date}  env={env}")
    return parts


def decode_content(raw: bytes) -> dict | None:
    """Try gzip, zlib deflate, then plain-JSON decode of a trace file."""
    for decompress in (
        lambda b: zlib.decompress(b, 16 + zlib.MAX_WBITS),   # gzip
        lambda b: zlib.decompress(b),                          # deflate
        lambda b: b,                                            # plain
    ):
        try:
            return json.loads(decompress(raw).decode("utf-8"))
        except Exception:
            continue
    return None


def _f(v) -> float | None:
    if v is None or v == "ground":
        return None
    try:
        return float(v)
    except (ValueError, TypeError):
        return None


def _bool(v) -> bool | None:
    if v is None:
        return None
    return bool(v)


def flatten_trace(data: dict) -> list[dict]:
    """
    Flatten a readsb trace JSON object into a list of row dicts.

    Trace entry format:
        [time_offset, lat, lon, alt_or_"ground", gs, track, flags, {extras_dict}]
    where time_offset is seconds from the base timestamp.
    """
    base_ts = data.get("timestamp")
    base = {
        "icao":      data.get("icao"),
        "reg":       data.get("r"),
        "type":      data.get("t"),
        "desc":      data.get("desc"),
        "noRegData": _bool(data.get("noRegData")),
    }
    rows = []
    for entry in data.get("trace", []):
        if not entry:
            continue
        row = base.copy()

        offset = entry[0] if len(entry) > 0 else None
        row["timestamp"] = (base_ts + offset) if (base_ts is not None and offset is not None) else base_ts

        row["lat"]      = _f(entry[1] if len(entry) > 1 else None)
        row["lon"]      = _f(entry[2] if len(entry) > 2 else None)

        alt = entry[3] if len(entry) > 3 else None
        row["altitude"]  = _f(alt)
        row["on_ground"] = alt in (None, "ground")

        row["speed"]   = _f(entry[4] if len(entry) > 4 else None)
        row["heading"] = _f(entry[5] if len(entry) > 5 else None)

        flags = entry[6] if len(entry) > 6 else None
        try:
            row["flags"] = int(flags) if flags is not None else None
        except (ValueError, TypeError):
            row["flags"] = None

        # Nested extras dict (index 7 in the readsb trace format)
        extras = {}
        for idx in (7, 8):
            if len(entry) > idx and isinstance(entry[idx], dict):
                extras = entry[idx]
                break
        row["extras"] = json.dumps(extras) if extras else None

        rows.append(row)
    return rows


def _decode_member(content: bytes) -> list[dict]:
    """Worker: decode one trace file blob and return flattened rows."""
    data = decode_content(content)
    return flatten_trace(data) if data else []


class _CatStream(io.RawIOBase):
    """Concatenate multiple split-tar part files into one sequential stream."""

    def __init__(self, paths: list[Path]):
        self._handles = [open(p, "rb") for p in paths]
        self._idx = 0

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        while self._idx < len(self._handles):
            n = self._handles[self._idx].readinto(b)
            if n:
                return n
            self._handles[self._idx].close()
            self._idx += 1
        return 0   # EOF


def _iter_tar_contents(parts: list[Path]):
    """Generator: yield raw bytes of every file member from split tar parts."""
    stream = io.BufferedReader(_CatStream(parts))
    with tarfile.open(fileobj=stream, mode="r|*") as tar:
        for member in tar:
            if not member.isfile():
                continue
            f = tar.extractfile(member)
            if f is not None:
                yield f.read()


def _flush(batch: list[dict], writer: pq.ParquetWriter) -> int:
    """Write batch to parquet writer. Returns row count written."""
    if not batch:
        return 0
    df    = pd.DataFrame(batch, columns=[f.name for f in SCHEMA])
    table = pa.Table.from_pandas(df, schema=SCHEMA, preserve_index=False)
    writer.write_table(table)
    return len(table)


def process_to_parquet(
    date: datetime.date,
    env: str,
    zip_dir: Path,
    parquet_dir: Path,
    pool: Pool,
) -> Path | None:
    """
    Stream split tar parts for date+env; decode trace files in parallel across
    all worker processes; write results to parquet.
    Returns output path on success, None on failure.
    """
    date_str = date.strftime("%Y-%m-%d")
    date_dot = dotted(date)
    release  = RELEASE_TEMPLATE.format(date_dot=date_dot, env=env)

    parts = sorted((zip_dir / date_str).glob(f"{release}.tar.*"))
    if not parts:
        logger.warning(f"No downloaded parts for {release}")
        return None

    out_dir  = parquet_dir / date_str
    out_path = out_dir / f"{env}.parquet"
    if out_path.exists():
        logger.info(f"Already converted: {out_path}")
        return out_path

    logger.info(f"Converting {release}  ({len(parts)} part(s)) → {out_path.name}")
    out_dir.mkdir(parents=True, exist_ok=True)

    total_rows    = 0
    decode_errors = 0
    batch: list[dict] = []

    try:
        with pq.ParquetWriter(out_path, SCHEMA) as writer:
            # Main thread streams the tar; workers decode+flatten in parallel.
            for rows in tqdm(
                pool.imap_unordered(_decode_member, _iter_tar_contents(parts)),
                desc=release,
                unit="files",
            ):
                if not rows:
                    decode_errors += 1
                    continue
                batch.extend(rows)
                if len(batch) >= BATCH_ROWS:
                    total_rows += _flush(batch, writer)
                    batch.clear()
            total_rows += _flush(batch, writer)

    except Exception as e:
        logger.error(f"Error converting {release}: {e}")
        out_path.unlink(missing_ok=True)
        return None

    if total_rows == 0:
        logger.warning(f"No rows extracted from {release}")
        out_path.unlink(missing_ok=True)
        return None

    size_mb = out_path.stat().st_size / 1024**2
    logger.info(
        f"Wrote {out_path}  —  {total_rows:,} rows  "
        f"{size_mb:.1f} MB  {decode_errors} decode errors"
    )
    return out_path


def _usage() -> None:
    print(
        "Usage: adsb-pipeline.py -s YYYY-MM-DD -e YYYY-MM-DD [OPTIONS]\n"
        "\n"
        "Required:\n"
        "  -s, --start=YYYY-MM-DD    Start date (inclusive)\n"
        "  -e, --end=YYYY-MM-DD      End date (inclusive)\n"
        "\n"
        "Options:\n"
        "  -E, --env=ENV             Data environment: prod, staging, mlatonly  [prod]\n"
        "  -w, --workers=N           Parallel decode workers  [cpu_count-1]\n"
        "  -D, --no-download         Skip download; convert already-downloaded archives only\n"
        "  -C, --no-convert          Download only; skip parquet conversion\n"
        "  -z, --zip-dir=PATH        Directory for downloaded tar parts\n"
        "  -p, --parquet-dir=PATH    Directory for parquet output\n"
        "  -h, --help                Show this help and exit\n",
        file=sys.stderr,
    )


def parse_args() -> types.SimpleNamespace:
    try:
        opts, _ = getopt.getopt(
            sys.argv[1:],
            "hs:e:E:w:DCz:p:",
            ["help", "start=", "end=", "env=", "workers=",
             "no-download", "no-convert", "zip-dir=", "parquet-dir="],
        )
    except getopt.GetoptError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        _usage()
        sys.exit(2)

    start       = None
    end         = None
    env         = "prod"
    workers     = max(1, cpu_count() - 1)
    no_download = False
    no_convert  = False
    zip_dir     = ZIP_DIR
    parquet_dir = PARQUET_DIR

    for opt, val in opts:
        if opt in ("-h", "--help"):
            _usage()
            sys.exit(0)
        elif opt in ("-s", "--start"):
            start = datetime.date.fromisoformat(val)
        elif opt in ("-e", "--end"):
            end = datetime.date.fromisoformat(val)
        elif opt in ("-E", "--env"):
            if val not in ("prod", "staging", "mlatonly"):
                print(f"Error: --env must be one of: prod, staging, mlatonly", file=sys.stderr)
                sys.exit(2)
            env = val
        elif opt in ("-w", "--workers"):
            workers = int(val)
        elif opt in ("-D", "--no-download"):
            no_download = True
        elif opt in ("-C", "--no-convert"):
            no_convert = True
        elif opt in ("-z", "--zip-dir"):
            zip_dir = Path(val)
        elif opt in ("-p", "--parquet-dir"):
            parquet_dir = Path(val)

    if start is None:
        print("Error: --start is required", file=sys.stderr)
        sys.exit(2)
    if end is None:
        print("Error: --end is required", file=sys.stderr)
        sys.exit(2)

    return types.SimpleNamespace(
        start=start,
        end=end,
        env=env,
        workers=workers,
        no_download=no_download,
        no_convert=no_convert,
        zip_dir=zip_dir,
        parquet_dir=parquet_dir,
    )


def main() -> None:
    args = parse_args()
    zip_dir     = args.zip_dir
    parquet_dir = args.parquet_dir

    zip_dir.mkdir(parents=True, exist_ok=True)
    parquet_dir.mkdir(parents=True, exist_ok=True)

    dates = list(date_range(args.start, args.end))
    logger.info(f"Date range: {args.start} → {args.end}  ({len(dates)} day(s))  env={args.env}")

    if not args.no_download:
        for date in tqdm(dates, desc="Downloading dates"):
            download_date(date, args.env, zip_dir)

    if args.no_convert:
        return

    ok = 0
    with Pool(processes=args.workers) as pool:
        for date in tqdm(dates, desc="Dates", unit="day"):
            result = process_to_parquet(date, args.env, zip_dir, parquet_dir, pool)
            if result is not None:
                ok += 1

    logger.info(f"Done: {ok}/{len(dates)} dates converted to parquet")


if __name__ == "__main__":
    main()
