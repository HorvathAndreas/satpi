#!/usr/bin/env python3
"""satpi – Import reception JSON data into SQLite database
Primary Key Structure: pass_id (YYYY-MM-DD_HH-MM-SS_SATELLITE_NAME)

Fills all 28 pass_header columns with reception data and calculated metrics:
  - Culmination point detection (highest elevation azimuth/elevation)
  - Deframer sync analysis (first sync delay, total synced seconds, sync drops)
  - SNR/BER statistics (median values from synced samples only)
  - Peak SNR calculation
  - Sample counting and visibility filtering

Author: Andreas Horvath
Project: satpi
"""

import argparse
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Tuple, Optional
import re

sys.path.insert(0, str(Path(__file__).parent.parent / "lib"))
from read_config import read_config, ConfigError
from satpi_util import resolve_config_path


def draw_progress_bar(current: int, total: int, width: int = 20) -> str:
    """Draw a fixed-width progress bar using ASCII characters.

    Args:
        current: Current count
        total: Total count
        width: Bar width in characters (default: 20)

    Returns: Progress bar string like "[##########..........] 10/20"
    """
    if total == 0:
        percent = 0
    else:
        percent = current / total

    filled = int(width * percent)
    bar = "=" * filled + "-" * (width - filled)
    return f"[{bar}] {current}/{total}"


def utc_now_iso() -> str:
    """Get current UTC time in ISO format."""
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_args():
    """Parse command line arguments."""
    if len(sys.argv) == 1:
        sys.argv.append('--help')

    parser = argparse.ArgumentParser(
        description="Import satellite reception data from reception.json files into SQLite database. Fills all pass_header columns with calculated metrics from sample data.",
        epilog="""
WHAT IT DOES:
  - Reads reception.json files from pass directories in output_dir
  - Generates pass_id from (pass_date, pass_start_time, satellite)
  - Calculates metrics from sample data:
    * Culmination point (highest elevation azimuth/elevation)
    * Deframer sync timing (first sync, total synced seconds, sync drops)
    * SNR/BER statistics (medians from synced samples only)
  - Checks for duplicates using pass_id (prevents double imports)
  - Stores data in SQLite with all 27 pass_header columns populated
  - Saves detailed sample metrics (SNR, BER, azimuth, elevation, etc.)

INPUT:
  Single pass:  python3 import_to_db.py --pass-id 2026-05-05_15-26-38_METEOR-M2_4
  All files:    python3 import_to_db.py --all

OUTPUT:
  SQLite database: reception.db (2 tables)
    * pass_header  - Pass summary (28 columns) with pass_id PRIMARY KEY and all calculated metrics
    * pass_detail  - Per-sample telemetry linked via pass_id foreign key

REQUIRED CONFIG:
  [paths] reception_db_file    - Database path (e.g., results/database/reception.db)
  [paths] output_dir           - Directory containing pass subdirectories

EXAMPLES:
  # Import single pass by ID
  python3 import_to_db.py --pass-id 2026-05-05_15-26-38_METEOR-M2_4

  # Import all receptions from output_dir
  python3 import_to_db.py --all

OUTPUT SUMMARY:
  [import_to_db] imported: N        - Number of passes added
  [import_to_db] skipped:  N        - Number of duplicates skipped
        """,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    input_group = parser.add_mutually_exclusive_group(required=True)
    input_group.add_argument(
        "--pass-id",
        metavar="ID",
        help="Pass ID to import (format: YYYY-MM-DD_HH-MM-SS_SATELLITE_NAME). Script finds the corresponding directory in output_dir.",
    )
    input_group.add_argument(
        "--all",
        action="store_true",
        help="Import all reception.json files from output_dir",
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Re-import passes that already exist (delete + insert) instead of "
             "skipping them as duplicates. Use after parser/metric fixes.",
    )
    return parser.parse_args()


def init_db() -> int:
    """Initialize database by calling init_reception_db.py."""
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    init_script = os.path.join(base_dir, "bin", "init_reception_db.py")

    result = subprocess.run(
        [sys.executable, init_script, "--no-confirm"],
        capture_output=True,
        text=True,
    )

    if result.stdout:
        print(result.stdout.strip())

    if result.returncode != 0:
        if result.stderr:
            print(f"[import_to_db] ERROR: {result.stderr.strip()}")
        return result.returncode

    return 0


def open_db(db_path: str) -> sqlite3.Connection:
    """Open and configure SQLite database."""
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def create_setup_key(reception_setup: dict[str, Any]) -> str:
    """Create a unique hash key from reception setup hardware configuration.

    Uses SHA256 hash of sorted hardware field values to ensure consistency.
    Returns: 8-character hex string
    """
    # Sort keys and create consistent string representation
    sorted_items = sorted(reception_setup.items())
    combined = "|".join(f"{k}:{v}" for k, v in sorted_items)

    # Create SHA256 hash and use first 8 characters
    hash_obj = hashlib.sha256(combined.encode('utf-8'))
    return hash_obj.hexdigest()[:8]


def create_or_get_setup_id(conn: sqlite3.Connection, config: dict[str, Any]) -> int:
    """Create or get setup_id from reception_setup configuration.

    Reads [reception_setup] from config, creates a unique setup_key hash,
    and either inserts a new setup record or returns existing setup_id.

    Returns: setup_id (INTEGER)
    """
    reception_setup = config.get("reception_setup", {})
    if not reception_setup:
        raise ValueError("No [reception_setup] section found in config.ini")

    # Create unique key from hardware configuration
    setup_key = create_setup_key(reception_setup)

    # Check if setup already exists
    row = conn.execute(
        "SELECT setup_id FROM setup WHERE setup_key = ?",
        (setup_key,),
    ).fetchone()

    if row:
        return row[0]

    # Create new setup record
    conn.execute(
        """
        INSERT INTO setup (
            setup_key, antenna_type, antenna_location, antenna_orientation,
            lna, rf_filter, feedline, sdr, raspberry_pi, power_supply, additional_info
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            setup_key,
            str(reception_setup.get("antenna_type", "")),
            str(reception_setup.get("antenna_location", "")),
            str(reception_setup.get("antenna_orientation", "")),
            str(reception_setup.get("lna", "")),
            str(reception_setup.get("rf_filter", "")),
            str(reception_setup.get("feedline", "")),
            str(reception_setup.get("sdr", "")),
            str(reception_setup.get("raspberry_pi", "")),
            str(reception_setup.get("power_supply", "")),
            str(reception_setup.get("additional_info", "")),
        ),
    )
    conn.commit()

    # Get the newly created setup_id
    row = conn.execute(
        "SELECT setup_id FROM setup WHERE setup_key = ?",
        (setup_key,),
    ).fetchone()

    if not row:
        raise RuntimeError(f"Failed to retrieve setup_id after INSERT for key {setup_key!r}")
    return row[0]


def load_json(path: str) -> dict[str, Any]:
    """Load JSON file."""
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def extract_pass_info(reception_data: dict[str, Any]) -> Tuple[str, str]:
    """Extract pass_id and satellite from reception.json.

    The pass_id is generated once by predict_passes.py and stored in reception.json.
    Do NOT reconstruct it — just read it directly.

    pass_id format: "YYYY-MM-DD_HH-MM-SS_SATELLITE_NAME"
    Example: "2026-05-05_15-26-38_METEOR-M2-4"

    Returns: (pass_id, satellite)
    """
    # Read pass_id directly from reception.json (generated by predict_passes.py)
    pass_id = str(reception_data.get("pass_id", ""))

    satellite = str(reception_data.get("satellite", ""))

    return pass_id, satellite


def _median(values: list) -> Optional[float]:
    if not values:
        return None
    sorted_vals = sorted(values)
    mid = len(sorted_vals) // 2
    if len(sorted_vals) % 2 == 1:
        return sorted_vals[mid]
    return (sorted_vals[mid - 1] + sorted_vals[mid]) / 2


def _sample_interval_seconds(samples: list[dict[str, Any]]) -> float:
    """Median spacing between consecutive sample timestamps (fallback 1.0s)."""
    times = []
    for s in samples:
        ts = s.get("timestamp")
        if not ts:
            continue
        try:
            times.append(datetime.fromisoformat(str(ts).replace("Z", "+00:00")))
        except ValueError:
            continue
    deltas = [(b - a).total_seconds() for a, b in zip(times, times[1:])]
    deltas = [d for d in deltas if d > 0]
    return _median(deltas) if deltas else 1.0


def _culmination_metrics(samples: list[dict[str, Any]]) -> dict[str, Any]:
    """Count visible samples (elevation >= 0) and locate the culmination point."""
    visible_sample_count = 0
    max_elevation = None
    culmination_idx = None

    for i, s in enumerate(samples):
        elevation = _num(s.get("elevation_deg"), -1.0)
        if elevation >= 0:
            visible_sample_count += 1
            if max_elevation is None or elevation > max_elevation:
                max_elevation = elevation
                culmination_idx = i

    result: dict[str, Any] = {"visible_sample_count": visible_sample_count}
    if culmination_idx is not None:
        s = samples[culmination_idx]
        result["culmination_azimuth_deg"] = _num(s.get("azimuth_deg"))
        result["culmination_elevation_deg"] = _num(s.get("elevation_deg"))
    return result


def _first_sync_delay_seconds(samples: list[dict[str, Any]], sync_idx: int) -> float:
    """Seconds from the first sample to the sample at sync_idx, using sample
    timestamps (fallback: the sample index if timestamps are missing/invalid)."""
    first_ts_str = samples[0].get("timestamp")
    sync_ts_str = samples[sync_idx].get("timestamp")
    if first_ts_str and sync_ts_str:
        try:
            t0 = datetime.fromisoformat(first_ts_str.replace("Z", "+00:00"))
            t1 = datetime.fromisoformat(sync_ts_str.replace("Z", "+00:00"))
            return (t1 - t0).total_seconds()
        except (ValueError, TypeError):
            return float(sync_idx)
    return float(sync_idx)


def _sync_metrics(samples: list[dict[str, Any]]) -> dict[str, Any]:
    """Deframer sync timing plus median SNR/BER over the synced samples."""
    result: dict[str, Any] = {
        "total_deframer_synced_seconds": 0,
        "sync_drop_count": 0,
    }

    # Sample spacing: SatDump reports roughly every 10s, not every second,
    # so synced time = synced samples x median interval.
    interval = _sample_interval_seconds(samples)

    synced_samples = []
    was_synced = False
    for idx, s in enumerate(samples):
        is_synced = (clean_state(s.get("deframer_state")) == "SYNCED")

        if is_synced:
            synced_samples.append(s)
            result["total_deframer_synced_seconds"] += interval
            if "first_deframer_sync_delay_seconds" not in result:
                result["first_deframer_sync_delay_seconds"] = _first_sync_delay_seconds(samples, idx)

        # Count sync drops
        if was_synced and not is_synced:
            result["sync_drop_count"] += 1

        was_synced = is_synced

    snrs = [v for v in (_num(s.get("snr_db"), None) for s in synced_samples) if v is not None]
    bers = [v for v in (_num(s.get("ber"), None) for s in synced_samples) if v is not None]
    if snrs:
        result["median_snr_synced"] = _median(snrs)
    if bers:
        result["median_ber_synced"] = _median(bers)
    return result


def _peak_snr_db(samples: list[dict[str, Any]]) -> Optional[float]:
    """Highest peak_snr_db over all samples (None if no sample has one)."""
    peak_snr = None
    for s in samples:
        peak = _num(s.get("peak_snr_db"), None)
        if peak is None:
            continue
        if peak_snr is None or peak > peak_snr:
            peak_snr = peak
    return peak_snr


def calculate_pass_metrics(samples: list[dict[str, Any]]) -> dict[str, Any]:
    """Calculate all pass metrics from sample data.

    Returns: dict with keys:
      - sample_count
      - visible_sample_count (elevation >= 0)
      - culmination_azimuth_deg, culmination_elevation_deg
      - first_deframer_sync_delay_seconds
      - total_deframer_synced_seconds
      - sync_drop_count
      - median_snr_synced, median_ber_synced
      - peak_snr_db
    """
    metrics = {
        "sample_count": len(samples),
        "visible_sample_count": 0,
        "culmination_azimuth_deg": None,
        "culmination_elevation_deg": None,
        "first_deframer_sync_delay_seconds": None,
        "total_deframer_synced_seconds": 0,
        "sync_drop_count": 0,
        "median_snr_synced": None,
        "median_ber_synced": None,
        "peak_snr_db": None,
    }

    if not samples:
        return metrics

    metrics.update(_culmination_metrics(samples))
    metrics.update(_sync_metrics(samples))
    metrics["peak_snr_db"] = _peak_snr_db(samples)

    return metrics


_ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")


def clean_state(value: Any, default: str = "NOSYNC") -> str:
    """Normalize a Viterbi/Deframer state string from SatDump.

    SatDump's live output contains ANSI escape sequences (e.g. 'SYNCED\x1b[M'),
    which older reception.json files still carry. Strip them so comparisons
    like == "SYNCED" work for old and new data alike."""
    if value is None:
        return default
    cleaned = _ANSI_RE.sub("", str(value)).replace("\x1b", "").strip().upper()
    return cleaned or default


def _num(value: Any, default: Optional[float] = 0.0) -> Optional[float]:
    """float() that tolerates None (NaN/inf were stored as null in JSON)."""
    if value is None:
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def delete_pass(conn: sqlite3.Connection, pass_id: str) -> None:
    """Remove a pass (header + samples) so it can be re-imported."""
    conn.execute("DELETE FROM pass_detail WHERE pass_id = ?", (pass_id,))
    conn.execute("DELETE FROM pass_header WHERE pass_id = ?", (pass_id,))


def pass_exists(conn: sqlite3.Connection, pass_id: str) -> bool:
    """Check if pass already exists in database by pass_id."""
    row = conn.execute(
        "SELECT 1 FROM pass_header WHERE pass_id = ?",
        (pass_id,),
    ).fetchone()
    return row is not None


def _pass_header_row(
    pass_id: str,
    satellite: str,
    source_file: str,
    data: dict[str, Any],
    setup_id: int,
    metrics: dict[str, Any],
) -> tuple:
    """Build the pass_header row (column order of the INSERT in insert_pass)."""
    return (
        pass_id,
        setup_id,
        str(source_file),
        satellite,
        str(data.get("pipeline", "")),
        int(data.get("frequency_hz", 0)),
        int(data.get("bandwidth_hz", 0)),
        float(data.get("gain", 0.0)),
        str(data.get("source_id", "")),
        1 if bool(data.get("bias_t", False)) else 0,
        str(data.get("pass_start", "")),
        str(data.get("pass_end", "")),
        str(data.get("scheduled_start", "")),
        str(data.get("scheduled_end", "")),
        metrics["sample_count"],
        metrics["visible_sample_count"],
        float(data["aos_azimuth_deg"]) if data.get("aos_azimuth_deg") is not None else None,
        metrics["culmination_azimuth_deg"],
        float(data["los_azimuth_deg"]) if data.get("los_azimuth_deg") is not None else None,
        metrics["culmination_elevation_deg"],
        str(data.get("direction", "")),
        metrics["first_deframer_sync_delay_seconds"],
        metrics["total_deframer_synced_seconds"],
        metrics["sync_drop_count"],
        metrics["median_snr_synced"],
        metrics["median_ber_synced"],
        metrics["peak_snr_db"],
        utc_now_iso(),
    )


def _pass_detail_rows(pass_id: str, samples: list[dict[str, Any]]) -> list[tuple]:
    """Build the pass_detail rows (column order of the INSERT in insert_pass)."""
    return [
        (
            pass_id,
            str(s.get("timestamp", "")),
            _num(s.get("snr_db"), None),
            _num(s.get("peak_snr_db"), None),
            _num(s.get("ber"), None),
            clean_state(s.get("viterbi_state")),
            clean_state(s.get("deframer_state")),
            _num(s.get("azimuth_deg")),
            _num(s.get("elevation_deg")),
        )
        for s in samples
    ]


def insert_pass(
    conn: sqlite3.Connection,
    source_file: str,
    data: dict[str, Any],
    setup_id: int,
) -> None:
    """Insert a single pass into the database with all pass_header columns filled."""
    pass_id, satellite = extract_pass_info(data)
    samples = list(data.get("samples", []))

    # Calculate all metrics from samples
    metrics = calculate_pass_metrics(samples)

    # INSERT pass_header with all columns
    conn.execute(
        """
        INSERT INTO pass_header (
            pass_id, setup_id, source_file, satellite, pipeline, frequency_hz, bandwidth_hz,
            gain, source_id, bias_t, pass_start, pass_end, scheduled_start, scheduled_end,
            sample_count, visible_sample_count, aos_azimuth_deg, culmination_azimuth_deg,
            los_azimuth_deg, culmination_elevation_deg, direction, first_deframer_sync_delay_seconds,
            total_deframer_synced_seconds, sync_drop_count, median_snr_synced, median_ber_synced,
            peak_snr_db, imported_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        _pass_header_row(pass_id, satellite, source_file, data, setup_id, metrics),
    )

    # INSERT pass_detail (samples) with pass_id foreign key
    if samples:
        conn.executemany(
            """
            INSERT INTO pass_detail (
                pass_id, timestamp, snr_db, peak_snr_db, ber,
                viterbi_state, deframer_state, azimuth_deg, elevation_deg
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            _pass_detail_rows(pass_id, samples),
        )


def find_reception_file(pass_id: str, output_dir: str) -> Optional[str]:
    """Find reception.json file for given pass_id.

    Searches in output_dir for a directory starting with pass_id,
    then returns the path to reception.json inside it.

    Returns: Full path to reception.json or None if not found.
    """
    output_dir = os.path.expanduser(output_dir)

    try:
        for entry in os.listdir(output_dir):
            entry_path = os.path.join(output_dir, entry)
            if os.path.isdir(entry_path) and entry.startswith(pass_id):
                reception_file = os.path.join(entry_path, "reception.json")
                if os.path.isfile(reception_file):
                    return reception_file
    except OSError:
        pass

    return None


def resolve_input_files(args, output_dir: str) -> list[str]:
    """Resolve input file paths from arguments."""
    if args.all:
        return sorted(str(p) for p in Path(output_dir).glob("*/reception.json"))

    if args.pass_id:
        reception_file = find_reception_file(args.pass_id, output_dir)
        if reception_file:
            return [reception_file]
        raise SystemExit(f"[import_to_db] ERROR: No reception.json found for pass_id: {args.pass_id}")

    raise SystemExit("Provide --pass-id or --all")


def import_file(
    conn: sqlite3.Connection,
    path: str,
    setup_id: int,
    replace: bool,
    progress: str,
) -> str:
    """Import one reception.json and print its progress line.

    progress is the "i/total" label for the printed line.
    Returns: "imported", "skipped" or "failed"
    """
    if not os.path.exists(path):
        print(f"[import_to_db] {progress}: ERROR - File not found: {path}")
        return "failed"

    try:
        data = load_json(path)
    except (json.JSONDecodeError, OSError) as e:
        print(f"[import_to_db] {progress}: ERROR reading {path}: {e}")
        return "failed"

    pass_id, _ = extract_pass_info(data)
    samples = data.get("samples", [])
    sample_count = len(samples)

    if pass_exists(conn, pass_id):
        if not replace:
            print(f"[import_to_db] {progress}: {pass_id} {draw_progress_bar(sample_count, sample_count)} (duplicate)")
            return "skipped"
        delete_pass(conn, pass_id)

    try:
        insert_pass(conn, path, data, setup_id)
        conn.commit()
        print(f"[import_to_db] {progress}: {pass_id} {draw_progress_bar(sample_count, sample_count)}")
        return "imported"
    except Exception as e:
        conn.rollback()
        print(f"[import_to_db] {progress}: ERROR importing {pass_id}: {e}")
        return "failed"


def main() -> int:
    """Main import function."""
    args = parse_args()
    config_path = resolve_config_path()

    try:
        config = read_config(config_path)
    except ConfigError as e:
        print(f"[import_to_db] CONFIG ERROR: {e}")
        return 1

    # Initialize database before importing
    rc = init_db()
    if rc != 0:
        return rc

    db_path = str(config["paths"]["reception_db_file"])
    output_dir = str(config["paths"]["output_dir"])

    input_files = resolve_input_files(args, output_dir)

    if not input_files:
        print("[import_to_db] no input files found")
        return 1

    total = len(input_files)
    print(f"[import_to_db] Importing {total} pass(es)")

    conn = open_db(db_path)

    try:
        setup_id = create_or_get_setup_id(conn, config)
    except Exception as e:
        print(f"[import_to_db] ERROR setting up reception_setup: {e}")
        conn.close()
        return 1

    counts = {"imported": 0, "skipped": 0, "failed": 0}
    for i, path in enumerate(input_files, 1):
        counts[import_file(conn, path, setup_id, args.replace, f"{i}/{total}")] += 1

    conn.close()

    print(f"[import_to_db] database: {db_path}")
    print(f"[import_to_db] imported: {counts['imported']}")
    print(f"[import_to_db] skipped (duplicates): {counts['skipped']}")
    if counts["failed"]:
        print(f"[import_to_db] failed: {counts['failed']}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
