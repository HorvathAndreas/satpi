#!/usr/bin/env python3
"""satpi – thin_noise_floor_db

One-off migration: collapse the raw rtl_power sweeps in noise_floor.db to one
time-averaged value per (measurement, frequency bin) — the same format that
measure_noise_floor.py now writes by default (see aggregate_over_time()).

power_dbm becomes the arithmetic mean of the dBm values, so AVG(power_dbm)
per measurement / per hour+frequency is unchanged. MIN/MAX per measurement
and the per-measurement waterfall (intra-minute variation) are lost.

The source DB is never modified. A new DB is built next to it and verified.

Usage:
    python3 scripts/thin_noise_floor_db.py SRC.db DST.db

Author: Andreas Horvath
Project: satpi
"""

from __future__ import annotations

import os
import sqlite3
import sys
import time

SCHEMA = """
CREATE TABLE noise_measurements (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp_utc    TEXT    NOT NULL,
    host             TEXT    NOT NULL,
    sdr_device       TEXT,
    antenna          TEXT,
    gain             REAL    NOT NULL,
    freq_start_hz    INTEGER NOT NULL,
    freq_end_hz      INTEGER NOT NULL,
    bin_size_hz      REAL    NOT NULL,
    duration_seconds INTEGER NOT NULL,
    label            TEXT,
    timers_stopped   TEXT,
    created_at       TEXT    NOT NULL,
    solar_wm2        REAL,
    brightness_lux   REAL
);
CREATE TABLE noise_samples (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    measurement_id  INTEGER NOT NULL REFERENCES noise_measurements(id),
    sample_time_utc TEXT    NOT NULL,
    frequency_hz    INTEGER NOT NULL,
    power_dbm       REAL    NOT NULL
);
"""

INDEXES = """
CREATE INDEX idx_samples_measurement ON noise_samples(measurement_id);
CREATE INDEX idx_samples_freq        ON noise_samples(frequency_hz);
CREATE INDEX idx_measurements_ts     ON noise_measurements(timestamp_utc);
"""

MEASUREMENT_COLS = (
    "id, timestamp_utc, host, sdr_device, antenna, gain, freq_start_hz, "
    "freq_end_hz, bin_size_hz, duration_seconds, label, timers_stopped, "
    "created_at, solar_wm2, brightness_lux"
)


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def main() -> int:
    if len(sys.argv) != 3:
        print(__doc__)
        return 2
    src, dst = sys.argv[1], sys.argv[2]
    if not os.path.exists(src):
        print(f"source not found: {src}")
        return 1
    if os.path.exists(dst):
        print(f"destination exists, refusing to overwrite: {dst}")
        return 1

    conn = sqlite3.connect(dst)
    conn.execute("PRAGMA journal_mode=OFF")
    conn.execute("PRAGMA synchronous=OFF")
    conn.execute("PRAGMA cache_size=-512000")  # ~512 MB page cache
    conn.executescript(SCHEMA)
    conn.execute("ATTACH DATABASE ? AS src", (src,))

    log("copying measurements")
    conn.execute(
        f"INSERT INTO main.noise_measurements ({MEASUREMENT_COLS}) "
        f"SELECT {MEASUREMENT_COLS} FROM src.noise_measurements ORDER BY id"
    )
    conn.commit()

    ids = [r[0] for r in conn.execute("SELECT id FROM main.noise_measurements ORDER BY id")]
    log(f"aggregating samples of {len(ids)} measurements")
    t0 = time.time()
    for i, mid in enumerate(ids, 1):
        # Per measurement, using idx_samples_measurement: small sorts, no
        # multi-GB temp b-tree for a global GROUP BY.
        conn.execute(
            """
            INSERT INTO main.noise_samples (measurement_id, sample_time_utc, frequency_hz, power_dbm)
            SELECT measurement_id, MIN(sample_time_utc), frequency_hz, AVG(power_dbm)
            FROM src.noise_samples
            WHERE measurement_id = ?
            GROUP BY frequency_hz
            ORDER BY frequency_hz
            """,
            (mid,),
        )
        if i % 500 == 0 or i == len(ids):
            conn.commit()
            rate = i / (time.time() - t0)
            log(f"  {i}/{len(ids)}  ({rate:.0f}/s, ~{(len(ids) - i) / rate / 60:.0f} min left)")

    # Keep AUTOINCREMENT counters in step with the source.
    conn.execute("DELETE FROM main.sqlite_sequence")
    conn.execute("INSERT INTO main.sqlite_sequence SELECT * FROM src.sqlite_sequence "
                 "WHERE name = 'noise_measurements'")
    conn.execute("INSERT INTO main.sqlite_sequence (name, seq) "
                 "SELECT 'noise_samples', COALESCE(MAX(id), 0) FROM main.noise_samples")
    conn.commit()

    log("building indexes")
    conn.executescript(INDEXES)
    conn.commit()

    log("verifying")
    n_src = conn.execute("SELECT COUNT(*) FROM src.noise_measurements").fetchone()[0]
    n_dst = conn.execute("SELECT COUNT(*) FROM main.noise_measurements").fetchone()[0]
    if n_src != n_dst:
        log(f"FAIL: measurement count {n_src} != {n_dst}")
        return 1
    # Spot-check: per-measurement average must be unchanged.
    bad = 0
    for mid in ids[:: max(1, len(ids) // 50)]:
        a = conn.execute("SELECT AVG(power_dbm), COUNT(DISTINCT frequency_hz) "
                         "FROM src.noise_samples WHERE measurement_id=?", (mid,)).fetchone()
        b = conn.execute("SELECT AVG(power_dbm), COUNT(*) "
                         "FROM main.noise_samples WHERE measurement_id=?", (mid,)).fetchone()
        if a[1] != b[1] or (a[0] is not None and abs(a[0] - b[0]) > 0.05):
            log(f"  mismatch measurement {mid}: src={a} dst={b}")
            bad += 1
    if bad:
        log(f"FAIL: {bad} spot-check mismatches")
        return 1
    n_samples = conn.execute("SELECT COUNT(*) FROM main.noise_samples").fetchone()[0]
    conn.execute("DETACH DATABASE src")
    conn.close()
    log(f"OK: {n_dst} measurements, {n_samples} samples, "
        f"{os.path.getsize(dst) / 1e9:.2f} GB (source {os.path.getsize(src) / 1e9:.2f} GB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
