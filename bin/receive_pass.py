#!/usr/bin/env python3
"""satpi – receive_pass

Receive a single satellite pass and save raw data.

Receives the specified satellite pass (identified by pass-id) using SatDump
and saves the demodulated CADU stream to the configured output directory.
While SatDump is running, a parallel reader thread parses its INFO-level
status lines and a PassSampler accumulates per-sample telemetry (SNR / BER /
sync state / az / el) into reception.json["samples"]. Offline decoding of
the CADU into image products is the responsibility of post_processing.py.

Called by receive_orchestrator.py or systemd units.

Author: Andreas Horvath
Project: Autonomous, config-driven satellite reception pipeline for Raspberry Pi
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

sys.path.insert(0, str(Path(__file__).parent.parent / "lib"))
from read_config import read_config, ConfigError
from log_setup import configure_logger, pass_log_file
from pass_sampler import PassSampler
from sdr_lock import acquire_sdr_lock, release_sdr_lock
from iq_tee import IqTee, prune_old_recordings

logger = logging.getLogger("satpi.receive_pass")

# A noise-floor measurement holds the SDR for ~60s; wait that long (plus
# margin) for it to finish rather than failing the pass.
SDR_LOCK_TIMEOUT = 90


def setup_logger() -> None:
    """Setup logging to stderr."""
    configure_logger(logger)


def find_pass_in_json(
    pass_id: str, pass_file: str
) -> Optional[Dict[str, Any]]:
    """Find a pass by pass-id in passes.json.

    Args:
        pass_id: The pass identifier (format: YYYY-MM-DD_HH-MM-SS_SATELLITE)
        pass_file: Path to passes.json

    Returns:
        Pass data dict if found, None otherwise
    """
    if not os.path.exists(pass_file):
        logger.error("Passes file not found: %s", pass_file)
        return None

    try:
        with open(pass_file, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (json.JSONDecodeError, OSError) as e:
        logger.error("Failed to load passes file: %s", e)
        return None

    passes = data.get("passes", [])
    for pass_record in passes:
        if pass_record.get("pass-id") == pass_id:
            return pass_record

    logger.error("Pass not found in passes.json: %s", pass_id)
    return None


def _resolve_tle_file(config: Dict[str, Any]) -> str:
    """Resolve absolute path to the TLE file from config.

    Defaults to <repo>/results/tle/weather.tle if [paths] tle_file isn't set.
    """
    base_dir = str(Path(__file__).resolve().parent.parent)
    paths = config.get("paths", {})
    tle_file = paths.get("tle_file", "results/tle/weather.tle")
    tle_file = os.path.expanduser(tle_file)
    if not os.path.isabs(tle_file):
        tle_file = os.path.join(base_dir, tle_file)
    return tle_file


def _make_sampler(
    config: Dict[str, Any],
    satellite: str,
) -> Optional[PassSampler]:
    """Build a PassSampler from config + satellite name. Returns None on error
    so reception can proceed without telemetry collection."""
    try:
        qth = config.get("qth", {})
        qth_lat = float(qth.get("latitude", 0.0))
        qth_lon = float(qth.get("longitude", 0.0))
        qth_alt = float(qth.get("altitude_m", qth.get("altitude", 0.0)))
        tle_file = _resolve_tle_file(config)
        return PassSampler(satellite, tle_file, qth_lat, qth_lon, qth_alt)
    except Exception as e:
        logger.warning("Could not initialize PassSampler: %s — proceeding without samples", e)
        return None


def _parse_iso(ts: Optional[str]) -> Optional[datetime]:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None


def calculate_recording_window(
    pass_data: Dict[str, Any],
    pre_start_sec: int,
    post_stop_sec: int,
    now: Optional[datetime] = None,
) -> tuple[int, Optional[datetime], Optional[datetime]]:
    """Return (duration_sec, window_start, window_end) for the live capture.

    The systemd timer fires at (AOS - pre_start). Recording must run until
    (LOS + post_stop). The duration is measured from *now* rather than from
    the nominal window start, so a late start (timer jitter, waiting for the
    SDR lock) still ends at the right moment instead of cutting off LOS.
    """
    now = now or datetime.now(timezone.utc)
    start_dt = _parse_iso(pass_data.get("start"))
    end_dt = _parse_iso(pass_data.get("end"))
    if start_dt is None or end_dt is None:
        logger.warning("Failed to parse pass timestamps (start=%s end=%s), using 900s",
                       pass_data.get("start"), pass_data.get("end"))
        return 900, None, None

    window_start = start_dt - timedelta(seconds=pre_start_sec)
    window_end = end_dt + timedelta(seconds=post_stop_sec)
    duration = int((window_end - now).total_seconds())
    if duration < 60:
        logger.warning(
            "Only %ds left until window end %s — clamping to 60s",
            duration, window_end.isoformat(),
        )
    return max(duration, 60), window_start, window_end


def _iso(dt: Optional[datetime]) -> str:
    return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z") if dt else ""


def write_reception_json(pass_dir: str, reception_data: Dict[str, Any]) -> None:
    reception_json = os.path.join(pass_dir, "reception.json")
    try:
        with open(reception_json, "w", encoding="utf-8") as f:
            json.dump(reception_data, f, indent=2)
        logger.info(
            "Reception metadata saved: %s (%d samples, status=%s)",
            reception_json, len(reception_data.get("samples", [])),
            reception_data.get("reception_status"),
        )
    except (OSError, IOError) as e:
        logger.warning("Could not save reception.json: %s", e)


def _start_iq_tee(
    config: Dict[str, Any],
    pass_id: str,
    pass_dir: str,
    frequency_hz: int,
    sample_rate: float,
    gain: float,
    source_id: str,
    bias_t: bool,
) -> Optional[IqTee]:
    """Start the IQ recording tee if [iq_recording] is enabled.

    Returns None if recording is disabled or cannot be started; the caller
    then lets SatDump open the dongle directly, so a recording problem never
    costs the reception itself.
    """
    iq_cfg = config.get("iq_recording", {})
    if not iq_cfg.get("enabled", False):
        return None

    iq_dir = iq_cfg.get("output_dir", "results/iq")
    try:
        os.makedirs(iq_dir, exist_ok=True)
        prune_old_recordings(iq_dir, float(iq_cfg.get("keep_days", 3.0)))
        free_gb = shutil.disk_usage(iq_dir).free / 1e9
    except OSError as e:
        logger.error("IQ recording disabled for this pass: %s", e)
        return None
    min_free_gb = float(iq_cfg.get("min_free_gb", 20.0))
    if free_gb < min_free_gb:
        logger.error(
            "IQ recording skipped: only %.1f GB free in %s (min_free_gb=%.1f)",
            free_gb, iq_dir, min_free_gb,
        )
        return None

    if bias_t:
        # rtl_sdr cannot switch the bias-T itself.
        try:
            subprocess.run(["rtl_biast", "-d", str(source_id), "-b", "1"],
                           capture_output=True, timeout=10)
        except (OSError, subprocess.TimeoutExpired) as e:
            logger.warning("Could not enable bias-T via rtl_biast: %s", e)

    station = str(config.get("station", {}).get("name", "satpi")).strip() or "satpi"
    iq_path = os.path.join(iq_dir, f"{pass_id}_{station}.cu8")
    tee = IqTee(
        iq_path=iq_path,
        frequency_hz=int(frequency_hz),
        sample_rate=int(sample_rate),
        gain=float(gain),
        device=str(source_id),
        rtl_sdr_log=os.path.join(pass_dir, "rtl_sdr.log"),
    )
    if not tee.start():
        logger.error("IQ tee could not be started — falling back to direct SatDump reception")
        return None
    logger.info("Recording IQ to %s (%.1f GB free)", iq_path, free_gb)
    return tee


def _finish_iq_tee(
    tee: IqTee, config: Dict[str, Any], pass_id: str, satellite: str,
) -> Dict[str, Any]:
    """Stop the tee and write the JSON sidecar next to the IQ file."""
    tee.stop()
    meta = tee.metadata()
    meta.update({
        "pass_id": pass_id,
        "satellite": satellite,
        "station": config.get("station", {}).get("name"),
    })
    try:
        with open(tee.iq_path + ".json", "w", encoding="utf-8") as f:
            json.dump(meta, f, indent=2)
    except OSError as e:
        logger.warning("Could not write IQ sidecar: %s", e)
    logger.info(
        "IQ recording finished: %.2f GB, %d samples, first chunk %s",
        meta["size_bytes"] / 1e9, meta["samples"], meta["first_chunk_utc"],
    )
    missing = meta.get("samples_missing_estimate") or 0
    if meta["bytes_not_written_to_file"] or missing > 0.05 * meta["sample_rate"]:
        logger.warning(
            "IQ recording is incomplete: %d bytes not written, ~%d samples (%.2f s) "
            "never arrived from the dongle",
            meta["bytes_not_written_to_file"], missing, missing / meta["sample_rate"],
        )
    if meta["bytes_not_forwarded_to_satdump"]:
        logger.warning(
            "%d bytes were recorded but not forwarded to SatDump (SatDump too slow)",
            meta["bytes_not_forwarded_to_satdump"],
        )
    return meta


def receive_satellite_pass(
    config: Dict[str, Any],
    pass_data: Dict[str, Any],
    pass_id: str,
    testmode: bool = False,
) -> tuple[bool, Optional[str]]:
    """Receive a satellite pass via SatDump and collect per-sample telemetry.

    Performs *only* the live demodulation step (no offline decode — that
    runs in post_processing.py). While SatDump is running, a reader thread
    appends its stdout/stderr to <pass_dir>/satdump_live.log and feeds each
    line into a PassSampler for SNR/BER/sync-state extraction. Az/el is
    computed from TLE + QTH per sample.

    reception.json is written in every case once the pass directory exists —
    also when SatDump fails — with reception_status/satdump_rc/error, so a
    failed pass still shows up in the database.

    Returns:
        (success: bool, output_dir: Optional[str])
    """
    satellite = pass_data.get("satellite", "UNKNOWN")
    frequency_hz = pass_data.get("frequency_hz")
    bandwidth_hz = pass_data.get("bandwidth_hz")
    pipeline = pass_data.get("pipeline", "lrpt")

    if not frequency_hz:
        logger.error("No frequency specified for %s", satellite)
        return False, None

    scheduling = config.get("scheduling", {})
    pre_start_sec = int(scheduling.get("pre_start", 120))
    post_stop_sec = int(scheduling.get("post_stop", 120))

    # A timer can fire long after its pass: on a Pi without a working RTC the
    # clock starts in the past after a power cycle and then jumps forward at
    # the first NTP sync, which makes every timer in between elapse at once.
    # Refuse before the pass directory exists, so that no empty recording and
    # no reception.json end up in the database as a failed reception.
    if not testmode:
        end_dt = _parse_iso(pass_data.get("end"))
        if end_dt is not None:
            window_end = end_dt + timedelta(seconds=post_stop_sec)
            late_sec = (datetime.now(timezone.utc) - window_end).total_seconds()
            if late_sec >= 0:
                logger.error(
                    "Pass %s is already over (window ended %s, %.0fs ago) — not recording",
                    pass_id, window_end.isoformat(), late_sec,
                )
                return False, None

    # Create output directory
    output_dir = config.get("paths", {}).get("output_dir", "/tmp/satpi_output")
    output_dir = os.path.expanduser(output_dir)
    pass_dir = os.path.join(output_dir, pass_id)
    os.makedirs(pass_dir, exist_ok=True)

    hardware = config.get("hardware", {})
    source_id = hardware.get("source_id", "00000001")
    gain = hardware.get("gain", 38.6)
    sample_rate = hardware.get("sample_rate", 2.4e6)
    bias_t = hardware.get("bias_t", True)

    # From here on out, mirror all log output into the pass directory.
    with pass_log_file(logger, pass_dir, "receive_pass.log"):
        attempt_started = datetime.now(timezone.utc)
        logger.info("=== Reception attempt for %s (%s) ===", satellite, pass_id)
        logger.info("Output directory: %s", pass_dir)

        # Exclusive SDR access: wait for a running noise measurement (~60s)
        # to finish instead of racing it for the USB device.
        try:
            lock_fd = acquire_sdr_lock(timeout=SDR_LOCK_TIMEOUT)
            lock_error = None
        except OSError as e:
            lock_fd, lock_error = None, e
        if lock_error is not None:
            logger.warning("Could not open SDR lock file (%s) — continuing without lock", lock_error)
        elif lock_fd is None:
            logger.warning(
                "RTL-SDR still locked after %ds — starting SatDump anyway",
                SDR_LOCK_TIMEOUT,
            )
        else:
            waited = (datetime.now(timezone.utc) - attempt_started).total_seconds()
            logger.info("Acquired SDR lock (waited %.1fs)", waited)

        iq_tee: Optional[IqTee] = None
        try:
            window_start = window_end = None
            if testmode:
                duration_sec = int(config.get("testing", {}).get("duration_seconds", 60))
                logger.info("TEST MODE: Using configured duration of %d seconds", duration_sec)
            else:
                duration_sec, window_start, window_end = calculate_recording_window(
                    pass_data, pre_start_sec, post_stop_sec,
                )
                logger.info(
                    "Recording window %s → %s (pre_start=%ds, post_stop=%ds)",
                    _iso(window_start), _iso(window_end), pre_start_sec, post_stop_sec,
                )
            logger.info("Receiving %s for %d seconds", satellite, duration_sec)

            # Optional raw IQ recording: the tee owns the dongle and serves
            # the stream to SatDump over a local rtl_tcp-style socket.
            iq_tee = _start_iq_tee(
                config, pass_id, pass_dir, frequency_hz, sample_rate,
                gain, source_id, bias_t,
            )
            # The dongle is only opened once the tee has started (or failed),
            # so measure the remaining window again.
            if iq_tee is not None and not testmode:
                duration_sec, _, _ = calculate_recording_window(
                    pass_data, pre_start_sec, post_stop_sec,
                )

            # Live demod only — no --finish_processing, no decode in this process.
            cmd = ["satdump", "live", pipeline, pass_dir]
            if iq_tee is not None:
                cmd.extend([
                    "--source", "rtltcp",
                    "--ip_address", "127.0.0.1",
                    "--port", str(iq_tee.port),
                    "--gain", str(int(round(float(gain)))),
                ])
            else:
                cmd.extend([
                    "--source", "rtlsdr",
                    "--device-id", str(source_id),
                    "--gain", str(float(gain)),
                ])
                if bias_t:
                    cmd.append("--bias-t")
            cmd.extend([
                "--samplerate", str(int(sample_rate)),
                "--frequency", str(int(frequency_hz)),
                "--timeout", str(duration_sec),
            ])
            if bandwidth_hz:
                cmd.extend(["--bandwidth", str(int(bandwidth_hz))])

            logger.info("Command: %s", " ".join(cmd))

            sampler = _make_sampler(config, satellite)
            samples: List[Dict[str, Any]] = []
            satdump_log = os.path.join(pass_dir, "satdump_live.log")
            rc: Optional[int] = None
            timed_out = False
            error: Optional[str] = None
            iq_meta: Optional[Dict[str, Any]] = None

            # Append, never truncate: a retry of the same pass must not wipe
            # the log of the previous attempt.
            with open(satdump_log, "a", encoding="utf-8") as lf:
                lf.write(
                    f"\n===== satpi attempt {attempt_started.isoformat()} "
                    f"duration={duration_sec}s =====\n"
                )
                lf.flush()
                proc = None
                try:
                    proc = subprocess.Popen(
                        cmd,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        bufsize=1,
                    )
                except FileNotFoundError:
                    error = "satdump not found. Is it installed?"
                except Exception as e:
                    error = f"Failed to launch satdump: {e}"

                if proc is not None:
                    def _reader() -> None:
                        try:
                            assert proc.stdout is not None
                            for line in proc.stdout:
                                lf.write(line)
                                lf.flush()
                                if sampler is not None:
                                    sampler.feed_satdump_line(line)
                        except Exception as ex:
                            logger.warning("Reader thread error: %s", ex)

                    reader_thread = threading.Thread(target=_reader, daemon=True)
                    reader_thread.start()

                    # SatDump's own --timeout exits the pipeline cleanly. We add a
                    # generous wall-clock safety net on top in case it hangs.
                    try:
                        rc = proc.wait(timeout=duration_sec + 30)
                    except subprocess.TimeoutExpired:
                        logger.error("Reception exceeded wall-clock budget, terminating satdump")
                        proc.terminate()
                        try:
                            rc = proc.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            logger.error("SatDump did not respond to SIGTERM; sending SIGKILL")
                            proc.kill()
                            rc = proc.wait()
                        timed_out = True

                    reader_thread.join(timeout=5)
        finally:
            try:
                if iq_tee is not None:
                    iq_meta = _finish_iq_tee(iq_tee, config, pass_id, satellite)
            finally:
                release_sdr_lock(lock_fd)

        if sampler is not None:
            sampler.stop()
            samples = sampler.samples

        if error:
            logger.error("%s", error)
            status = "failed"
        elif timed_out:
            logger.warning(
                "satdump exceeded wall-clock budget and was terminated (rc=%s). "
                "Checking for output data anyway...",
                rc,
            )
            status = "timeout"
        elif rc is not None and rc != 0:
            error = f"satdump exited with rc={rc}"
            logger.error(
                "satdump exited with error rc=%s (see %s for full output)",
                rc, satdump_log,
            )
            status = "failed"
        else:
            status = "ok"

        # Capture CADU size for downstream consumers (post_processing decode).
        cadu_file = os.path.join(pass_dir, f"{pipeline}.cadu")
        cadu_size_bytes = os.path.getsize(cadu_file) if os.path.exists(cadu_file) else 0

        reception_data = {
            "pass_id": pass_id,
            "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "reception_status": status,
            "satdump_rc": rc,
            "error": error,
            "attempt_started": attempt_started.isoformat().replace("+00:00", "Z"),
            "satellite": satellite,
            "pipeline": pipeline,
            "frequency_hz": frequency_hz,
            "bandwidth_hz": bandwidth_hz,
            "duration_sec": duration_sec,
            "output_dir": pass_dir,
            "gain": gain,
            "bias_t": bias_t,
            "sample_rate": sample_rate,
            "source_id": source_id,
            "cadu_file": cadu_file if cadu_size_bytes > 0 else None,
            "cadu_size_bytes": cadu_size_bytes,
            "iq_recording": iq_meta,
            # Pass geometry and timing from passes.json (needed by import_to_db.py)
            "pass_start": pass_data.get("start", ""),
            "pass_end": pass_data.get("end", ""),
            "scheduled_start": _iso(window_start) or pass_data.get("start", ""),
            "scheduled_end": _iso(window_end) or pass_data.get("end", ""),
            "aos_azimuth_deg": pass_data.get("aos_azimuth_deg"),
            "los_azimuth_deg": pass_data.get("los_azimuth_deg"),
            "direction": pass_data.get("direction", ""),
            "samples": samples,
        }
        write_reception_json(pass_dir, reception_data)

        if status == "failed":
            return False, pass_dir

        files = os.listdir(pass_dir)
        logger.info("Generated %d file(s) in pass directory", len(files))
        for f in sorted(files):
            fpath = os.path.join(pass_dir, f)
            if os.path.isfile(fpath):
                size_mb = os.path.getsize(fpath) / (1024 * 1024)
                if size_mb > 0.1:
                    logger.info("  %s: %.2f MB", f, size_mb)

        if cadu_size_bytes == 0:
            logger.warning(
                "No CADU file was produced (%s.cadu missing or empty). "
                "Reception probably failed or the pipeline name is wrong.",
                pipeline,
            )

        logger.info("Pass reception completed successfully")
        return True, pass_dir


def parse_args() -> argparse.Namespace:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="Receive a satellite pass and save raw data + telemetry",
        epilog="""
USAGE:
  python3 receive_pass.py --pass-id 2026-05-13_12-00-00_METEOR-M2-4

CONFIGURATION:
  Reads config.ini from the default location (../config/config.ini).
  Loads pass metadata from passes.json (configured path).
  Output directory specified in config [paths] section.

This script only performs live demodulation (CADU output) and per-sample
telemetry collection (SNR/BER/sync/az/el → reception.json["samples"]).
Decoding of the CADU stream into images is done by post_processing.py --decode.
        """,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    parser.add_argument(
        "--pass-id",
        required=True,
        help="Pass identifier (format: YYYY-MM-DD_HH-MM-SS_SATELLITE)",
    )

    parser.add_argument(
        "--testmode",
        action="store_true",
        help="Use test mode with configured duration instead of actual pass duration",
    )

    return parser.parse_args()


def main() -> int:
    """Main entry point."""
    args = parse_args()

    base_dir = str(Path(__file__).resolve().parent.parent)
    config_path = os.path.join(base_dir, "config", "config.ini")

    try:
        config = read_config(config_path)
    except ConfigError as e:
        print(f"[receive_pass] CONFIG ERROR: {e}", file=sys.stderr)
        return 2

    setup_logger()
    logger.info("receive_pass started with pass-id=%s", args.pass_id)

    pass_file = config.get("paths", {}).get("pass_file", "results/passes.json")
    pass_file = os.path.expanduser(pass_file)
    if not os.path.isabs(pass_file):
        pass_file = os.path.join(base_dir, pass_file)

    pass_data = find_pass_in_json(args.pass_id, pass_file)
    if not pass_data:
        logger.error("Could not find pass: %s", args.pass_id)
        return 1

    success, output_dir = receive_satellite_pass(
        config, pass_data, args.pass_id, testmode=args.testmode,
    )

    if not success:
        logger.error("Pass reception failed")
        return 1

    if output_dir:
        print(output_dir)

    logger.info("receive_pass completed successfully")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
