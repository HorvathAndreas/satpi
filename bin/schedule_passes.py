#!/usr/bin/env python3
"""satpi – schedule_passes

Generates systemd service and timer units for all relevant future passes.

Reads the predicted pass data, removes outdated generated units and creates
one service + one timer for every pass that should still be received.

Protocol change vs. previous version:
  The generated .service no longer passes the pass data as positional CLI
  arguments. Instead, each pass is written to a sidecar JSON file
  (<unit-basename>.pass.json) next to its unit file, and the service is
  invoked as:
      ExecStart=<python> <receiver_script> --pass-id <pass_id>
  The receiver script must accept --pass-id.

Author: Andreas Horvath
Project: Autonomous, config-driven satellite reception pipeline for Raspberry Pi
"""

from __future__ import annotations

import glob
import json
import logging
import os
import re
import subprocess
import sys
import argparse
from datetime import datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

sys.path.insert(0, str(Path(__file__).parent.parent / "lib"))
from read_config import read_config, ConfigError

# --- Constants ---------------------------------------------------------------

LOG_MAX_BYTES = 1_000_000
LOG_BACKUP_COUNT = 5
SYSTEMCTL_TIMEOUT = 30  # seconds
RECENT_PASS_GRACE_SECONDS = 60  # keep passes that just started within this window

logger = logging.getLogger("satpi.schedule")


# --- Logging -----------------------------------------------------------------

def setup_logging(log_dir: str) -> None:
    os.makedirs(log_dir, exist_ok=True)
    log_file = os.path.join(log_dir, "schedule_passes.log")

    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")

    fh = RotatingFileHandler(log_file, maxBytes=LOG_MAX_BYTES, backupCount=LOG_BACKUP_COUNT)
    fh.setFormatter(formatter)
    logger.addHandler(fh)

    ch = logging.StreamHandler()
    ch.setFormatter(formatter)
    logger.addHandler(ch)


# --- Subprocess helpers ------------------------------------------------------

def run(cmd: Sequence[str], *, check: bool = True, timeout: int = SYSTEMCTL_TIMEOUT) -> subprocess.CompletedProcess:
    """Run *cmd* and log output. Raise if check and returncode != 0."""
    logger.info("Running: %s", " ".join(cmd))
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)

    stdout = result.stdout.strip()
    stderr = result.stderr.strip()
    ok = result.returncode == 0

    if stdout:
        logger.debug("stdout: %s", stdout)
    if stderr:
        (logger.debug if ok else logger.warning)("stderr: %s", stderr)

    if not ok and check:
        raise RuntimeError(f"Command failed ({result.returncode}): {' '.join(cmd)}")
    return result


def ensure_sudo_nopasswd() -> None:
    """Fail fast if sudo would prompt for a password for systemctl."""
    r = subprocess.run(
        ["sudo", "-n", "/bin/systemctl", "--version"],
        capture_output=True, text=True, timeout=5
    )
    if r.returncode != 0:
        raise RuntimeError(
            "Passwordless sudo is required for systemctl operations. "
            "Configure a sudoers rule for this user (e.g. "
            "'<user> ALL=(root) NOPASSWD: /bin/systemctl') and try again."
        )


def systemctl_is_active(unit: str) -> bool:
    r = subprocess.run(
        ["systemctl", "is-active", "--quiet", unit],
        capture_output=True, text=True, timeout=10,
    )
    return r.returncode == 0


# --- Time / name helpers -----------------------------------------------------

def parse_utc(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def isoformat_utc(dt: datetime) -> str:
    return (
        dt.astimezone(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )



def systemd_time(dt: datetime) -> str:
    # The trailing "UTC" is essential: without it, systemd treats the
    # OnCalendar value as local time and fires every timer 2 hours early
    # in CEST (= UTC+2) summer.
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

def sanitize_name(value: str) -> str:
    value = value.upper().replace(" ", "-").replace("_", "-")
    value = re.sub(r"[^A-Z0-9\-]", "-", value)
    value = re.sub(r"-+", "-", value).strip("-")
    return value


# --- Direction filtering -----------------------------------------------------

def _normalize_direction(value: Any) -> Optional[str]:
    if value is None:
        return None
    s = str(value).strip().lower().replace("-", "_").replace(" ", "_")
    return s or None


def _azimuth_to_cardinal(azimuth_deg: float) -> str:
    az = float(azimuth_deg) % 360.0
    if az >= 337.5 or az < 22.5:
        return "north"
    if az < 67.5:
        return "northeast"
    if az < 112.5:
        return "east"
    if az < 157.5:
        return "southeast"
    if az < 202.5:
        return "south"
    if az < 247.5:
        return "southwest"
    if az < 292.5:
        return "west"
    return "northwest"


def determine_pass_direction(pass_entry: Dict[str, Any]) -> str:
    """Return a normalized direction label, reconstructing it from azimuths if needed."""
    for key in ("direction", "pass_direction", "flight_direction"):
        if pass_entry.get(key) not in (None, ""):
            return _normalize_direction(pass_entry[key]) or "all"

    aos = _first_present(pass_entry, ("aos_azimuth_deg", "aos_azimuth", "start_azimuth_deg", "start_azimuth"))
    los = _first_present(pass_entry, ("los_azimuth_deg", "los_azimuth", "end_azimuth_deg", "end_azimuth"))
    if aos is None or los is None:
        return "all"
    return f"{_azimuth_to_cardinal(aos)}_to_{_azimuth_to_cardinal(los)}"


def _first_present(d: Dict[str, Any], keys: Iterable[str]) -> Optional[Any]:
    for k in keys:
        if k in d and d[k] not in (None, ""):
            return d[k]
    return None


# --- Pass loading / preparation ---------------------------------------------

def load_passes(pass_file: str) -> List[Dict[str, Any]]:
    if not os.path.exists(pass_file):
        raise FileNotFoundError(f"Pass file not found: {pass_file}")
    with open(pass_file, "r", encoding="utf-8") as f:
        data = json.load(f)
    return data.get("passes", [])


def build_scheduled_passes(
    passes: Sequence[Dict[str, Any]],
    pre_start_seconds: int,
    post_stop_seconds: int,
) -> List[Dict[str, Any]]:
    scheduled: List[Dict[str, Any]] = []
    for p in passes:
        entry = dict(p)
        entry["scheduled_start_dt"] = parse_utc(p["start"]) - timedelta(seconds=pre_start_seconds)
        entry["scheduled_end_dt"] = parse_utc(p["end"]) + timedelta(seconds=post_stop_seconds)
        entry["direction"] = determine_pass_direction(entry)  # settle it once, up front
        scheduled.append(entry)
    return sorted(scheduled, key=lambda x: x["scheduled_start_dt"])


def filter_future(
    scheduled_passes: Sequence[Dict[str, Any]],
    now: datetime,
    grace_seconds: int = RECENT_PASS_GRACE_SECONDS,
) -> List[Dict[str, Any]]:
    """Keep passes whose scheduled start is still ahead, or started <grace> seconds ago."""
    cutoff = now - timedelta(seconds=grace_seconds)
    return [p for p in scheduled_passes if p["scheduled_start_dt"] > cutoff]


def filter_by_direction(
    scheduled_passes: Sequence[Dict[str, Any]],
    satellites_cfg: Sequence[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    by_name = {s["name"]: s for s in satellites_cfg}
    kept: List[Dict[str, Any]] = []
    for p in scheduled_passes:
        sat_cfg = by_name.get(p["satellite"])
        if sat_cfg is None:
            logger.warning("No satellite config found for pass '%s' – skipping", p["satellite"])
            continue
        if not sat_cfg.get("enabled", True):
            continue

        allowed = _normalize_direction(sat_cfg.get("pass_direction", "all"))
        if allowed in (None, "all"):
            kept.append(p)
            continue

        if p["direction"] == allowed:
            kept.append(p)
        else:
            logger.info(
                "Skipping %s pass at %s: direction %s != required %s",
                p["satellite"], p.get("start", "?"), p["direction"], allowed,
            )
    return kept


def warn_on_overlaps(passes: Sequence[Dict[str, Any]]) -> None:
    """Log a warning for any pair of passes whose scheduled windows overlap."""
    ordered = sorted(passes, key=lambda p: p["scheduled_start_dt"])
    for a, b in zip(ordered, ordered[1:]):
        if b["scheduled_start_dt"] < a["scheduled_end_dt"]:
            logger.warning(
                "Overlap: %s ends %s, %s starts %s",
                a["satellite"], isoformat_utc(a["scheduled_end_dt"]),
                b["satellite"], isoformat_utc(b["scheduled_start_dt"]),
            )


# --- Unit file generation ----------------------------------------------------

def make_unit_base_name(p: Dict[str, Any]) -> str:
    sat = sanitize_name(p["satellite"])
    start = p["scheduled_start_dt"].strftime("%Y%m%dT%H%M%SZ")
    return f"satpi-pass-{start}-{sat}"


def _service_content(
    p: Dict[str, Any],
    receiver_script: str,
    python_bin: str,
    base_dir: str,
    service_user: Optional[str],
    pass_id: str,
) -> str:
    user_line = f"User={service_user}\n" if service_user else ""
    description = (
        f"SATPI pass receiver for {p['satellite']} "
        f"({p.get('direction', 'unknown')}) at {isoformat_utc(p['scheduled_start_dt'])}"
    )
    # ExecStart is a systemd-parsed command, not a shell command. Keeping the
    # arguments minimal and data-free avoids any quoting issues.
    return (
        "[Unit]\n"
        f"Description={description}\n"
        "After=network-online.target\n"
        "Wants=network-online.target\n"
        "\n"
        "[Service]\n"
        "Type=oneshot\n"
        f"{user_line}"
        f"WorkingDirectory={base_dir}\n"
        f"ExecStart={python_bin} {receiver_script} --pass-id {pass_id}\n"
    )


def _timer_content(service_name: str, p: Dict[str, Any]) -> str:
    description = (
        f"SATPI timer for {p['satellite']} "
        f"({p.get('direction', 'unknown')}) at {isoformat_utc(p['scheduled_start_dt'])}"
    )
    return (
        "[Unit]\n"
        f"Description={description}\n"
        "\n"
        "[Timer]\n"
        f"OnCalendar={systemd_time(p['scheduled_start_dt'])}\n"
        # systemd's default AccuracySec=1min lets the timer fire up to a
        # minute late, rounded to the full minute — eating the pre_start
        # buffer and colliding with other :00-aligned jobs (noise-corr).
        "AccuracySec=1s\n"
        f"Unit={service_name}\n"
        "\n"
        "[Install]\n"
        "WantedBy=timers.target\n"
    )


def write_file_atomic(path: str, content: str) -> None:
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(content)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass


# --- Reconcile units ---------------------------------------------------------
#
# Instead of tearing down every satpi-pass unit and recreating it (which left
# a ~15s window without any pass timer and logged "Unit to trigger vanished"
# for every timer), compare the desired units with what is installed and only
# touch the difference:
#   - unchanged units stay as they are (timer keeps running),
#   - new/changed units are written, linked and (re)started,
#   - obsolete units are removed — timer first, then service.
# New units are activated before obsolete ones are removed.

SYSTEMD_UNIT_DIR = "/etc/systemd/system"
UNIT_PREFIX = "satpi-pass-"


def _read_text(path: str) -> Optional[str]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return f.read()
    except OSError:
        return None


def _is_linked(unit_path: str) -> bool:
    link = os.path.join(SYSTEMD_UNIT_DIR, os.path.basename(unit_path))
    return os.path.islink(link) and os.path.realpath(link) == os.path.realpath(unit_path)


def build_desired_units(
    future_passes: Sequence[Dict[str, Any]],
    receiver_script: str,
    python_bin: str,
    base_dir: str,
    service_user: Optional[str],
) -> Dict[str, Dict[str, str]]:
    """Map unit base name -> {"service": content, "timer": content}."""
    desired: Dict[str, Dict[str, str]] = {}
    for p in future_passes:
        pass_id = p.get("pass-id", "")
        if not pass_id:
            logger.warning("Pass missing pass-id, skipping: %s", p.get("satellite", "UNKNOWN"))
            continue
        base = make_unit_base_name(p)
        desired[base] = {
            "service": _service_content(p, receiver_script, python_bin, base_dir, service_user, pass_id),
            "timer": _timer_content(f"{base}.service", p),
        }
    return desired


def existing_unit_bases(generated_units_dir: str) -> set:
    """Base names of all satpi-pass units, linked into systemd or lying in
    generated_units_dir (including historic leftovers)."""
    bases = set()
    for d in (SYSTEMD_UNIT_DIR, generated_units_dir):
        for ext in ("service", "timer"):
            for path in glob.glob(os.path.join(d, f"{UNIT_PREFIX}*.{ext}")):
                bases.add(os.path.basename(path)[: -(len(ext) + 1)])
    return bases


def remove_unit_pair(base: str, generated_units_dir: str) -> bool:
    """Remove one pass's timer+service. Returns False if left in place
    because its service is running."""
    service, timer = f"{base}.service", f"{base}.timer"
    if systemctl_is_active(service):
        logger.info("Leaving running pass unit in place: %s", service)
        return False

    # Stop (timer before service, while both are still loaded — avoids
    # "Unit to trigger vanished" / result 'resources'), clear any failed
    # state, and only then remove the links.
    linked = [u for u in (timer, service)
              if os.path.lexists(os.path.join(SYSTEMD_UNIT_DIR, u))]
    if linked:
        run(["sudo", "systemctl", "stop", *linked], check=False)
        run(["sudo", "systemctl", "reset-failed", *linked], check=False)
        run(["sudo", "systemctl", "disable", *linked], check=False)

    for name in (timer, service, f"{base}.pass.json"):
        try:
            os.remove(os.path.join(generated_units_dir, name))
        except FileNotFoundError:
            pass
        except OSError as e:
            logger.warning("Could not remove %s: %s", name, e)
    return True


def reconcile_units(
    desired: Dict[str, Dict[str, str]],
    generated_units_dir: str,
) -> Dict[str, int]:
    existing = existing_unit_bases(generated_units_dir)
    new: List[str] = []
    changed: List[str] = []
    unchanged: List[str] = []
    running: List[str] = []

    for base in sorted(desired):
        content = desired[base]
        svc_path = os.path.join(generated_units_dir, f"{base}.service")
        tmr_path = os.path.join(generated_units_dir, f"{base}.timer")

        if base in existing and systemctl_is_active(f"{base}.service"):
            logger.info("Pass in progress, not touching: %s", base)
            running.append(base)
            continue

        if (
            _read_text(svc_path) == content["service"]
            and _read_text(tmr_path) == content["timer"]
            and _is_linked(svc_path)
            and _is_linked(tmr_path)
        ):
            unchanged.append(base)
            continue

        (changed if base in existing else new).append(base)
        write_file_atomic(svc_path, content["service"])
        write_file_atomic(tmr_path, content["timer"])

    # Link + activate new/changed units before removing anything.
    to_activate = new + changed
    for base in to_activate:
        for ext in ("service", "timer"):
            path = os.path.join(generated_units_dir, f"{base}.{ext}")
            if run(["sudo", "systemctl", "link", "--force", path], check=False).returncode != 0:
                logger.warning("Failed to link %s", path)
    if to_activate:
        run(["sudo", "systemctl", "daemon-reload"])
    for base in new:
        run(["sudo", "systemctl", "enable", "--now", f"{base}.timer"], check=False)
    for base in changed:
        run(["sudo", "systemctl", "enable", f"{base}.timer"], check=False)
        # restart so a changed OnCalendar/AccuracySec takes effect
        run(["sudo", "systemctl", "restart", f"{base}.timer"], check=False)
    for base in unchanged:
        if not systemctl_is_active(f"{base}.timer"):
            logger.info("Restarting inactive timer: %s.timer", base)
            run(["sudo", "systemctl", "start", f"{base}.timer"], check=False)

    removed = 0
    for base in sorted(existing - set(desired)):
        if remove_unit_pair(base, generated_units_dir):
            removed += 1

    # Legacy sidecars from the old protocol.
    for path in glob.glob(os.path.join(generated_units_dir, f"{UNIT_PREFIX}*.pass.json")):
        try:
            os.remove(path)
        except OSError:
            pass

    stats = {
        "new": len(new), "changed": len(changed), "unchanged": len(unchanged),
        "running": len(running), "removed": removed,
    }
    logger.info(
        "Units: %(new)d new, %(changed)d changed, %(unchanged)d unchanged, "
        "%(running)d running, %(removed)d removed", stats,
    )
    return stats

# --- Main --------------------------------------------------------------------

def parse_args():
    parser = argparse.ArgumentParser(
        description="Generate systemd service and timer units for satellite pass reception",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
CONFIG.INI REQUIREMENTS:
  [paths]
    - pass_file: Input JSON file with predicted passes (from predict_passes.py output)
    - generated_units_dir: Directory for systemd service/timer unit files
    - python_bin: Path to Python interpreter
    - log_dir: Directory for log files

  [scheduling]
    - pre_start: Seconds before pass start to begin reception (warmup time)
    - post_stop: Seconds after pass end to stop reception

  [systemd]
    - service_user: Optional user account for running receiver service

  [satellites]
    - pass_direction: Direction filter for each satellite (default: "all")
      Valid values: north, northeast, east, southeast, south, southwest, west,
                   northwest, north_to_south, east_to_west, etc.

OUTPUT FILES:
  - Systemd service units: /etc/systemd/system/satpi-pass-*.service
  - Systemd timer units: /etc/systemd/system/satpi-pass-*.timer
  - Pass sidecar data: {generated_units_dir}/satpi-pass-*.pass.json
  - Log file: {log_dir}/schedule_passes.log

BEHAVIOR:
  - Reads predicted passes from JSON file
  - Filters out past passes (with grace period for recently-started passes)
  - Filters by pass direction per satellite
  - Removes outdated/inactive units from systemd
  - Creates new service+timer pairs for each future pass
  - Writes pass metadata to sidecar JSON files
  - Enables and starts timer units via systemctl
  - Warns on overlapping pass windows
  - Requires passwordless sudo for systemctl commands

PROTOCOL:
  Each receiver service is invoked as:
    python_bin receiver_script.py --pass-id <pass_id>
  The pass-id is looked up in passes.json by the receiver script.
        """
    )
    return parser.parse_args()


def main() -> int:
    parse_args()  # Process --help / -h if requested
    base_dir = Path(__file__).resolve().parent.parent
    config_path = base_dir / "config" / "config.ini"
    try:
        config = read_config(str(config_path))
    except ConfigError as e:
        print(f"[schedule] CONFIG ERROR: {e}", file=sys.stderr)
        return 2

    setup_logging(config["paths"]["log_dir"])

    try:
        paths = config["paths"]
        pass_file = paths["pass_file"]
        generated_units_dir = paths["generated_units_dir"]
        python_bin = paths["python_bin"]
        receiver_script = str(base_dir / "bin" / "receive_orchestrator.py")
        service_user = config["systemd"].get("service_user") or None
        pre_start = int(config["scheduling"]["pre_start"])
        post_stop = int(config["scheduling"]["post_stop"])
    except (KeyError, ValueError, ConfigError) as e:
        logger.error("Config error: %s", e)
        return 2

    if not os.path.exists(receiver_script):
        logger.error("Receiver script not found: %s", receiver_script)
        return 1

    try:
        ensure_sudo_nopasswd()
    except RuntimeError as e:
        logger.error("%s", e)
        return 1

    os.makedirs(generated_units_dir, exist_ok=True)

    try:
        passes = load_passes(pass_file)
    except FileNotFoundError as e:
        logger.error("%s", e)
        return 1
    logger.info("Loaded %d passes from %s", len(passes), pass_file)

    scheduled = build_scheduled_passes(passes, pre_start, post_stop)
    scheduled = filter_by_direction(scheduled, config["satellites"])
    logger.info("Keeping %d passes after direction filtering", len(scheduled))

    now = datetime.now(timezone.utc)
    future = filter_future(scheduled, now)
    logger.info("Keeping %d future passes", len(future))

    warn_on_overlaps(future)

    desired = build_desired_units(future, receiver_script, python_bin, str(base_dir), service_user)
    try:
        reconcile_units(desired, generated_units_dir)
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        logger.error("Failed while reconciling units: %s", e)
        return 1

    logger.info("Scheduling complete")
    return 0


if __name__ == "__main__":
    sys.exit(main())
