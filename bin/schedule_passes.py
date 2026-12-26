#!/usr/bin/env python3
"""satpi – schedule_passes

Keeps the per-pass systemd units in sync with the predicted passes.

Reads the predicted pass data, works out which passes should still be
received and reconciles the installed units with that list: one service and
one timer per pass, written to generated_units_dir and linked into
/etc/systemd/system. Units that are already correct are left untouched, new
or changed ones are written and (re)started, obsolete ones are removed. Units
of a pass that is currently being received are never touched.

Each service is invoked as:
    ExecStart=<python> <receiver_script> --pass-id <pass_id>
The receiver script looks the pass up in the pass file by that id.

Author: Andreas Horvath
Project: Autonomous, config-driven satellite reception pipeline for Raspberry Pi
"""

from __future__ import annotations

import argparse
import glob
import json
import logging
import os
import re
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, NamedTuple, Optional, Sequence

sys.path.insert(0, str(Path(__file__).parent.parent / "lib"))
from read_config import read_config, ConfigError
from log_setup import configure_logger
from satpi_util import isoformat_utc

# --- Constants ---------------------------------------------------------------

LOG_MAX_BYTES = 1_000_000
LOG_BACKUP_COUNT = 5
SYSTEMCTL_TIMEOUT = 30  # seconds
RECENT_PASS_GRACE_SECONDS = 60  # keep passes that just started within this window

SYSTEMD_UNIT_DIR = "/etc/systemd/system"
UNIT_PREFIX = "satpi-pass-"
UNIT_EXTENSIONS = ("service", "timer")

logger = logging.getLogger("satpi.schedule")


# --- Logging -----------------------------------------------------------------

def setup_logging(log_dir: str) -> None:
    configure_logger(
        logger,
        log_file=os.path.join(log_dir, "schedule_passes.log"),
        max_bytes=LOG_MAX_BYTES, backup_count=LOG_BACKUP_COUNT,
    )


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


def sudo_systemctl(*args: str, check: bool = False) -> subprocess.CompletedProcess:
    return run(["sudo", "systemctl", *args], check=check)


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


# --- Pass direction ----------------------------------------------------------

# 45° sectors, each centred on its compass point (north = 337.5°..22.5°).
CARDINALS = (
    "north", "northeast", "east", "southeast",
    "south", "southwest", "west", "northwest",
)
DIRECTION_KEYS = ("direction", "pass_direction", "flight_direction")
AOS_AZIMUTH_KEYS = ("aos_azimuth_deg", "aos_azimuth", "start_azimuth_deg", "start_azimuth")
LOS_AZIMUTH_KEYS = ("los_azimuth_deg", "los_azimuth", "end_azimuth_deg", "end_azimuth")


def _first_present(d: dict[str, Any], keys: Iterable[str]) -> Optional[Any]:
    for k in keys:
        if d.get(k) not in (None, ""):
            return d[k]
    return None


def _normalize_direction(value: Any) -> Optional[str]:
    if value is None:
        return None
    s = str(value).strip().lower().replace("-", "_").replace(" ", "_")
    return s or None


def _azimuth_to_cardinal(azimuth_deg: float) -> str:
    az = float(azimuth_deg) % 360.0
    return CARDINALS[int((az + 22.5) // 45.0) % len(CARDINALS)]


def determine_pass_direction(pass_entry: dict[str, Any]) -> str:
    """Return a normalized direction label, reconstructing it from azimuths if needed."""
    explicit = _first_present(pass_entry, DIRECTION_KEYS)
    if explicit is not None:
        return _normalize_direction(explicit) or "all"

    aos = _first_present(pass_entry, AOS_AZIMUTH_KEYS)
    los = _first_present(pass_entry, LOS_AZIMUTH_KEYS)
    if aos is None or los is None:
        return "all"
    return f"{_azimuth_to_cardinal(aos)}_to_{_azimuth_to_cardinal(los)}"


# --- Pass loading / preparation ---------------------------------------------

@dataclass(frozen=True)
class ScheduledPass:
    """One predicted pass plus the reception window scheduled around it."""

    satellite: str
    pass_id: str
    start: str                 # predicted start, as written in the pass file
    scheduled_start: datetime  # start - pre_start
    scheduled_end: datetime    # end + post_stop
    direction: str

    @property
    def unit_base(self) -> str:
        """Unit name without the .service/.timer extension."""
        stamp = self.scheduled_start.strftime("%Y%m%dT%H%M%SZ")
        return f"{UNIT_PREFIX}{stamp}-{sanitize_name(self.satellite)}"

    @property
    def label(self) -> str:
        return f"{self.satellite} ({self.direction}) at {isoformat_utc(self.scheduled_start)}"


def load_passes(pass_file: str) -> list[dict[str, Any]]:
    if not os.path.exists(pass_file):
        raise FileNotFoundError(f"Pass file not found: {pass_file}")
    with open(pass_file, "r", encoding="utf-8") as f:
        data = json.load(f)
    return data.get("passes", [])


def build_scheduled_passes(
    passes: Sequence[dict[str, Any]],
    pre_start_seconds: int,
    post_stop_seconds: int,
) -> list[ScheduledPass]:
    """Turn raw pass entries into ScheduledPass objects, ordered by start."""
    scheduled = [
        ScheduledPass(
            satellite=p["satellite"],
            pass_id=p.get("pass-id", ""),
            start=p["start"],
            scheduled_start=parse_utc(p["start"]) - timedelta(seconds=pre_start_seconds),
            scheduled_end=parse_utc(p["end"]) + timedelta(seconds=post_stop_seconds),
            direction=determine_pass_direction(p),
        )
        for p in passes
    ]
    return sorted(scheduled, key=lambda sp: sp.scheduled_start)


def filter_future(
    scheduled_passes: Sequence[ScheduledPass],
    now: datetime,
    grace_seconds: int = RECENT_PASS_GRACE_SECONDS,
) -> list[ScheduledPass]:
    """Keep passes whose scheduled start is still ahead, or started <grace> seconds ago."""
    cutoff = now - timedelta(seconds=grace_seconds)
    return [p for p in scheduled_passes if p.scheduled_start > cutoff]


def filter_by_direction(
    scheduled_passes: Sequence[ScheduledPass],
    satellites_cfg: Sequence[dict[str, Any]],
) -> list[ScheduledPass]:
    """Keep passes of enabled satellites that match the configured pass_direction."""
    by_name = {s["name"]: s for s in satellites_cfg}
    kept: list[ScheduledPass] = []
    for p in scheduled_passes:
        sat_cfg = by_name.get(p.satellite)
        if sat_cfg is None:
            logger.warning("No satellite config found for pass '%s' – skipping", p.satellite)
            continue
        if not sat_cfg.get("enabled", True):
            continue

        allowed = _normalize_direction(sat_cfg.get("pass_direction", "all"))
        if allowed in (None, "all") or p.direction == allowed:
            kept.append(p)
        else:
            logger.info(
                "Skipping %s pass at %s: direction %s != required %s",
                p.satellite, p.start, p.direction, allowed,
            )
    return kept


def warn_on_overlaps(passes: Sequence[ScheduledPass]) -> None:
    """Log a warning for any pair of passes whose scheduled windows overlap."""
    ordered = sorted(passes, key=lambda p: p.scheduled_start)
    for a, b in zip(ordered, ordered[1:]):
        if b.scheduled_start < a.scheduled_end:
            logger.warning(
                "Overlap: %s ends %s, %s starts %s",
                a.satellite, isoformat_utc(a.scheduled_end),
                b.satellite, isoformat_utc(b.scheduled_start),
            )


# --- Unit file generation ----------------------------------------------------

class UnitContent(NamedTuple):
    """Desired file contents for one pass's unit pair."""

    service: str
    timer: str


def _service_content(
    p: ScheduledPass,
    receiver_script: str,
    python_bin: str,
    base_dir: str,
    service_user: Optional[str],
) -> str:
    user_line = f"User={service_user}\n" if service_user else ""
    # ExecStart is a systemd-parsed command, not a shell command. Keeping the
    # arguments minimal and data-free avoids any quoting issues.
    return (
        "[Unit]\n"
        f"Description=SATPI pass receiver for {p.label}\n"
        "After=network-online.target\n"
        "Wants=network-online.target\n"
        "\n"
        "[Service]\n"
        "Type=oneshot\n"
        f"{user_line}"
        f"WorkingDirectory={base_dir}\n"
        f"ExecStart={python_bin} {receiver_script} --pass-id {p.pass_id}\n"
    )


def _timer_content(p: ScheduledPass) -> str:
    return (
        "[Unit]\n"
        f"Description=SATPI timer for {p.label}\n"
        "\n"
        "[Timer]\n"
        f"OnCalendar={systemd_time(p.scheduled_start)}\n"
        # systemd's default AccuracySec=1min lets the timer fire up to a
        # minute late, rounded to the full minute — eating the pre_start
        # buffer and colliding with other :00-aligned jobs (noise-corr).
        "AccuracySec=1s\n"
        f"Unit={p.unit_base}.service\n"
        "\n"
        "[Install]\n"
        "WantedBy=timers.target\n"
    )


def build_desired_units(
    future_passes: Sequence[ScheduledPass],
    receiver_script: str,
    python_bin: str,
    base_dir: str,
    service_user: Optional[str],
) -> dict[str, UnitContent]:
    """Map unit base name -> desired service/timer content."""
    desired: dict[str, UnitContent] = {}
    for p in future_passes:
        if not p.pass_id:
            logger.warning("Pass missing pass-id, skipping: %s", p.satellite)
            continue
        desired[p.unit_base] = UnitContent(
            service=_service_content(p, receiver_script, python_bin, base_dir, service_user),
            timer=_timer_content(p),
        )
    return desired


# --- File helpers ------------------------------------------------------------

def write_file_atomic(path: str, content: str) -> None:
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(content)
        os.replace(tmp, path)
    finally:
        # Only still there if writing or replacing failed.
        try:
            os.remove(tmp)
        except OSError:
            pass


def _read_text(path: str) -> Optional[str]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return f.read()
    except OSError:
        return None


def _is_linked(unit_path: str) -> bool:
    link = os.path.join(SYSTEMD_UNIT_DIR, os.path.basename(unit_path))
    return os.path.islink(link) and os.path.realpath(link) == os.path.realpath(unit_path)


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

@dataclass
class ReconcilePlan:
    """Desired unit base names, sorted into what has to happen to each."""

    new: list[str] = field(default_factory=list)
    changed: list[str] = field(default_factory=list)
    unchanged: list[str] = field(default_factory=list)
    running: list[str] = field(default_factory=list)  # pass in progress, hands off


def existing_unit_bases(generated_units_dir: str) -> set[str]:
    """Base names of all satpi-pass units, linked into systemd or lying in
    generated_units_dir (including historic leftovers)."""
    bases: set[str] = set()
    for d in (SYSTEMD_UNIT_DIR, generated_units_dir):
        for ext in UNIT_EXTENSIONS:
            for path in glob.glob(os.path.join(d, f"{UNIT_PREFIX}*.{ext}")):
                bases.add(os.path.basename(path)[: -(len(ext) + 1)])
    return bases


def _is_up_to_date(base: str, content: UnitContent, generated_units_dir: str) -> bool:
    """True if both unit files have the desired content and are linked into systemd."""
    svc_path = os.path.join(generated_units_dir, f"{base}.service")
    tmr_path = os.path.join(generated_units_dir, f"{base}.timer")
    return (
        _read_text(svc_path) == content.service
        and _read_text(tmr_path) == content.timer
        and _is_linked(svc_path)
        and _is_linked(tmr_path)
    )


def plan_reconcile(
    desired: dict[str, UnitContent],
    existing: set[str],
    generated_units_dir: str,
) -> ReconcilePlan:
    plan = ReconcilePlan()
    for base in sorted(desired):
        if base in existing and systemctl_is_active(f"{base}.service"):
            logger.info("Pass in progress, not touching: %s", base)
            plan.running.append(base)
        elif _is_up_to_date(base, desired[base], generated_units_dir):
            plan.unchanged.append(base)
        elif base in existing:
            plan.changed.append(base)
        else:
            plan.new.append(base)
    return plan


def install_units(
    plan: ReconcilePlan,
    desired: dict[str, UnitContent],
    generated_units_dir: str,
) -> None:
    """Write, link and (re)start new/changed units; revive stopped unchanged timers."""
    to_install = plan.new + plan.changed
    for base in to_install:
        for ext, content in zip(UNIT_EXTENSIONS, desired[base]):
            write_file_atomic(os.path.join(generated_units_dir, f"{base}.{ext}"), content)

    for base in to_install:
        for ext in UNIT_EXTENSIONS:
            path = os.path.join(generated_units_dir, f"{base}.{ext}")
            if sudo_systemctl("link", "--force", path).returncode != 0:
                logger.warning("Failed to link %s", path)
    if to_install:
        sudo_systemctl("daemon-reload", check=True)

    for base in plan.new:
        sudo_systemctl("enable", "--now", f"{base}.timer")
    for base in plan.changed:
        sudo_systemctl("enable", f"{base}.timer")
        # restart so a changed OnCalendar/AccuracySec takes effect
        sudo_systemctl("restart", f"{base}.timer")
    for base in plan.unchanged:
        if not systemctl_is_active(f"{base}.timer"):
            logger.info("Restarting inactive timer: %s.timer", base)
            sudo_systemctl("start", f"{base}.timer")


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
        sudo_systemctl("stop", *linked)
        sudo_systemctl("reset-failed", *linked)
        sudo_systemctl("disable", *linked)

    for name in (timer, service):
        try:
            os.remove(os.path.join(generated_units_dir, name))
        except FileNotFoundError:
            pass
        except OSError as e:
            logger.warning("Could not remove %s: %s", name, e)
    return True


def remove_legacy_sidecars(generated_units_dir: str) -> None:
    """Delete <unit>.pass.json files left behind by the old sidecar protocol."""
    for path in glob.glob(os.path.join(generated_units_dir, f"{UNIT_PREFIX}*.pass.json")):
        try:
            os.remove(path)
        except OSError:
            pass


def reconcile_units(
    desired: dict[str, UnitContent],
    generated_units_dir: str,
) -> dict[str, int]:
    existing = existing_unit_bases(generated_units_dir)
    plan = plan_reconcile(desired, existing, generated_units_dir)

    # Activate new/changed units before removing anything.
    install_units(plan, desired, generated_units_dir)
    removed = sum(
        remove_unit_pair(base, generated_units_dir)
        for base in sorted(existing - set(desired))
    )
    remove_legacy_sidecars(generated_units_dir)

    stats = {
        "new": len(plan.new), "changed": len(plan.changed),
        "unchanged": len(plan.unchanged), "running": len(plan.running),
        "removed": removed,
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
  - Unit files: {generated_units_dir}/satpi-pass-*.service and *.timer,
    linked into /etc/systemd/system/
  - Log file: {log_dir}/schedule_passes.log

BEHAVIOR:
  - Reads predicted passes from JSON file
  - Filters out past passes (with grace period for recently-started passes)
  - Filters by pass direction per satellite
  - Warns on overlapping pass windows
  - Compares the wanted service+timer pairs with the installed ones:
      unchanged units are left alone,
      new/changed units are written, linked, enabled and (re)started,
      obsolete units are stopped, disabled and deleted
  - Never touches the units of a pass that is currently being received
  - Deletes leftover satpi-pass-*.pass.json files from older versions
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
