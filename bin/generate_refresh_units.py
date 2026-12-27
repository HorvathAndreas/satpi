#!/usr/bin/env python3
"""satpi – generate_refresh_units

Creates and enables the refresh service and timer for periodic pass planning.
This script manages the higher-level automation layer that regularly updates
TLE data, predicts future passes and regenerates all per-pass systemd units.
Its job is not to receive a pass directly, but to keep the full planning chain
running automatically over time without manual intervention.

The units are systemd user units (systemctl --user), so the pipeline needs
no root to manage them. On a station that still has the system-wide units of
an older version, this script removes those first; that is the one step that
asks for sudo.

Author: Andreas Horvath
Project: Autonomous, Config-driven satellite reception pipeline for Raspberry Pi
"""

import getpass
import logging
import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "lib"))
from read_config import read_config, ConfigError
from log_setup import configure_logger
import user_units

logger = logging.getLogger("satpi.generate_refresh_units")


def setup_logging(log_dir):
    """Setup logging to file and console."""
    configure_logger(logger, log_file=os.path.join(log_dir, "generate_refresh_units.log"))


def run(cmd, *, check=True):
    """Run command with logging."""
    logger.info("Running: %s", " ".join(cmd))
    result = subprocess.run(cmd, capture_output=True, text=True)

    if result.stdout.strip():
        logger.debug("stdout: %s", result.stdout.strip())
    if result.stderr.strip():
        (logger.debug if result.returncode == 0 else logger.warning)(
            "stderr: %s", result.stderr.strip()
        )

    if result.returncode != 0 and check:
        raise RuntimeError(f"Command failed ({result.returncode}): {' '.join(cmd)}")

    return result


def write_file(path, content):
    """Write file atomically."""
    tmp_path = path + ".tmp"
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            f.write(content)
        os.replace(tmp_path, path)
    finally:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass


def remove_legacy_system_units():
    """Remove the pass/refresh units an older installation linked into
    /etc/systemd/system. Needs sudo once; afterwards satpi needs no root."""
    legacy = user_units.legacy_system_units()
    if not legacy:
        return

    services = [u for u in legacy if u.endswith(".service")]
    for unit in services:
        active = subprocess.run(["systemctl", "is-active", "--quiet", unit]).returncode == 0
        if active:
            raise RuntimeError(
                f"{unit} is running right now. Wait until it has finished and run "
                "this script again."
            )

    logger.info("Removing %d system-wide unit(s) of the old installation", len(legacy))
    timers = [u for u in legacy if u.endswith(".timer")]
    # Stop the timers first, so nothing fires while the units go away. Stopping
    # may complain about units systemd has not loaded; only the removal of the
    # links (disable) has to succeed, and that is verified below.
    if timers:
        run(["sudo", "systemctl", "stop", *timers], check=False)
    run(["sudo", "systemctl", "disable", *timers, *services], check=False)
    run(["sudo", "systemctl", "daemon-reload"])
    run(["sudo", "systemctl", "reset-failed", "satpi-pass-*", "satpi-refresh.*"], check=False)

    left = user_units.legacy_system_units()
    if left:
        raise RuntimeError(
            f"Could not remove {len(left)} old unit(s) from "
            f"{user_units.LEGACY_SYSTEM_UNIT_DIR}, e.g. {left[0]}"
        )

    logger.info(
        "Old units removed. The sudoers rule is no longer needed, delete it with: "
        "sudo rm /etc/sudoers.d/satpi-systemctl"
    )


def enable_lingering():
    """Keep the user's systemd instance (and with it the timers) running
    without a login session."""
    if user_units.lingering_enabled():
        return
    user = getpass.getuser()
    logger.info("Enabling lingering for %s", user)
    if subprocess.run(["loginctl", "enable-linger", user], capture_output=True).returncode != 0:
        run(["sudo", "loginctl", "enable-linger", user])


def build_on_calendar(frequency, update_time, weekday):
    """Build systemd OnCalendar value from config parameters."""
    hh, mm = update_time.split(":", 1)

    if frequency == "HOURLY":
        # Run every hour at the configured minute (hh is ignored for hourly)
        return f"*-*-* *:{mm}:00"

    if frequency == "DAILY":
        return f"*-*-* {hh}:{mm}:00"

    if frequency == "WEEKLY":
        weekday_map = {
            "MONDAY": "Mon",
            "TUESDAY": "Tue",
            "WEDNESDAY": "Wed",
            "THURSDAY": "Thu",
            "FRIDAY": "Fri",
            "SATURDAY": "Sat",
            "SUNDAY": "Sun",
        }
        if weekday not in weekday_map:
            raise ValueError(f"Invalid weekly weekday: {weekday}")
        return f"{weekday_map[weekday]} *-*-* {hh}:{mm}:00"

    raise ValueError(f"Unsupported pass_update_frequency: {frequency}")


def make_service_content(base_dir, python_bin):
    """Generate systemd service file content (a user unit, hence no User=)."""
    return (
        "[Unit]\n"
        "Description=SATPI refresh TLE, predict passes, and schedule timers\n"
        "\n"
        "[Service]\n"
        "Type=oneshot\n"
        f"WorkingDirectory={base_dir}\n"
        f"ExecStart={python_bin} {base_dir}/bin/update_tle.py\n"
        f"ExecStart={python_bin} {base_dir}/bin/predict_passes.py\n"
        f"ExecStart={python_bin} {base_dir}/bin/schedule_passes.py\n"
    )


def make_timer_content(on_calendar):
    """Generate systemd timer file content."""
    return (
        "[Unit]\n"
        "Description=Run SATPI refresh on schedule\n"
        "\n"
        "[Timer]\n"
        f"OnCalendar={on_calendar}\n"
        "Persistent=true\n"
        "Unit=satpi-refresh.service\n"
        "\n"
        "[Install]\n"
        "WantedBy=timers.target\n"
    )


def parse_args():
    """Parse command-line arguments."""
    import argparse
    parser = argparse.ArgumentParser(
        description="Generate and enable systemd refresh service and timer for SATPI.",
        epilog="""
WHAT THIS SCRIPT DOES:
  1. Reads scheduling configuration from config/config.ini
  2. Removes system-wide satpi units left by an older version (asks for sudo)
  3. Enables lingering, so the timers run without a login session
  4. Generates satpi-refresh.service and satpi-refresh.timer
  5. Links them into ~/.config/systemd/user/ and starts the timer

  If step 2 removed old units, schedule_passes.py runs right after step 3 to
  recreate the pass timers as user units.

REFRESH SERVICE WORKFLOW:
  The timer triggers automatically on schedule (daily or weekly) and runs:
  • update_tle.py      - Download latest TLE (Two-Line Element) data
  • predict_passes.py  - Compute upcoming satellite passes
  • schedule_passes.py - Generate systemd units for each pass

CONFIGURATION:
  All settings are read from config/config.ini sections:
  • [scheduling] - frequency, time, weekday for refresh schedule
  • [paths]      - Log directory and Python interpreter path

USER UNITS:
  Everything runs as the account that calls this script. Check the timers
  with: systemctl --user list-timers

EXAMPLE:
  python3 bin/generate_refresh_units.py
        """,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    return parser.parse_args()
    # Script reads all configuration from config.ini via read_config.py


def main() -> int:
    """Main entry point."""
    parse_args()

    base_dir = str(Path(__file__).resolve().parent.parent)
    config_path = os.path.join(base_dir, "config", "config.ini")

    try:
        config = read_config(config_path)
    except ConfigError as e:
        print(f"[generate_refresh_units] CONFIG ERROR: {e}", file=sys.stderr)
        return 1

    setup_logging(config["paths"]["log_dir"])

    try:
        systemd_dir = os.path.join(base_dir, "systemd")
        os.makedirs(systemd_dir, exist_ok=True)

        service_path = os.path.join(systemd_dir, "satpi-refresh.service")
        timer_path = os.path.join(systemd_dir, "satpi-refresh.timer")

        service_user = config["systemd"].get("service_user")
        python_bin = config["paths"]["python_bin"]

        frequency = config["scheduling"]["frequency"].strip().upper()
        update_time = config["scheduling"]["time"].strip()
        weekday = config["scheduling"]["weekday"].strip().upper()

        on_calendar = build_on_calendar(frequency, update_time, weekday)

        logger.info("Generating refresh units")
        logger.info("base_dir=%s", base_dir)
        if service_user and service_user != getpass.getuser():
            logger.warning(
                "[systemd] service_user=%s is ignored: the units run as %s, the "
                "account running this script", service_user, getpass.getuser(),
            )
        logger.info("python_bin=%s", python_bin)
        logger.info("on_calendar=%s", on_calendar)

        if os.getuid() == 0:
            raise RuntimeError("Run this as the satpi user, not as root.")
        user_units.ensure_runtime_env()

        had_legacy = bool(user_units.legacy_system_units())
        remove_legacy_system_units()
        enable_lingering()
        user_units.check_user_manager()

        if had_legacy:
            # The old pass timers are gone: recreate them as user units first,
            # so the station is without pass timers as briefly as possible.
            run([python_bin, os.path.join(base_dir, "bin", "schedule_passes.py")])
            logger.info("Pass timers recreated as user units")

        # Generate service and timer files
        write_file(service_path, make_service_content(base_dir, python_bin))
        write_file(timer_path, make_timer_content(on_calendar))

        logger.info("Wrote service unit: %s", service_path)
        logger.info("Wrote timer unit: %s", timer_path)

        # Link and enable units
        sc = user_units.user_systemctl_cmd
        run(sc("link", "--force", service_path))
        run(sc("link", "--force", timer_path))
        run(sc("daemon-reload"))
        run(sc("enable", "satpi-refresh.timer"))
        run(sc("restart", "satpi-refresh.timer"))
        logger.info("Refresh units linked and timer enabled")
        return 0

    except RuntimeError as e:
        logger.error("Setup failed: %s", e)
        return 1
    except Exception as e:
        logger.error("Unexpected error: %s", e, exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
