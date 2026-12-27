"""satpi – user_units

The satpi timers and services are systemd *user* units: they live in the
service account's own systemd instance (``systemctl --user``), so the pipeline
can manage them without root. Lingering keeps that instance running without a
login session (``loginctl enable-linger``).

Older installations had the same units linked into /etc/systemd/system and
managed them with ``sudo systemctl``. ``legacy_system_units()`` finds those so
callers can refuse to schedule a pass twice; ``generate_refresh_units.py``
removes them.
"""

from __future__ import annotations

import getpass
import glob
import os
import subprocess
from typing import List

LEGACY_SYSTEM_UNIT_DIR = "/etc/systemd/system"
LEGACY_UNIT_GLOBS = ("satpi-pass-*.service", "satpi-pass-*.timer",
                     "satpi-refresh.service", "satpi-refresh.timer")


def user_unit_dir() -> str:
    """Directory `systemctl --user link/enable` puts its symlinks in."""
    config_home = os.environ.get("XDG_CONFIG_HOME") or os.path.join(
        os.path.expanduser("~"), ".config"
    )
    return os.path.join(config_home, "systemd", "user")


def ensure_runtime_env() -> None:
    """Make `systemctl --user` work where no login session set the variables up
    (cron, `sudo -u`, a system service with User=)."""
    if not os.environ.get("XDG_RUNTIME_DIR"):
        os.environ["XDG_RUNTIME_DIR"] = f"/run/user/{os.getuid()}"


def user_systemctl_cmd(*args: str) -> List[str]:
    ensure_runtime_env()
    return ["systemctl", "--user", *args]


def lingering_enabled() -> bool:
    try:
        r = subprocess.run(
            ["loginctl", "show-user", getpass.getuser(), "--property=Linger", "--value"],
            capture_output=True, text=True, timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return r.returncode == 0 and r.stdout.strip() == "yes"


def check_user_manager() -> None:
    """Raise RuntimeError if the user's systemd instance cannot be reached or
    would not survive the end of the login session."""
    if os.getuid() == 0:
        raise RuntimeError(
            "satpi must not run as root: its timers are systemd user units of "
            "the account that owns the satpi directory."
        )
    ensure_runtime_env()
    try:
        r = subprocess.run(
            user_systemctl_cmd("show", "--property=Version", "--value"),
            capture_output=True, text=True, timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired) as e:
        raise RuntimeError(f"Cannot run systemctl --user: {e}") from e
    if r.returncode != 0:
        raise RuntimeError(
            "The systemd user instance is not reachable "
            f"({r.stderr.strip() or 'no error text'}). "
            f"Enable lingering once with: loginctl enable-linger {getpass.getuser()}"
        )
    if not lingering_enabled():
        raise RuntimeError(
            "Lingering is not enabled, so the pass timers would stop as soon as "
            "you log out. Enable it once with: "
            f"loginctl enable-linger {getpass.getuser()}"
        )


def legacy_system_units() -> List[str]:
    """Names of satpi pass/refresh units still installed system-wide."""
    names = set()
    for pattern in LEGACY_UNIT_GLOBS:
        for path in glob.glob(os.path.join(LEGACY_SYSTEM_UNIT_DIR, pattern)):
            names.add(os.path.basename(path))
    return sorted(names)
