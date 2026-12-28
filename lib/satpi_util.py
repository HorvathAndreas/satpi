#!/usr/bin/env python3
"""satpi – satpi_util

Small helpers shared by several satpi scripts.

Author: Andreas Horvath
Project: satpi
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = BASE_DIR / "config" / "config.ini"
EPHEMERIS_FILE = "de421.bsp"
EPHEMERIS_DIR = BASE_DIR / "lib" / "data"
EPHEMERIS_DOWNLOAD_DIR = "/tmp/skyfield"


def resolve_config_path(cli_value: Optional[str] = None) -> str:
    """Path of the config file: the --config value if given, else config/config.ini."""
    if cli_value:
        return os.path.abspath(cli_value)
    return str(DEFAULT_CONFIG_PATH)


def isoformat_utc(dt: datetime) -> str:
    """Format *dt* as UTC with second precision and a trailing 'Z'."""
    return (
        dt.astimezone(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def normalize_sat_name(name: str) -> str:
    """Upper-case *name* and collapse dashes, underscores and runs of
    whitespace to single spaces, so 'meteor_m2-4' matches 'METEOR M2 4'."""
    return " ".join(name.strip().upper().replace("-", " ").replace("_", " ").split())


def skyfield_loader():
    """Skyfield Loader for the directory that holds the DE421 ephemeris.

    Uses the copy in lib/data when it is there, so nothing has to be
    downloaded. Only without that copy does Skyfield download the
    file to a temporary directory (which is empty again after a reboot).
    """
    from skyfield.api import Loader

    if (EPHEMERIS_DIR / EPHEMERIS_FILE).is_file():
        return Loader(str(EPHEMERIS_DIR))
    return Loader(EPHEMERIS_DOWNLOAD_DIR)
