"""satpi server: where everything is

ROOT is the directory of the web space. Only httpdocs is visible from outside.

  ROOT/satpi/       this program
  ROOT/data/        keys of the stations, uploads, frames of every pass
  ROOT/httpdocs/    web site, pictures and public data
"""

import os
from pathlib import Path

ROOT = Path(os.environ.get("SATPI_ROOT") or Path(__file__).resolve().parents[2])
DATA = ROOT / "data"
WWW = ROOT / "httpdocs"

STATIONS = DATA / "stations"        # one file per station: key (hash), owner
STATS = DATA / "stats"              # one file per station: counters, last upload
HISTORY = DATA / "history"          # one file per station: result of every pass
MAPS = DATA / "maps"                # one file per day and part of the world
INCOMING = DATA / "incoming"        # written by httpdocs/api/upload.php
REJECTED = DATA / "rejected"
UNPLACED = DATA / "unplaced"        # correct frames, but the clock of the satellite was wrong
PASSES = DATA / "passes"            # <pass>/<station>.cadu and pass.json
PUBLIC_PASSES = WWW / "passes"      # <pass>/*.webp, *.jpg and pass.json
PUBLIC_MAPS = WWW / "maps"          # <part of the world>/<day>/*.webp
PUBLIC_DATA = WWW / "data"
PUBLIC_STATS = PUBLIC_DATA / "stats"    # one file per station
ORBIT = PUBLIC_DATA / "orbit.json"  # orbit data and frequency, read by stations and web site
