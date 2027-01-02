"""satpi server: how well does each station receive?

For every upload one line is kept: which pass, how high it climbed, and how many
of the frames the satellite sent arrived. The web site shows the last 30 and 90
days of it.

A pass on which the satellite itself sent nothing useful does not count against a
station. There are two signs of that: a station heard the bare radio wave without
data, or the frames were correct but empty. It only counts if nobody else received
a picture from the same pass.

Author: Andreas Horvath
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import numpy as np

from .files import read_json, write_json
from .settings import HISTORY, PUBLIC_DATA, PUBLIC_STATS, STATIONS

FRAMES_PER_SECOND = 72000 / 8192    # the satellite never stops: without data it sends empty frames
KEEP = timedelta(days=90)
PERIODS = (30, 90)
HEIGHTS = ((0, 15), (15, 25), (25, 35), (35, 50), (50, 70), (70, 91))
RECENT = 40                         # passes in the public list of a station
REFRESH = 6 * 3600                  # old passes drop out of the periods

Entry = Dict[str, Any]


def _time(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def view(tle: Tuple[str, str], lat: float, lon: float, start: datetime, end: datetime) -> Tuple[float, float]:
    """Highest elevation between *start* and *end*, and the seconds above the horizon."""
    from skyfield.api import EarthSatellite, load, wgs84

    scale = load.timescale(builtin=True)
    step = 5
    count = int((end - start).total_seconds() // step) + 1
    times = scale.from_datetimes([start + timedelta(seconds=step * i) for i in range(count)])
    elevation = (EarthSatellite(tle[0], tle[1], "", scale) - wgs84.latlon(lat, lon)).at(times).altaz()[0].degrees
    return float(np.nanmax(elevation)), float((elevation > 0).sum() * step)


def note(station: str, upload: Dict[str, Any], tle: Tuple[str, str], frames: int, correct: int,
         fault: str = "", pass_id: Optional[str] = None) -> None:
    """Remember the result of one upload. *frames* carry pictures, *correct* counts the empty ones as well."""
    report = upload["report"]
    if "lat" not in report or "lon" not in report:
        return
    up, seconds = view(tle, report["lat"], report["lon"], _time(upload["start"]), _time(upload["end"]))
    sent = seconds * FRAMES_PER_SECOND
    if up < 1 or sent < 100:
        return
    path = HISTORY / f"{station}.json"
    oldest = f"{datetime.now(timezone.utc) - KEEP:%Y-%m-%dT%H:%M:%SZ}"
    same = (upload["satellite"], upload["start"])
    entries = [e for e in read_json(path, []) if e["start"] >= oldest and (e["sat"], e["start"]) != same]
    entry = {"sat": upload["satellite"], "start": upload["start"], "end": upload["end"], "up": round(up), "frames": frames,
             "share": min(100, round(100 * correct / sent))}
    if fault:
        entry["fault"] = fault
    if pass_id:
        entry["id"] = pass_id
    if report.get("recovered"):
        entry["recovered"] = report["recovered"]
    entries.append(entry)
    write_json(path, sorted(entries, key=lambda e: e["start"]), private=True)


def satellite_faults(histories: Dict[str, List[Entry]]) -> List[Entry]:
    """Passes on which the satellite sent no picture, newest first."""
    everything = [e for entries in histories.values() for e in entries]
    found: List[Entry] = []
    for e in sorted((e for e in everything if e.get("fault")), key=lambda e: e["start"], reverse=True):
        def overlaps(o: Entry) -> bool:
            return o["sat"] == e["sat"] and o["start"] <= e["end"] and e["start"] <= o["end"]

        if any(overlaps(f) for f in found):
            continue
        # A picture of somebody else proves that the satellite was fine
        if any(overlaps(o) and o["frames"] and not o.get("fault") for o in everything):
            continue
        found.append({k: e[k] for k in ("sat", "start", "end", "fault")})
    return found


def _group(entries: List[Entry]) -> Dict[str, Any]:
    heard = sum(e["share"] > 0 for e in entries)
    return {"passes": len(entries), "heard": heard, "share": round(sum(e["share"] for e in entries) / len(entries)) if entries else None}


def summary(entries: List[Entry], faults: List[Entry], now: datetime) -> Dict[str, Any]:
    def by_satellite(e: Entry) -> bool:
        return not e["share"] and any(f["sat"] == e["sat"] and f["start"] <= e["end"] and e["start"] <= f["end"] for f in faults)

    periods = {}
    for days in PERIODS:
        since = f"{now - timedelta(days=days):%Y-%m-%dT%H:%M:%SZ}"
        inside = [e for e in entries if e["start"] >= since]
        counted = [e for e in inside if not by_satellite(e)]
        received = [e for e in counted if e["share"] > 0]
        best = max((e for e in received if not e.get("fault")), key=lambda e: (e["share"], e["frames"]), default=None)
        periods[str(days)] = {
            **_group(counted), "faults": len(inside) - len(counted),
            "best": best and {k: best[k] for k in ("share", "up", "start", "sat", "id") if k in best},
            "lowest": min((e["up"] for e in received), default=None),
            "recovered": sum(e.get("recovered", 0) for e in counted),
            "satellites": [{"sat": n, **_group([e for e in counted if e["sat"] == n])} for n in sorted({e["sat"] for e in counted})],
            "heights": [{"from": low, "to": min(high, 90), **_group(g)} for low, high in HEIGHTS
                        if (g := [e for e in counted if low <= e["up"] < high])]}
    recent = []
    for e in reversed(entries[-RECENT:]):
        shown = {k: e[k] for k in ("sat", "start", "up", "share", "frames", "id", "recovered", "fault") if k in e}
        if by_satellite(e):
            shown["satellite"] = True
        recent.append(shown)
    return {"since": entries[0]["start"] if entries else None, "periods": periods, "recent": recent}


def publish_statistics() -> None:
    """Write the public files again if a station has sent something."""
    marker = PUBLIC_DATA / "faults.json"
    files = {p.stem: p for p in HISTORY.glob("*.json")}
    if not files:
        return
    if marker.exists():
        made = marker.stat().st_mtime
        newest = max([p.stat().st_mtime for p in files.values()] + [p.stat().st_mtime for p in STATIONS.glob("*.json")])
        if made > newest and time.time() - made < REFRESH:
            return
    histories = {station: read_json(path, []) for station, path in files.items()}
    faults, now = satellite_faults(histories), datetime.now(timezone.utc)
    shown = set()
    for station, entries in histories.items():
        record = read_json(STATIONS / f"{station}.json")
        if record and record["active"]:
            write_json(PUBLIC_STATS / f"{station}.json", {"id": station, **summary(entries, faults, now)})
            shown.add(f"{station}.json")
    for path in PUBLIC_STATS.glob("*.json"):
        if path.name not in shown:
            path.unlink()                               # blocked, or has left
    write_json(marker, faults[:50])
