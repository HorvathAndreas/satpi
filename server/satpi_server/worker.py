"""satpi server: turn uploads into pictures

Runs once a minute:  python -m satpi_server.worker
Checks every new upload, adds it to its pass and renders every pass that has
changed. Only one worker runs at a time.

Author: Andreas Horvath
"""

from __future__ import annotations

import fcntl
import logging
import logging.handlers
import os
import shutil
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
from PIL import Image

from . import frames as fr
from . import daily, render
from .files import read_json, write_json
from .geo_map import GeoMap, MapError
from .regions import region
from .settings import DATA, INCOMING, ORBIT, PASSES, PUBLIC_DATA, PUBLIC_PASSES, REJECTED, STATIONS, STATS, UNPLACED
from .statistics import note, publish_statistics

QUIET_SECONDS = int(os.environ.get("SATPI_QUIET_SECONDS", 60))              # render when no further upload arrived for this long
JOIN = timedelta(seconds=60)    # uploads of the same pass overlap, or nearly so
LONGEST = timedelta(minutes=25) # a longer strip would need too much memory. One station alone hears 16 minutes at most
CLOCK_TOLERANCE = timedelta(minutes=5)
PROMPT = timedelta(minutes=30)  # a station normally uploads a pass within this time
LATEST = 300                    # passes in the public list
KEEP_ALL = timedelta(days=30)   # after that only one compressed picture of a pass stays
KEEP_REJECTED = timedelta(days=7)
MIN_FREE_BYTES = 80e9           # the disk is shared with other web sites: below this, older passes shrink earlier
LATE_UPLOADS = timedelta(days=8)        # the api accepts uploads for 7 days, so until then the frames are needed
PREVIEW_WIDTH = 1400
THUMB_WIDTH = 320
DARK, MIN_LIT = 40, 0.1         # a daylight picture is only shown if a tenth of it is brighter than this
MAP_LAYERS = ["coast", "borders", "capitals", "metropolises"]
MAP_COLORS = {"coast": (255, 216, 74), "borders": (255, 154, 60), "capitals": (255, 59, 48),
              "metropolises": (255, 255, 255), "text": (255, 255, 255)}
TEXT_SIZE = 25
BACKGROUND = (11, 27, 64)       # color of the web site, for gaps in the previews

log = logging.getLogger("satpi")


def iso(t: datetime) -> str:
    return f"{t.astimezone(timezone.utc):%Y-%m-%dT%H:%M:%SZ}"


def parse_time(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


# --- Uploads -----------------------------------------------------------------

class SatelliteClockError(Exception):
    """The frames are correct, but the satellite stamped its lines with a wrong time."""


def check_clocks(times: Tuple[datetime, datetime], declared: Tuple[datetime, datetime], received: datetime) -> None:
    """The picture carries the time of the satellite, the upload the time of the station.

    If they differ, the clock of this server tells which one is wrong.
    """
    if declared[0] - CLOCK_TOLERANCE <= times[0] and times[1] <= declared[1] + CLOCK_TOLERANCE:
        return

    def prompt(end: datetime) -> bool:
        return -CLOCK_TOLERANCE <= received - end <= PROMPT

    if times[1] > received + CLOCK_TOLERANCE or (prompt(declared[1]) and not prompt(times[1])):
        raise SatelliteClockError(f"the satellite says {iso(times[0])}, the station {iso(declared[0])}")
    if prompt(times[1]):
        raise fr.FrameError(f"the picture was taken at {iso(times[0])}, outside of the pass. Is the clock of the station right?")
    raise fr.FrameError(f"the picture was taken at {iso(times[0])}, outside of the pass. The clock of the satellite or of the station was wrong")


def find_passes(satellite: int, start: datetime, end: datetime) -> List[Path]:
    """The passes this upload belongs to, the best match first. It can close the gap between two of them."""
    found = []
    for day in {start.date() - timedelta(days=1), start.date(), end.date()}:
        for path in PASSES.glob(f"{day:%Y-%m-%d}_*_M2-{satellite}/pass.json"):
            p = read_json(path)
            p_start, p_end = parse_time(p["start"]), parse_time(p["end"])
            if p_start - JOIN <= end and start <= p_end + JOIN:
                found.append((min(end, p_end) - max(start, p_start), path.parent, p_start, p_end))
    fitting = []
    for _, where, p_start, p_end in sorted(found, reverse=True):
        if max(end, p_end) - min(start, p_start) <= LONGEST:
            fitting.append(where)
            start, end = min(start, p_start), max(end, p_end)
    return fitting


def add_frames(where: Path, info: Dict[str, Any], station: str, frames: Dict[int, bytes], report: Dict[str, Any]) -> None:
    own = where / f"{station}.cadu"
    if own.exists():                                    # second upload of the same pass
        frames = {**fr.parse(own.read_bytes()), **frames}
    own.write_bytes(b"".join(frames[n] for n in fr.in_order(frames)))
    info["stations"][station] = {"frames": len(frames), "report": report}


def absorb(where: Path, info: Dict[str, Any], other: Path) -> None:
    """Two passes turned out to be one: move everything from *other* to *where*."""
    old = read_json(other / "pass.json")
    for name in daily.regions_of(old):
        daily.mark(old, name)
    for station, s in old["stations"].items():
        add_frames(where, info, station, fr.parse((other / f"{station}.cadu").read_bytes()), s["report"])
    info["start"], info["end"] = min(info["start"], old["start"]), max(info["end"], old["end"])
    info["changed"] = time.time()
    write_json(where / "pass.json", info)
    shutil.rmtree(other)
    shutil.rmtree(PUBLIC_PASSES / old["id"], ignore_errors=True)
    log.info("%s is now a part of %s", old["id"], info["id"])


def count(station: str, upload: Dict[str, Any], frames: int, error: str = "") -> None:
    path = STATS / f"{station}.json"
    stats = read_json(path, {"frames": 0, "passes": 0, "empty": 0})
    stats["last"] = upload["received"]
    stats["frames"] += frames
    stats["passes" if frames else "empty"] += 1
    stats["error"] = error
    for name in ("lat", "lon", "antenna", "version"):
        if name in upload["report"]:
            stats[name] = upload["report"][name]
    write_json(path, stats)


def remember(station: str, upload: Dict[str, Any], frames: int, correct: int, fault: str = "", pass_id: Optional[str] = None) -> None:
    """For the statistics. A problem here must not cost a picture."""
    try:
        tle = next((s["l1"], s["l2"]) for s in read_json(ORBIT)["satellites"] if s["number"] == upload["satellite"])
        note(station, upload, tle, frames, correct, fault, pass_id)
    except Exception:
        log.exception("%s: the pass is missing in the statistics", station)


def take(upload: Dict[str, Any], data: bytes) -> None:
    station, satellite = upload["station"], upload["satellite"]
    frames, correct = fr.read(data)
    if not frames:
        # Was it the satellite? Either only its bare wave arrived, or correct frames without a picture
        fault = "empty" if correct else "carrier" if upload["report"].get("carrier") else ""
        log.info("%s heard %s of M2-%d", station, {"": "nothing", "empty": "only empty frames", "carrier": "only the bare wave"}[fault], satellite)
        count(station, upload, 0)
        remember(station, upload, 0, correct, fault)
        return
    packets = fr.packets(frames)
    seen = fr.satellite_of(packets)
    if seen and seen != satellite:
        raise fr.FrameError(f"the frames come from M2-{seen}, not from M2-{satellite}")
    declared = parse_time(upload["start"]), parse_time(upload["end"])
    times = fr.time_range(packets) or declared
    try:
        check_clocks(times, declared, parse_time(upload["received"]))
    except SatelliteClockError as e:
        # Without the time there is no place on the map. The station did its job, so the frames count
        log.warning("%s: %d frames of M2-%d without a picture, %s", station, len(frames), satellite, e)
        remember(station, upload, len(frames), correct, "clock")
        count(station, upload, len(frames), "the clock of the satellite was wrong, so this pass has no picture. Your station is fine")
        UNPLACED.mkdir(parents=True, exist_ok=True)
        name = f"{declared[0]:%Y-%m-%d_%H%M%S}_M2-{satellite}_{station}"
        (UNPLACED / f"{name}.cadu").write_bytes(data)
        write_json(UNPLACED / f"{name}.json", upload)
        return

    known = find_passes(satellite, *times)
    if known:
        where = known[0]
        info = read_json(where / "pass.json")
        info["start"] = iso(min(times[0], parse_time(info["start"])))
        info["end"] = iso(max(times[1], parse_time(info["end"])))
    else:
        where = PASSES / f"{times[0]:%Y-%m-%d_%H%M}_M2-{satellite}"
        number = 1
        while where.exists():                           # two strips can start in the same minute
            number += 1
            where = PASSES / f"{times[0]:%Y-%m-%d_%H%M}-{number}_M2-{satellite}"
        where.mkdir(parents=True)
        info = {"id": where.name, "satellite": satellite, "start": iso(times[0]), "end": iso(times[1]), "stations": {}}
    add_frames(where, info, station, frames, upload["report"])
    info["changed"] = time.time()
    write_json(where / "pass.json", info)
    for other in known[1:]:
        absorb(where, info, other)
    count(station, upload, len(frames))
    remember(station, upload, len(frames), correct, pass_id=info["id"])
    log.info("%s: %d frames for %s", station, len(frames), info["id"])


def ingest() -> None:
    for path in sorted(INCOMING.glob("*.json"), key=lambda p: p.stat().st_mtime):
        cadu = path.with_suffix(".cadu")
        upload = read_json(path)
        try:
            take(upload, cadu.read_bytes())
        except fr.FrameError as e:
            log.warning("%s: upload refused, %s", upload["station"], e)
            count(upload["station"], upload, 0, str(e))
            REJECTED.mkdir(parents=True, exist_ok=True)
            shutil.move(cadu, REJECTED / cadu.name)
            shutil.move(path, REJECTED / path.name)
            continue
        cadu.unlink()
        path.unlink()


# --- Pictures ----------------------------------------------------------------

def received(packets: List[bytes], channels: render.Channels, wanted: Tuple[int, ...]) -> np.ndarray:
    """Strips x 14: did these packets contain all *wanted* channels at this place?"""
    height = max(channels.line_of.values()) + 1
    have = np.zeros((len(wanted), height, 14), bool)
    for place in filter(None, map(fr.place_of, packets)):
        if place.channel in wanted and place.stamp in channels.line_of:
            have[wanted.index(place.channel), channels.line_of[place.stamp], place.block // 14] = True
    return have.all(axis=0)


def as_hex(cells: np.ndarray) -> str:
    """Row by row, 14 bits padded to 16: four hex digits per strip."""
    return np.packbits(np.pad(cells, ((0, 0), (0, 2))), axis=1).tobytes().hex()


def save_picture(image: Image.Image, valid: np.ndarray, where: Path, name: str) -> Dict[str, str]:
    full, preview = f"{name}.jpg", f"{name}.webp"
    image.save(where / full, quality=88, optimize=True)
    pixels = np.array(image)
    pixels[~valid] = BACKGROUND
    small = Image.fromarray(pixels)
    small = small.resize((PREVIEW_WIDTH, round(image.height * PREVIEW_WIDTH / image.width)), Image.LANCZOS)
    small.save(where / preview, quality=72, method=4)
    small.reduce(PREVIEW_WIDTH // THUMB_WIDTH).save(where / f"{name}-small.webp", quality=70, method=4)
    return {"full": full, "preview": preview}


def publish(where: Path) -> None:
    started = time.monotonic()
    info = read_json(where / "pass.json")
    names = sorted(info["stations"])
    own = [fr.parse((where / f"{n}.cadu").read_bytes()) for n in names]
    merged, conflicts = fr.merge(own)
    if conflicts:
        log.warning("%s: %d frames differ between stations", info["id"], conflicts)
    packets = fr.packets(merged)
    channels = render.read_channels(packets)
    # Orbit data are only exact for some days, so every pass keeps its own
    orbit = info.get("orbit") or next([s["l1"], s["l2"]] for s in read_json(ORBIT)["satellites"] if s["number"] == info["satellite"])
    info["orbit"] = orbit
    public = {"id": info["id"], "satellite": f"METEOR-M N2-{info['satellite']}", "start": info["start"], "end": info["end"],
              "frames": len(merged), "stations": [], "pictures": []}
    shared = [sum(n in o for o in own) for n in merged]
    only = {n: sum(1 for number, k in zip(merged, shared) if k == 1 and number in o) for n, o in zip(names, own)}
    public["shared"] = sum(k > 1 for k in shared)
    for n in names:
        public["stations"].append({"id": n, "frames": info["stations"][n]["frames"], "only": only[n]})

    if channels.pixels:
        geo = GeoMap(info["satellite"], tuple(orbit), channels.block_lines, channels.block_seconds,
                     next(iter(channels.pixels.values())).shape[0], render.COLUMNS)
        turn = geo.northbound
        source = render.Source(channels, geo.sea() if 4 in channels.pixels else None)
        part = PUBLIC_PASSES / f".{info['id']}.part"
        shutil.rmtree(part, ignore_errors=True)
        part.mkdir(parents=True)
        products = render.possible(source)
        for name in products:
            product = render.PRODUCTS[name]
            valid = np.logical_and.reduce([source.valid(c) for c in product.channels])
            pixels = product.render(source)
            if name == "day" and (pixels.max(axis=-1)[valid] > DARK).mean() < MIN_LIT:
                continue                                # night, nothing to see
            if turn:
                pixels = pixels[::-1, ::-1]
            image = geo.draw(Image.fromarray(np.ascontiguousarray(pixels)), MAP_LAYERS, MAP_COLORS, TEXT_SIZE, turn, valid)
            shown = valid[::-1, ::-1] if turn else valid
            public["pictures"].append({"name": name, "title": product.title, "width": image.width, "height": image.height,
                                       **save_picture(image, shown, part, name)})
        try:
            daily.make_tiles(where, info, geo, source, products)
        except Exception:
            log.exception("%s is missing on the map of the day", info["id"])
        if products:
            wanted = render.PRODUCTS[products[0]].channels
            cells = received(packets, channels, wanted)
            edges = render.strip_edges()
            public["complete"] = round(100 * float(cells.mean()))
            public["strips"] = len(cells)
            public["edges"] = [round(1 - e, 5) for e in reversed(edges)] if turn else edges
            for station, o in zip(public["stations"], own):
                mine = received(fr.packets(o), channels, wanted)
                station["cells"] = as_hex(mine[::-1, ::-1] if turn else mine)
        write_json(part / "pass.json", public)
        final = PUBLIC_PASSES / info["id"]
        shutil.rmtree(final, ignore_errors=True)
        os.rename(part, final)
    info.update(rendered=time.time(), tiles=True, frames=len(merged), main=public["pictures"][0]["name"] if public["pictures"] else None,
                complete=public.get("complete", 0), version=int(time.time()))
    write_json(where / "pass.json", info)
    log.info("%s: %d frames from %s, %s, %.0f s", info["id"], len(merged), ", ".join(names),
             ", ".join(p["name"] for p in public["pictures"]) or "no picture", time.monotonic() - started)


def render_changed() -> None:
    for path in sorted(PASSES.glob("*/pass.json"), reverse=True)[:200]:
        info = read_json(path)
        if info["changed"] <= info.get("rendered", 0) or time.time() - info["changed"] < QUIET_SECONDS:
            continue
        try:
            publish(path.parent)
        except (MapError, KeyError, ValueError) as e:
            log.exception("%s cannot be rendered", info["id"])
            info["rendered"] = time.time()              # not again until something changes
            info["problem"] = str(e)
            write_json(path, info)


def add_to_maps() -> None:
    """Passes from before there were maps: make their pictures again, one in every run."""
    for path in sorted(PASSES.glob("*/pass.json"), reverse=True):
        info = read_json(path)
        if info.get("rendered") and not info.get("tiles") and not info.get("small") and info.get("main"):
            info["changed"] = time.time()
            info["tiles"] = True
            write_json(path, info)
            return


# --- Disk space --------------------------------------------------------------

def shrink(where: Path, info: Dict[str, Any]) -> None:
    """Keep only the compressed main picture of this pass. About 0.4 MB instead of 10 or more."""
    public = PUBLIC_PASSES / info["id"]
    shown = read_json(public / "pass.json")
    if shown and info.get("main"):
        picture = next(p for p in shown["pictures"] if p["name"] == info["main"])
        picture.update(full=picture["preview"], width=PREVIEW_WIDTH, height=round(picture["height"] * PREVIEW_WIDTH / picture["width"]))
        shown["pictures"] = [picture]
        write_json(public / "pass.json", shown)
        keep = {"pass.json", picture["preview"], f"{info['main']}-small.webp"}
        for file in public.iterdir():
            if file.name not in keep:
                file.unlink()
    for file in (*where.glob("*.cadu"), *where.glob("map_*.png")):
        file.unlink()
    info.update(small=True, version=int(time.time()))
    write_json(where / "pass.json", info)


def save_space() -> None:
    """Once an hour."""
    marker = DATA / "last-cleanup"
    if marker.exists() and time.time() - marker.stat().st_mtime < 3600:
        return
    marker.touch()
    now = datetime.now(timezone.utc)
    done = 0
    for path in sorted(PASSES.glob("*/pass.json")):     # oldest first
        info = read_json(path)
        age = now - parse_time(info["end"])
        if info.get("small") or info.get("rendered", 0) < info["changed"] or age < LATE_UPLOADS:
            continue
        if age > KEEP_ALL or shutil.disk_usage(DATA).free < MIN_FREE_BYTES:
            shrink(path.parent, info)
            done += 1
    if done:
        log.info("%d old passes reduced to one picture", done)
    for file in REJECTED.glob("*"):
        if time.time() - file.stat().st_mtime > KEEP_REJECTED.total_seconds():
            file.unlink()
    for file in UNPLACED.glob("*"):
        if time.time() - file.stat().st_mtime > KEEP_ALL.total_seconds():
            file.unlink()


def public_lists() -> None:
    passes = []
    for path in sorted(PASSES.glob("*/pass.json"), reverse=True):
        p = read_json(path)
        if p.get("main"):
            passes.append({"id": p["id"], "satellite": f"METEOR-M N2-{p['satellite']}", "start": p["start"], "main": p["main"],
                           "frames": p["frames"], "complete": p["complete"], "stations": sorted(p["stations"]),
                           "regions": sorted({region(s["report"]["lat"], s["report"]["lon"]) for s in p["stations"].values() if "lat" in s["report"]}),
                           "version": p["version"]})
        if len(passes) == LATEST:
            break
    write_json(PUBLIC_DATA / "passes.json", passes)
    stations = []
    for path in sorted(STATIONS.glob("*.json")):
        s, stats = read_json(path), read_json(STATS / path.name)
        if s["active"] and stats:
            stations.append({"id": s["id"], **{k: stats[k] for k in ("lat", "lon", "antenna", "last", "frames", "passes") if k in stats}})
    write_json(PUBLIC_DATA / "stations.json", stations)


def main() -> int:
    DATA.mkdir(parents=True, exist_ok=True)
    logfile = logging.handlers.RotatingFileHandler(DATA / "worker.log", maxBytes=2_000_000, backupCount=1)
    logging.basicConfig(handlers=[logfile], level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    with open(DATA / "worker.lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0                                    # the last run is still busy
        os.nice(15)                                     # the other web sites come first
        try:
            ingest()
            render_changed()
            save_space()
            public_lists()
        except Exception:
            log.exception("The worker stopped")
            return 1
        for extra in (publish_statistics, daily.update_maps, add_to_maps):
            try:                                        # the pictures come first, these may fail
                extra()
            except Exception:
                log.exception("%s stopped", extra.__name__)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
