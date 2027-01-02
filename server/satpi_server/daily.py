"""satpi server: one map per day, made from all passes over a part of the world

Every pass is laid flat on the same map once, when its picture is made (a tile).
The map of a day is then a weighted mean of its tiles: where passes overlap, the
one that saw a place closer to the middle of its strip counts most, because it
looked straight down. The time-lapse shows the same tiles one after the other.

Author: Andreas Horvath
"""

from __future__ import annotations

import logging
import shutil
import time
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

import numpy as np
from PIL import Image

from . import render
from .files import read_json, write_json
from .geo_map import GeoMap, _load_map
from .regions import region
from .settings import MAPS, PASSES, PUBLIC_DATA, PUBLIC_MAPS

EARTH_KM = 6371.0
REDUCE = 3                      # the pictures have about 1 km per pixel, the map 3 or more
GRID = 8                        # positions are calculated for every 8th pixel, the rest lies in between
SHARPNESS = 4                   # how clearly the better view wins
IR_RANGE = 62.0                 # raw values from the warmest place to white
EMPTY = (11, 27, 64)            # color of the web site
COLORS = {"coast": (255, 216, 74), "borders": (255, 154, 60), "capitals": (255, 59, 48), "text": (255, 255, 255)}
TEXT_SIZE = 17
FRAME_WIDTH = 1100              # time-lapse
MIN_FRAMES = 3
KEEP_FRAMES = timedelta(days=30)
LISTED = 400
QUIET_SECONDS = 90              # often two satellites come one after the other
PER_RUN = 2                     # maps in one run of the worker

log = logging.getLogger("satpi")


class Area(NamedTuple):
    lat: float                  # middle of the map
    lon: float
    width_km: float
    height_km: float
    km: float                   # per pixel


AREAS: Dict[str, Area] = {
    "Europe": Area(51, 11, 5400, 4500, 3),
    "Africa": Area(3, 19, 8200, 8800, 6),
    "Asia": Area(38, 92, 10500, 8400, 6),
    "North America": Area(47, -98, 8400, 7200, 5),
    "South America": Area(-22, -61, 6600, 8400, 5),
    "Oceania": Area(-26, 147, 9000, 6600, 6),
    "Antarctica": Area(-90, 0, 7200, 7200, 5),
}


class FlatMap(GeoMap):
    """Equal-area map (Lambert azimuthal) that can be drawn on like a picture of a pass."""

    def __init__(self, area: Area) -> None:
        self._area, self._center, self._map = area, area.lon, _load_map()
        self.width, self.height = round(area.width_km / area.km), round(area.height_km / area.km)
        self._kept: Dict[Tuple[str, ...], List[np.ndarray]] = {}

    def pixel_of(self, points: np.ndarray, beyond: bool = False) -> np.ndarray:
        a = self._area
        lon, lat, lat0 = np.radians(points[:, 0] - a.lon), np.radians(points[:, 1]), np.radians(a.lat)
        c = np.sin(lat0) * np.sin(lat) + np.cos(lat0) * np.cos(lat) * np.cos(lon)
        k = EARTH_KM / a.km * np.sqrt(2 / np.maximum(1 + c, 1e-9))
        x = k * np.cos(lat) * np.sin(lon) + self.width / 2 - 0.5
        y = self.height / 2 - 0.5 - k * (np.cos(lat0) * np.sin(lat) - np.sin(lat0) * np.cos(lat) * np.cos(lon))
        near = (c > -0.2) & (np.abs(x - self.width / 2) < self.width) & (np.abs(y - self.height / 2) < self.height)
        return np.where(near[:, None], np.column_stack((x, y)), np.nan)

    def place_of(self, x: np.ndarray, y: np.ndarray) -> np.ndarray:
        """Longitude and latitude of pixels."""
        a = self._area
        x, y = (x - self.width / 2 + 0.5) * a.km / EARTH_KM, (self.height / 2 - 0.5 - y) * a.km / EARTH_KM
        r, lat0 = np.hypot(x, y), np.radians(a.lat)
        c = 2 * np.arcsin(np.clip(r / 2, 0, 1))
        r = np.maximum(r, 1e-12)
        lat = np.arcsin(np.clip(np.cos(c) * np.sin(lat0) + y * np.sin(c) * np.cos(lat0) / r, -1, 1))
        lon = np.arctan2(x * np.sin(c), r * np.cos(lat0) * np.cos(c) - y * np.sin(lat0) * np.sin(c))
        return np.column_stack(((np.degrees(lon) + a.lon + 180) % 360 - 180, np.degrees(lat)))

    def _bounds(self) -> Tuple[float, float, float, float]:
        return -181, 181, -89, 89

    def _lines(self, layers: Tuple[str, ...]) -> List[np.ndarray]:
        if layers not in self._kept:
            self._kept[layers] = super()._lines(layers)
        return self._kept[layers]


@lru_cache(maxsize=2)
def flat_map(name: str) -> FlatMap:
    return FlatMap(AREAS[name])


# --- Tiles -------------------------------------------------------------------

def _between(coarse: np.ndarray, height: int, width: int) -> np.ndarray:
    """Values of every pixel from those of every GRID-th one."""
    y, x = np.arange(height) / GRID, np.arange(width) / GRID
    i, j = y.astype(int), x.astype(int)
    u, v = (y - i)[:, None].astype(np.float32), (x - j)[None].astype(np.float32)
    c = coarse.astype(np.float32)
    top, bottom = c[i][:, j] * (1 - v) + c[i][:, j + 1] * v, c[i + 1][:, j] * (1 - v) + c[i + 1][:, j + 1] * v
    return top * (1 - u) + bottom * u


def lay_flat(geo: GeoMap, target: FlatMap, pixels: np.ndarray, valid: np.ndarray) -> Optional[np.ndarray]:
    """Pixels of a pass on the map: height x width x (colors + 1). The last layer is 0 without data,
    else 1 at the edge of the strip up to 255 in its middle."""
    rows, columns = np.arange(target.height // GRID + 2) * GRID, np.arange(target.width // GRID + 2) * GRID
    gx, gy = np.meshgrid(columns, rows)
    at = geo.pixel_of(target.place_of(gx.ravel().astype(float), gy.ravel().astype(float)), beyond=True).reshape(*gx.shape, 2)
    x, y = (_between(at[..., k], target.height, target.width) for k in (0, 1))
    inside = (x >= 0) & (x <= geo.width - 1) & (y >= 0) & (y <= geo.height - 1)     # False for NaN
    if not inside.any():
        return None

    # Smaller first, otherwise fine clouds would turn into noise
    layers = pixels if pixels.ndim == 3 else pixels[..., None]
    h, w = geo.height // REDUCE, geo.width // REDUCE
    def small(a: np.ndarray) -> np.ndarray:
        return a[:h * REDUCE, :w * REDUCE].reshape(h, REDUCE, w, REDUCE, -1).mean((1, 3), dtype=np.float32)
    share = small(valid)
    total = small(np.where(valid[..., None], layers, 0))

    px = np.clip((x[inside] - (REDUCE - 1) / 2) / REDUCE, 0, w - 1.001)
    py = np.clip((y[inside] - (REDUCE - 1) / 2) / REDUCE, 0, h - 1.001)
    i, j = py.astype(int), px.astype(int)
    u, v = (py - i)[:, None], (px - j)[:, None]

    def sample(a: np.ndarray) -> np.ndarray:
        return (a[i, j] * (1 - v) + a[i, j + 1] * v) * (1 - u) + (a[i + 1, j] * (1 - v) + a[i + 1, j + 1] * v) * u

    have = sample(share)
    color = sample(total) / np.maximum(have, 1e-3)
    middle = 1 + 254 * (1 - np.abs(2 * x[inside] / (geo.width - 1) - 1))
    out = np.zeros((target.height, target.width, layers.shape[2] + 1), np.uint8)
    out[inside] = np.column_stack((np.clip(np.rint(color), 1, 255), np.where(have[:, 0] > 0.5, np.rint(middle), 0)))
    return out if out[..., -1].any() else None


def infrared(source: render.Source) -> np.ndarray:
    """Cold clouds white, the same scale for every pass. The picture of a single pass is stretched to its own range."""
    return np.rint(1 + 254 * np.clip(source.colder(4) / IR_RANGE, 0, 1)).astype(np.uint8)


def make_tiles(where: Path, info: Dict[str, Any], geo: GeoMap, source: render.Source, products: List[str]) -> None:
    """Called when the picture of a pass is made."""
    for old in where.glob("map_*.png"):
        old.unlink()
    for name in regions_of(info):
        target = flat_map(name)
        for product in ("day", "ir"):
            if product not in products:
                continue
            valid = np.logical_and.reduce([source.valid(c) for c in render.PRODUCTS[product].channels])
            tile = lay_flat(geo, target, render.render_rgb221(source) if product == "day" else infrared(source), valid)
            if tile is not None:
                Image.fromarray(tile).save(where / f"map_{name}_{product}.png", compress_level=2)
        mark(info, name)


def regions_of(info: Dict[str, Any]) -> List[str]:
    reports = [s["report"] for s in info["stations"].values()]
    return sorted({region(r["lat"], r["lon"]) for r in reports if "lat" in r and "lon" in r})


def mark(info: Dict[str, Any], name: str) -> None:
    """The map of this day has to be made again."""
    MAPS.mkdir(parents=True, exist_ok=True)
    (MAPS / f"{info['start'][:10]}_{name}.wanted").touch()


# --- Maps --------------------------------------------------------------------

def blend(tiles: List[np.ndarray]) -> Tuple[np.ndarray, np.ndarray]:
    """Weighted mean of all tiles, and where there is anything at all."""
    total = weights = None
    for t in tiles:
        w = (t[..., -1:].astype(np.float32) / 255) ** SHARPNESS
        color = t[..., :-1].astype(np.float32) * w
        total, weights = (color, w) if total is None else (total + color, weights + w)
    have = weights[..., 0] > 0
    out = np.empty((*have.shape, 3), np.uint8)
    out[:] = EMPTY
    out[have] = np.rint(total[have] / weights[have])
    return out, have


def compose(date: str, name: str) -> Optional[Dict[str, Any]]:
    """Make the maps of one day. None without any pass."""
    target = flat_map(name)
    passes = []
    for path in sorted(PASSES.glob(f"{date}_*/pass.json")):
        tiles = {p: path.parent / f"map_{name}_{p}.png" for p in ("day", "ir")}
        tiles = {p: f for p, f in tiles.items() if f.exists()}
        if tiles:
            info = read_json(path)
            passes.append(({"id": info["id"], "sat": info["satellite"], "start": info["start"]}, tiles))
    passes.sort(key=lambda p: p[0]["start"])
    if not passes:
        return None

    def load(file: Path) -> np.ndarray:
        with Image.open(file) as image:
            return np.array(image)

    folder = PUBLIC_MAPS / name.replace(" ", "-") / date
    part = folder.with_name(f".{date}.part")
    shutil.rmtree(part, ignore_errors=True)
    part.mkdir(parents=True)
    result: Dict[str, Any] = {"date": date, "region": name, "width": target.width, "height": target.height, "version": int(time.time())}
    # A pass is either in the map of the day or in that of the night
    for kind, chosen in (("day", [(i, t["day"]) for i, t in passes if "day" in t]),
                         ("night", [(i, t["ir"]) for i, t in passes if "day" not in t])):
        if chosen:
            pixels, have = blend([load(f) for _, f in chosen])
            image = target.draw(Image.fromarray(pixels), ["coast", "borders", "capitals"], COLORS, TEXT_SIZE, False, have)
            image.save(part / f"{kind}.webp", quality=82, method=4)
            result[kind] = [i for i, _ in chosen]

    film = [(i, t["ir"]) for i, t in passes if "ir" in t]
    if len(film) >= MIN_FRAMES:
        now = np.empty((target.height, target.width, 3), np.float32)
        now[:] = EMPTY
        seen = np.zeros((target.height, target.width), bool)
        size = (FRAME_WIDTH, round(target.height * FRAME_WIDTH / target.width))
        for i, file in film:
            t = load(file)
            soft = np.clip(t[..., -1:].astype(np.float32) / 40, 0, 1)   # no hard edge
            soft = np.where(seen[..., None], soft, (t[..., -1:] > 0).astype(np.float32))
            now[seen] = now[seen] * 0.8 + np.float32(EMPTY) * 0.2       # older clouds fade
            now = now * (1 - soft) + t[..., :1] * soft
            seen |= t[..., -1] > 0
            image = target.draw(Image.fromarray(np.rint(now).astype(np.uint8)), ["coast", "borders"], COLORS, TEXT_SIZE, False)
            image.resize(size, Image.LANCZOS).save(part / f"{i['id']}.webp", quality=68, method=4)
        result["film"] = [i for i, _ in film]
    shutil.rmtree(folder, ignore_errors=True)
    part.rename(folder)
    return result


def update_maps() -> None:
    """Make the maps that are wanted, and the list for the web site."""
    changed = False
    wanted = [p for p in MAPS.glob("*.wanted") if time.time() - p.stat().st_mtime >= QUIET_SECONDS]
    for path in sorted(wanted, reverse=True)[:PER_RUN]:
        started, before = time.monotonic(), path.stat().st_mtime
        date, name = path.stem.split("_", 1)
        record = MAPS / f"{path.stem}.json"
        try:
            result = compose(date, name)
        except Exception:
            log.exception("The map %s cannot be made", path.stem)
            path.unlink()
            continue
        if result:
            write_json(record, result)
        elif record.exists():
            record.unlink()
            shutil.rmtree(PUBLIC_MAPS / name.replace(" ", "-") / date, ignore_errors=True)
        if path.stat().st_mtime == before:              # else another pass came in meanwhile
            path.unlink()
        changed = True
        log.info("Map of %s, %s: %.0f s", date, name, time.monotonic() - started)
    oldest = f"{datetime.now(timezone.utc) - KEEP_FRAMES:%Y-%m-%d}"
    for record in MAPS.glob("*.json"):
        if record.stem[:10] < oldest:
            result = read_json(record)
            if "film" in result:                        # the two maps stay for good
                folder = PUBLIC_MAPS / result["region"].replace(" ", "-") / result["date"]
                for i in result.pop("film"):
                    (folder / f"{i['id']}.webp").unlink(missing_ok=True)
                write_json(record, result)
                changed = True
    if changed or not (PUBLIC_DATA / "maps.json").exists():
        records = sorted(MAPS.glob("*.json"), key=lambda p: p.stem, reverse=True)[:LISTED]
        write_json(PUBLIC_DATA / "maps.json", [read_json(p) for p in records])
