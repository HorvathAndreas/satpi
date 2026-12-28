"""satpi – geo_map

Position of METEOR-M images on the earth, and the map drawn on top of them.

The time stamp of every line and the orbit (TLE) give the position of the
satellite, the scan angle of every pixel gives the point on the ground. Used by
satpirender.py.

The alignment values were measured with coastlines on 25 passes from December
2026; the map fits to about one pixel (1 km).

Map data: Natural Earth 1:10m (public domain), packed in lib/data/map.npz.

Author: Andreas Horvath
Project: satpi – Autonomous satellite reception pipeline
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, NamedTuple, Optional, Tuple

import numpy as np
from PIL import Image, ImageDraw, ImageFont

MAP_FILE = Path(__file__).resolve().parent / "data" / "map.npz"

RAW_WIDTH = 1568
LINE_SECONDS = 1.23107 / 8
EPOCH = datetime(2000, 12, 31, tzinfo=timezone.utc)     # day 0 of the on-board clock

# WGS84
EARTH_A = 6378.137
EARTH_F = 1 / 298.257223563
EARTH_B = EARTH_A * (1 - EARTH_F)
EARTH_E2 = EARTH_F * (2 - EARTH_F)
EARTH_ROTATION = 7.2921159e-5

RASTER_DEGREES = 0.01       # resolution of the land/sea mask, about 1 km
MAX_LATITUDE = 89.0


class MapError(Exception):
    """The position cannot be calculated; the message says why."""


class Alignment(NamedTuple):
    """How the imager is mounted, in degrees and seconds."""
    time_offset: float
    roll: float
    yaw: float
    edge: float             # scan angle at the edge of the image


# Key: satellite number in the telemetry of the imager
SATELLITES: Dict[int, Tuple[str, int, Alignment]] = {
    3: ("METEOR-M2 3", 57166, Alignment(0.08, -0.523, 0.05, 55.12)),
    4: ("METEOR-M2 4", 59051, Alignment(-0.606, -0.569, 0.24, 55.13)),
}


def _load_map() -> Dict[str, np.ndarray]:
    try:
        with np.load(MAP_FILE) as f:
            data = {k: f[k] for k in f.files}
    except OSError as e:
        raise MapError(f"cannot read map data: {e}") from e
    for layer in ("land", "lakes", "borders"):          # stored as differences of 1/10000 degree
        data[f"{layer}_points"] = np.cumsum(data[f"{layer}_points"], axis=0, dtype=np.int64) / 1e4
    return data


def read_tle(path: str, norad_id: int) -> Tuple[str, str]:
    try:
        with open(path, encoding="utf-8") as f:
            lines = [line.rstrip() for line in f]
    except OSError as e:
        raise MapError(f"cannot read TLE file: {e}") from e
    for one, two in zip(lines, lines[1:]):
        if one.startswith("1 ") and two.startswith("2 ") and one[2:7].strip() == str(norad_id):
            return one, two
    raise MapError(f"satellite {norad_id} is not in {path}")


class GeoMap:
    """Position of every pixel of a corrected (not rotated) image."""

    def __init__(
        self,
        satellite: int,
        tle_file: str,
        block_lines: np.ndarray,        # line number of each received block of 8 lines
        block_seconds: np.ndarray,      # and its time, seconds since EPOCH
        height: int,
        columns: np.ndarray,            # raw column for every column of the image
    ) -> None:
        if satellite not in SATELLITES:
            raise MapError(f"unknown satellite number {satellite}")
        self.name, norad_id, self._alignment = SATELLITES[satellite]
        tle = read_tle(tle_file, norad_id)
        self.height, self.width = height, len(columns)
        self._columns = columns
        self._map = _load_map()

        # Time of the track points every 16 lines, with some margin at both ends
        self._track_lines = np.arange(-160, height + 176, 16, dtype=float)
        order = np.argsort(block_lines)
        x, t = block_lines[order].astype(float), block_seconds[order]
        seconds = np.interp(self._track_lines, x, t)
        for outside, end in ((self._track_lines < x[0], 0), (self._track_lines > x[-1], -1)):
            seconds[outside] = t[end] + (self._track_lines[outside] - x[end]) * LINE_SECONDS
        self._orbit(tle, seconds + self._alignment.time_offset)

        middle = len(self._track_lines) // 2
        p = self._position[middle]
        self._center = float(np.degrees(np.arctan2(p[1], p[0])))
        self._grid()

    # -- geometry --------------------------------------------------------------

    def _orbit(self, tle: Tuple[str, str], seconds: np.ndarray) -> None:
        """Satellite position and viewing directions in earth-fixed coordinates."""
        from skyfield.api import EarthSatellite, load
        from skyfield.framelib import itrs

        scale = load.timescale(builtin=True)
        orbit = EarthSatellite(tle[0], tle[1], self.name, scale)
        times = scale.from_datetimes([EPOCH + timedelta(seconds=float(s)) for s in seconds])
        self.start = EPOCH + timedelta(seconds=float(seconds[0]))
        self.tle_age_days = abs(self.start - orbit.epoch.utc_datetime()).total_seconds() / 86400
        position, velocity = orbit.at(times).frame_xyz_and_velocity(itrs)
        p, v = position.km.T, velocity.km_per_s.T
        if not np.isfinite(p).all():
            raise MapError("the orbit data do not fit the time of the pass")
        v = v + np.cross([0.0, 0.0, EARTH_ROTATION], p)       # flight direction without earth rotation

        lon = np.arctan2(p[:, 1], p[:, 0])
        flat = np.hypot(p[:, 0], p[:, 1])
        lat = np.arctan2(p[:, 2], flat)
        for _ in range(4):
            n = EARTH_A / np.sqrt(1 - EARTH_E2 * np.sin(lat) ** 2)
            lat = np.arctan2(p[:, 2] + EARTH_E2 * n * np.sin(lat), flat)
        down = -np.column_stack((np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat)))
        side = np.cross(v, down)
        side /= np.linalg.norm(side, axis=1)[:, None]
        ahead = np.cross(down, side)
        yaw = np.radians(self._alignment.yaw)
        self._position, self._down = p, down
        self._side = side * np.cos(yaw) + ahead * np.sin(yaw)
        self._ahead = ahead * np.cos(yaw) - side * np.sin(yaw)

    def _angles(self, raw_columns: np.ndarray) -> np.ndarray:
        a = self._alignment
        return np.radians((raw_columns + 0.5 - RAW_WIDTH / 2) / (RAW_WIDTH / 2) * a.edge + a.roll)

    def _grid(self) -> None:
        """Latitude and relative longitude on a coarse grid (track points x 175)."""
        self._grid_columns = np.linspace(0, self.width - 1, 175)
        angles = self._angles(np.interp(self._grid_columns, np.arange(self.width), self._columns))
        look = (self._down[:, None, :] * np.cos(angles)[None, :, None]
                + self._side[:, None, :] * np.sin(angles)[None, :, None])
        scale = np.array([1 / EARTH_A, 1 / EARTH_A, 1 / EARTH_B])
        p, d = self._position[:, None, :] * scale, look * scale
        a, b, c = (d * d).sum(-1), (d * p).sum(-1), (p * p).sum(-1) - 1
        root = b * b - a * c
        if (root <= 0).any():
            raise MapError("the view does not hit the earth")
        ground = self._position[:, None, :] + look * ((-b - np.sqrt(root)) / a)[..., None]
        self._lat = np.degrees(np.arctan2(
            ground[..., 2], np.hypot(ground[..., 0], ground[..., 1]) * (1 - EARTH_F) ** 2))
        lon = np.degrees(np.arctan2(ground[..., 1], ground[..., 0]))
        self._lon = self._relative(lon)

    def _relative(self, lon: np.ndarray) -> np.ndarray:
        """Longitude relative to the middle of the pass, so that 180 degrees is no edge."""
        return (lon - self._center + 180) % 360 - 180

    def _bounds(self) -> Tuple[float, float, float, float]:
        return (self._lon.min() - 0.5, self._lon.max() + 0.5,
                max(self._lat.min() - 0.5, -MAX_LATITUDE), min(self._lat.max() + 0.5, MAX_LATITUDE))

    def pixel_of(self, points: np.ndarray) -> np.ndarray:
        """Image position (x, y) of points given as lon, lat; NaN if not in view."""
        lon, lat = np.radians(points[:, 0]), np.radians(points[:, 1])
        n = EARTH_A / np.sqrt(1 - EARTH_E2 * np.sin(lat) ** 2)
        ground = np.column_stack((n * np.cos(lat) * np.cos(lon), n * np.cos(lat) * np.sin(lon),
                                  n * (1 - EARTH_E2) * np.sin(lat)))
        out = np.full((len(points), 2), np.nan)
        offset = (self._position * self._ahead).sum(1)
        for start in range(0, len(points), 20000):
            g = ground[start:start + 20000]
            # Distance ahead of the scan plane; the point is scanned where it becomes zero
            ahead = g @ self._ahead.T - offset
            crossing = (ahead[:, :-1] > 0) & (ahead[:, 1:] <= 0)
            i = crossing.argmax(1)
            row = np.arange(len(g))
            one, two = ahead[row, i], ahead[row, i + 1]
            u = np.where(crossing[row, i], one / np.where(one == two, 1, one - two), 0)[:, None]

            def at(values: np.ndarray) -> np.ndarray:
                return values[i] * (1 - u) + values[i + 1] * u

            view = g - at(self._position)
            depth, across = (view * at(self._down)).sum(1), (view * at(self._side)).sum(1)
            angle = np.degrees(np.arctan2(across, depth)) - self._alignment.roll
            raw = angle / self._alignment.edge * (RAW_WIDTH / 2) + RAW_WIDTH / 2 - 0.5
            x = np.interp(raw, self._columns, np.arange(self.width), left=np.nan, right=np.nan)
            y = self._track_lines[i] + u[:, 0] * 16
            visible = crossing[row, i] & (np.linalg.norm(view, axis=1) < 3500) & (depth > 0)
            out[start:start + len(g)] = np.where(visible[:, None], np.column_stack((x, y)), np.nan)
        return out

    # -- land and sea ----------------------------------------------------------

    def _fill(self, layer: str, west: float, north: float, size: Tuple[int, int]) -> np.ndarray:
        """Raster of the areas of *layer*, holes left out.

        Every outline crossed from the left toggles between outside and inside.
        Not done with ImageDraw.polygon: Pillow 11.1 fills single wrong rows.
        """
        points, offsets = self._map[f"{layer}_points"], self._map[f"{layer}_offsets"]
        start = np.arange(len(points))
        end = start + 1
        end[offsets[1:] - 1] = offsets[:-1]                 # close every ring
        # In pixels, measured to the middle of the pixel
        x = (points[:, 0] - self._center - west) / RASTER_DEGREES - 0.5
        y = (north - points[:, 1]) / RASTER_DEGREES - 0.5
        first = np.clip(np.ceil(np.minimum(y[start], y[end])), 0, size[1]).astype(int)
        last = np.clip(np.ceil(np.maximum(y[start], y[end])), 0, size[1]).astype(int)
        edge = np.flatnonzero(last > first)
        count = (last - first)[edge]
        before = np.repeat(np.cumsum(count) - count, count)
        edge = np.repeat(edge, count)
        row = first[edge] + np.arange(len(edge)) - before
        a, b = start[edge], end[edge]
        cross = x[a] + (row - y[a]) / (y[b] - y[a]) * (x[b] - x[a])
        toggle = np.zeros((size[1], size[0] + 1), np.uint8)
        for turn in (-360, 0, 360):
            column = np.clip(np.ceil(cross + turn / RASTER_DEGREES), 0, size[0]).astype(int)
            np.bitwise_xor.at(toggle, (row, column), 1)
        return np.bitwise_xor.accumulate(toggle, axis=1)[:, :-1].astype(bool)

    def sea(self) -> np.ndarray:
        """True for every pixel over the sea or a large lake."""
        west, east, south, north = self._bounds()
        size = (int((east - west) / RASTER_DEGREES) + 1, int((north - south) / RASTER_DEGREES) + 1)
        mask = ~self._fill("land", west, north, size) | self._fill("lakes", west, north, size)

        # Position of every pixel, interpolated from the grid
        columns = np.arange(self.width)
        lat = np.stack([np.interp(columns, self._grid_columns, r) for r in self._lat]).astype(np.float32)
        lon = np.stack([np.interp(columns, self._grid_columns, r) for r in self._lon]).astype(np.float32)
        out = np.empty((self.height, self.width), bool)
        place = (np.arange(self.height) - self._track_lines[0]) / 16
        for y in range(self.height):
            i = int(place[y])
            u = np.float32(place[y] - i)
            row = (north - (lat[i] * (1 - u) + lat[i + 1] * u)) / RASTER_DEGREES
            column = ((lon[i] * (1 - u) + lon[i + 1] * u) - west) / RASTER_DEGREES
            out[y] = mask[np.clip(row, 0, size[1] - 1).astype(int), np.clip(column, 0, size[0] - 1).astype(int)]
        return out

    # -- drawing ---------------------------------------------------------------

    def _lines(self, layers: Tuple[str, ...]) -> List[np.ndarray]:
        """Connected pieces of the lines of *layers* in image coordinates."""
        west, east, south, north = self._bounds()
        pieces: List[np.ndarray] = []
        for layer in layers:
            points, offsets = self._map[f"{layer}_points"], self._map[f"{layer}_offsets"]
            x = self._relative(points[:, 0])
            near = (x > west) & (x < east) & (points[:, 1] > south) & (points[:, 1] < north)
            index = np.flatnonzero(near)
            if not len(index):
                continue
            xy = self.pixel_of(points[index])
            line = np.searchsorted(offsets, index, side="right")
            jump = np.abs(np.diff(xy, axis=0)).max(1)
            broken = (np.diff(index) != 1) | (np.diff(line) != 0) | ~(jump < 150)
            for piece in np.split(xy, np.flatnonzero(broken) + 1):
                if len(piece) > 1:
                    pieces.append(piece)
        return pieces

    def draw(
        self,
        image: Image.Image,
        layers: List[str],
        colors: Dict[str, Tuple[int, int, int]],
        text_size: int,
        rotated: bool,
        shown: Optional[np.ndarray] = None,
    ) -> Image.Image:
        """Return a copy of *image* with coast, borders and cities.

        *shown* marks pixels with data; cities elsewhere are left out.
        """
        out = image.convert("RGB")

        def turn(xy: np.ndarray) -> np.ndarray:
            return np.array([self.width - 1, self.height - 1]) - xy if rotated else xy

        for layer, sources in (("borders", ("borders",)), ("coast", ("land", "lakes"))):
            if layer not in layers:
                continue
            # Twice the size and reduced again: smooth lines
            mask = Image.new("L", (self.width * 2, self.height * 2), 0)
            pen = ImageDraw.Draw(mask)
            for piece in self._lines(sources):
                pen.line((turn(piece) * 2).ravel().tolist(), fill=255, width=3)
            out.paste(colors[layer], mask=mask.reduce(2))
        city_layers = [layer for layer in ("capitals", "metropolises") if layer in layers]
        self._draw_cities(out, city_layers, colors, text_size, turn, shown)
        return out

    def _draw_cities(self, image, layers, colors, text_size, turn, shown) -> None:
        pen = ImageDraw.Draw(image)
        font = ImageFont.load_default(text_size)
        radius = max(3, text_size // 6)
        outline = max(1, text_size // 12)
        dark = (0, 0, 0)
        taken: List[Tuple[float, float, float, float]] = []
        cities = []
        for layer in layers:                            # in each layer the largest city first
            for name, raw in zip(self._map[f"{layer}_names"], self.pixel_of(self._map[f"{layer}_points"])):
                if np.isnan(raw).any() or not (0 <= raw[0] < self.width and 0 <= raw[1] < self.height):
                    continue
                if shown is not None and not shown[int(raw[1]), int(raw[0])]:
                    continue
                x, y = turn(raw)
                cities.append((str(name), x, y))
                box = (x - radius, y - radius, x + radius, y + radius)
                taken.append(box)
                pen.ellipse(box, fill=colors[layer], outline=dark, width=outline)
        for name, x, y in cities:
            gap = radius + text_size // 4
            for anchor, dx, dy in (("lm", gap, 0), ("rm", -gap, 0), ("mb", 0, -gap), ("mt", 0, gap)):
                box = pen.textbbox((x + dx, y + dy), name, font=font, anchor=anchor, stroke_width=outline)
                inside = box[0] >= 0 and box[1] >= 0 and box[2] < self.width and box[3] < self.height
                free = all(box[2] < t[0] or box[0] > t[2] or box[3] < t[1] or box[1] > t[3] for t in taken)
                if inside and free:
                    pen.text((x + dx, y + dy), name, font=font, anchor=anchor, fill=colors["text"],
                             stroke_width=outline, stroke_fill=dark)
                    taken.append(box)
                    break
