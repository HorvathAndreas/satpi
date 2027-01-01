"""satpi server: pictures from the image packets of METEOR-M N2-3 / N2-4

Decodes the packets, puts the lines in place by their time stamps, corrects the
geometry (scan angle and earth curvature) and colors the result. geo_map.py
adds coastlines, borders and cities.

Author: Andreas Horvath
"""

from __future__ import annotations

import math
from typing import Callable, Dict, List, NamedTuple, Optional, Tuple

import numpy as np

from .frames import MCU_PER_PACKET, Place, place_of

WIDTH = 1568                # pixels per line
LINE_BLOCK_US = 1231070.0   # time between two blocks of 8 lines
MAX_TIME_OFFSET_US = 1_500_000_000

# --- Geometry ----------------------------------------------------------------

EARTH_RADIUS_KM = 6371.0
ORBIT_HEIGHT_KM = 820.0
SWATH_KM = 2800.0

# --- Rendering ---------------------------------------------------------------

DARK_LEVEL = 20             # a visible channel below this holds only noise
MIN_CONTRAST = 20           # never stretch less than this range (noise)


# --- JPEG-like image packets -------------------------------------------------
# Tables: ITU T.81 (standard JPEG luminance). Packet layout follows
# meteor_decode by dbdexter-dev (MIT license, see station/src/LICENSE).

QUANT = np.array([
    16, 11, 10, 16, 24, 40, 51, 61, 12, 12, 14, 19, 26, 58, 60, 55,
    14, 13, 16, 24, 40, 57, 69, 56, 14, 17, 22, 29, 51, 87, 80, 62,
    18, 22, 37, 56, 68, 109, 103, 77, 24, 35, 55, 64, 81, 104, 113, 92,
    49, 64, 78, 87, 103, 121, 120, 101, 72, 92, 95, 98, 112, 100, 103, 99])
ZIGZAG = [
    0, 1, 8, 16, 9, 2, 3, 10, 17, 24, 32, 25, 18, 11, 4, 5,
    12, 19, 26, 33, 40, 48, 41, 34, 27, 20, 13, 6, 7, 14, 21, 28,
    35, 42, 49, 56, 57, 50, 43, 36, 29, 22, 15, 23, 30, 37, 44, 51,
    58, 59, 52, 45, 38, 31, 39, 46, 53, 60, 61, 54, 47, 55, 62, 63]
AC_COUNTS = [0, 2, 1, 3, 3, 2, 4, 3, 5, 5, 4, 4, 0, 0, 1, 125]
AC_SYMBOLS = bytes.fromhex(
    "01020300041105122131410613516107227114328191a1082342b1c11552d1f0"
    "2433627282090a161718191a25262728292a3435363738393a43444546474849"
    "4a535455565758595a636465666768696a737475767778797a83848586878889"
    "8a92939495969798999aa2a3a4a5a6a7a8a9aab2b3b4b5b6b7b8b9bac2c3c4c5"
    "c6c7c8c9cad2d3d4d5d6d7d8d9dae1e2e3e4e5e6e7e8e9eaf1f2f3f4f5f6f7f8"
    "f9fa")
DC_COUNTS = [0, 1, 5, 1, 1, 1, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0]


def _huffman_table(counts: List[int], symbols: bytes) -> List[int]:
    """Lookup for the next 16 bits: length << 8 | symbol, 0 = invalid."""
    table = [0] * 65536
    code = index = 0
    for length, count in enumerate(counts, start=1):
        for _ in range(count):
            start = code << (16 - length)
            size = 1 << (16 - length)
            table[start:start + size] = [length << 8 | symbols[index]] * size
            code += 1
            index += 1
        code <<= 1
    return table


AC_TABLE = _huffman_table(AC_COUNTS, AC_SYMBOLS)
DC_TABLE = _huffman_table(DC_COUNTS, bytes(range(12)))


def _huffman_decode(data: bytes, out: np.ndarray) -> bool:
    """Decode 14 blocks of coefficients into *out* (14 x 64). False if damaged."""
    total = len(data) * 8
    bits = int.from_bytes(data, "big") << 64        # zeros behind the end
    pos = 0
    dc = 0
    for block in range(MCU_PER_PACKET):
        entry = DC_TABLE[(bits >> (total + 48 - pos)) & 0xFFFF]
        if not entry:
            return False
        pos += entry >> 8
        size = entry & 0xFF
        if size:
            value = (bits >> (total + 64 - pos - size)) & ((1 << size) - 1)
            pos += size
            dc += value if value >> (size - 1) else value - (1 << size) + 1
        out[block, 0] = dc
        k = 1
        while k < 64:
            if pos > total:
                return False
            entry = AC_TABLE[(bits >> (total + 48 - pos)) & 0xFFFF]
            if not entry:
                return False
            pos += entry >> 8
            symbol = entry & 0xFF
            if symbol == 0:                          # end of block
                break
            k += symbol >> 4
            size = symbol & 15
            if k > 63:
                return False
            if size:
                value = (bits >> (total + 64 - pos - size)) & ((1 << size) - 1)
                pos += size
                out[block, ZIGZAG[k]] = value if value >> (size - 1) else value - (1 << size) + 1
            k += 1
        if pos > total + 7:
            return False
    return True


def _idct_matrix() -> np.ndarray:
    x, u = np.arange(8)[:, None], np.arange(8)[None, :]
    m = np.cos((2 * x + 1) * u * np.pi / 16) / 2
    m[:, 0] *= math.sqrt(0.5)
    return m.astype(np.float32)


def _quant_table(quality: int) -> np.ndarray:
    ratio = 5000 // quality if quality < 50 else 200 - 2 * quality
    return np.maximum(1, (QUANT * ratio // 50 + 1) // 2).astype(np.float32)


class Channels(NamedTuple):
    pixels: Dict[int, np.ndarray]       # channel number -> lines x 1568, uint8
    valid: Dict[int, np.ndarray]        # same shape, True where data arrived
    packets: int
    damaged: int
    line_of: Dict[int, int]             # time stamp -> number of the strip of 8 lines
    block_lines: np.ndarray             # line number of every received block
    block_seconds: np.ndarray           # and its on-board time in seconds


def read_channels(packets: List[bytes]) -> Channels:
    """Decode the image packets and put them in place by their time stamps."""
    where: List[Place] = []
    qualities: List[int] = []
    coefficients = np.zeros((len(packets), MCU_PER_PACKET, 64), np.int16)
    damaged = 0
    for p in packets:
        place = place_of(p)
        if place is None:
            continue
        target = coefficients[len(where)]
        target[:] = 0
        if not _huffman_decode(p[20:], target):
            damaged += 1
            continue
        where.append(place)
        qualities.append(p[19])
    if not where:
        return Channels({}, {}, 0, damaged, {}, np.empty(0), np.empty(0))

    # Dequantize and transform everything at once
    tables = np.ones((101, 64), np.float32)
    for q in set(qualities):
        tables[q] = _quant_table(q)
    m = _idct_matrix()
    blocks = coefficients[:len(where)].astype(np.float32) * tables[qualities][:, None, :]
    blocks = m @ blocks.reshape(-1, 8, 8) @ m.T
    blocks = np.clip(np.rint(blocks + 128), 0, 255).astype(np.uint8)
    # packets x 14 x 8 x 8 -> packets x 8 lines x 112 pixels
    strips = blocks.reshape(-1, MCU_PER_PACKET, 8, 8).transpose(0, 2, 1, 3).reshape(-1, 8, 112)

    # Line numbers from the time stamps, ignoring stamps far off the median
    stamps = sorted({w[1] for w in where})
    middle = stamps[len(stamps) // 2]
    stamps = [s for s in stamps if abs(s - middle) < MAX_TIME_OFFSET_US]
    line_of = {}
    line = 0
    for i, s in enumerate(stamps):
        if i:
            line += round((s - stamps[i - 1]) / LINE_BLOCK_US)
        line_of[s] = line
    height = (line + 1) * 8
    pixels: Dict[int, np.ndarray] = {}
    valid: Dict[int, np.ndarray] = {}
    for (channel, stamp, block), strip in zip(where, strips):
        if stamp not in line_of:
            continue
        if channel not in pixels:
            pixels[channel] = np.zeros((height, WIDTH), np.uint8)
            valid[channel] = np.zeros((height, WIDTH), bool)
        y, x = line_of[stamp] * 8, block * 8
        pixels[channel][y:y + 8, x:x + 112] = strip
        valid[channel][y:y + 8, x:x + 112] = True
    return Channels(
        pixels, valid, len(where), damaged, line_of,
        np.array([line_of[t] * 8 for t in stamps]), np.array(stamps) / 1e6)


# --- Image processing --------------------------------------------------------

def _scan_columns() -> np.ndarray:
    """Source column for every column of the corrected image.

    The scanner samples at equal angles, so a pixel at the edge covers far more
    ground than one below the satellite.
    """
    half = SWATH_KM / EARTH_RADIUS_KM / 2                       # as seen from the earth's center

    def scan_angle(ground: np.ndarray) -> np.ndarray:
        return np.arctan2(EARTH_RADIUS_KM * np.sin(ground),
                          EARTH_RADIUS_KM * (1 - np.cos(ground)) + ORBIT_HEIGHT_KM)

    edge = float(scan_angle(np.array(half)))
    km_per_pixel = ORBIT_HEIGHT_KM * 2 * edge / WIDTH           # below the satellite
    width = round(SWATH_KM / km_per_pixel)
    ground = ((np.arange(width) + 0.5) / width - 0.5) * 2 * half
    return (scan_angle(ground) / edge + 1) / 2 * WIDTH - 0.5


COLUMNS = _scan_columns()


def rectify(image: np.ndarray) -> np.ndarray:
    """Correct scan angle and earth curvature (linear interpolation)."""
    source = np.clip(COLUMNS, 0, WIDTH - 1)
    left = np.floor(source).astype(int)
    right = np.minimum(left + 1, WIDTH - 1)
    u = (source - left).astype(np.float32)
    return image[:, left] * (1 - u) + image[:, right] * u


def limits(pixels: np.ndarray, valid: np.ndarray) -> Tuple[float, float]:
    low, high = np.percentile(pixels[valid], (0.5, 99.5))
    return float(low), float(max(high, low + MIN_CONTRAST))


def is_dark(pixels: np.ndarray, valid: np.ndarray) -> bool:
    return bool(np.percentile(pixels[valid], 99) < DARK_LEVEL)


class Source:
    """Corrected channels, scaled to 0…1 and computed only once."""

    def __init__(self, channels: Channels, sea: Optional[np.ndarray] = None) -> None:
        self._channels = channels
        self.sea = sea                  # True over water, None without orbit data
        self._scaled: Dict[int, np.ndarray] = {}
        self._valid: Dict[int, np.ndarray] = {}

    def has(self, channel: int) -> bool:
        return channel in self._channels.pixels

    def dark(self, channel: int) -> bool:
        return channel <= 3 and is_dark(self._channels.pixels[channel], self._channels.valid[channel])

    def scaled(self, channel: int) -> np.ndarray:
        if channel not in self._scaled:
            pixels, valid = self._channels.pixels[channel], self._channels.valid[channel]
            low, high = limits(pixels, valid)
            self._scaled[channel] = np.clip((rectify(pixels) - low) / (high - low), 0, 1)
        return self._scaled[channel]

    def colder(self, channel: int) -> np.ndarray:
        """How far every pixel lies below the warmest area, in raw values."""
        pixels, valid = self._channels.pixels[channel], self._channels.valid[channel]
        return limits(pixels, valid)[1] - rectify(pixels)

    def valid(self, channel: int) -> np.ndarray:
        if channel not in self._valid:
            columns = np.clip(np.rint(COLUMNS), 0, WIDTH - 1).astype(int)
            self._valid[channel] = self._channels.valid[channel][:, columns]
        return self._valid[channel]


# --- The images --------------------------------------------------------------

# Raw values below the warmest area (usually the sea) and their color. The two
# satellites are calibrated differently, so fixed raw values would not work.
COLD_COLORS = [
    (0, (15, 15, 15)), (31, (195, 195, 195)), (32, (120, 215, 235)), (36, (50, 190, 200)),
    (40, (90, 200, 90)), (44, (250, 220, 70)), (48, (240, 120, 40)), (52, (190, 30, 40))]
# Over water: warm water is dark blue, low clouds turn gray, high clouds as above
SEA_COLORS = [(0, (5, 18, 56)), (8, (14, 42, 96)), (15, (48, 78, 122)), (23, (140, 150, 165))] + COLD_COLORS[1:]


def _bytes(image: np.ndarray, valid: np.ndarray) -> np.ndarray:
    """0…1 -> 1…255; 0 (black) is kept for missing data."""
    out = np.rint(1 + 254 * image).astype(np.uint8)
    out[~valid] = 0
    return out


def render_ir(source: Source) -> np.ndarray:
    return _bytes(1 - source.scaled(4), source.valid(4))


def _colorize(values: np.ndarray, colors) -> np.ndarray:
    steps = [step for step, _ in colors]
    return np.dstack([np.rint(np.interp(values, steps, [c[i] for _, c in colors])) for i in range(3)]).astype(np.uint8)


def render_ircolor(source: Source) -> np.ndarray:
    colder = source.colder(4)
    out = _colorize(colder, COLD_COLORS)
    if source.sea is not None:
        out[source.sea] = _colorize(colder[source.sea][None], SEA_COLORS)[0]
    out[~source.valid(4)] = 0
    return out


def render_rgb221(source: Source) -> np.ndarray:
    # Only where both channels arrived, otherwise the colors would be wrong
    valid = source.valid(1) & source.valid(2)
    one, two = _bytes(source.scaled(1), valid), _bytes(source.scaled(2), valid)
    return np.dstack((two, two, one))


class Product(NamedTuple):
    title: str
    channels: Tuple[int, ...]
    render: Callable[[Source], np.ndarray]


# The first one that is possible becomes the main picture of a pass
PRODUCTS: Dict[str, Product] = {
    "day": Product("Daylight", (1, 2), render_rgb221),
    "ir": Product("Infrared", (4,), render_ir),
    "ircolor": Product("Cloud temperature", (4,), render_ircolor),
}


def possible(source: Source) -> List[str]:
    """Products whose channels were transmitted and are not dark."""
    return [name for name, p in PRODUCTS.items()
            if all(source.has(c) and not source.dark(c) for c in p.channels)]


def strip_edges() -> List[float]:
    """Borders of the 14 packets of a line in the corrected picture, 0 … 1."""
    place = np.arange(len(COLUMNS))
    edges = np.interp(np.arange(0, WIDTH + 1, 112) - 0.5, COLUMNS, place, left=0, right=len(COLUMNS))
    return [round(float(e) / len(COLUMNS), 5) for e in edges]
