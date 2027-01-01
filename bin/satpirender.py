#!/usr/bin/env python3
"""satpi – satpirender

Render finished images from a CADU file of METEOR-M N2-3 / N2-4 (LRPT 72k), as
written by satpidecode or SatDump.

Decodes the image packets, puts the lines in place by their time stamps,
corrects the geometry (scan angle and earth curvature) and writes one PNG per
requested image. The raw channel images are written by satpidecode.

With orbit data (--tle) the position of every pixel is known: the sea becomes
blue in the colored infrared image, and --overlay draws coastlines, borders,
capitals and other cities of more than 1 million inhabitants on a second copy of every image (<name>_map.png).

Author: Andreas Horvath
Project: satpi – Autonomous satellite reception pipeline
"""

from __future__ import annotations

import argparse
import math
import os
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Callable, Dict, List, NamedTuple, Optional, Tuple

import numpy as np
from PIL import Image, ImageColor

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "lib"))
from geo_map import GeoMap, MapError
from read_config import ConfigError, read_config

VERSION = "1.3.1"

# --- Frame and packet layout -------------------------------------------------

CADU_BYTES = 1024
SYNC_WORD = b"\x1a\xcf\xfc\x1d"
IMAGER_CHANNEL = 5          # virtual channel of the imager; 63 = fill frames
DATA_START, DATA_BYTES = 14, 882
TELEMETRY_APID = 70
FIRST_APID = 64             # APID 64 = channel 1 … 69 = channel 6
WIDTH = 1568                # pixels per line
MCU_PER_PACKET = 14         # 8x8 blocks per packet, 14 packets per line
LINE_BLOCK_US = 1231070.0   # time between two blocks of 8 lines
MAX_TIME_OFFSET_US = 1_500_000_000

# --- Geometry ----------------------------------------------------------------

EARTH_RADIUS_KM = 6371.0
ORBIT_HEIGHT_KM = 820.0
SWATH_KM = 2800.0

# --- Rendering ---------------------------------------------------------------

DARK_LEVEL = 20             # a visible channel below this holds only noise
MIN_CONTRAST = 20           # never stretch less than this range (noise)
MAX_GAP_LINES = 24          # longest gap that --fill-gaps closes
MAX_TLE_AGE_DAYS = 10       # older orbit data are used with a warning

LAYERS = ("coast", "borders", "capitals", "metropolises")
DEFAULT_COLORS = {"coast": "ffd84a", "borders": "ff9a3c", "capitals": "ff3b30",
                  "metropolises": "ffffff", "text": "ffffff"}


class RenderError(Exception):
    """An expected problem, reported without traceback."""


# --- JPEG-like image packets -------------------------------------------------
# Tables: ITU T.81 (standard JPEG luminance). Packet layout follows
# meteor_decode by dbdexter-dev (MIT license, see src/LICENSE).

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


# --- Reading the CADU file ---------------------------------------------------

class Channels(NamedTuple):
    pixels: Dict[int, np.ndarray]       # channel number -> lines x 1568, uint8
    valid: Dict[int, np.ndarray]        # same shape, True where data arrived
    frames: int
    packets: int
    damaged: int
    satellite: int                      # 3 or 4 from the telemetry, 0 = unknown
    block_lines: np.ndarray             # line number of every received block
    block_seconds: np.ndarray           # and its on-board time in seconds


def _image_packets(path: str) -> Tuple[List[bytes], int]:
    """Return the packets of the imager and the number of frames in the file."""
    with open(path, "rb") as f:
        data = f.read()
    if data[:4] != SYNC_WORD:
        raise RenderError(f"{path} is not a CADU file")
    packets: List[bytes] = []
    pending: Optional[bytes] = None
    last = None
    frames = len(data) // CADU_BYTES
    for start in range(0, frames * CADU_BYTES, CADU_BYTES):
        frame = data[start:start + CADU_BYTES]
        if frame[4] >> 6 != 1 or frame[5] & 63 != IMAGER_CHANNEL:
            continue
        counter = int.from_bytes(frame[6:9], "big")
        if last is None or counter != (last + 1) & 0xFFFFFF:
            pending = None                          # frame lost: packet is incomplete
        last = counter
        payload = frame[DATA_START:DATA_START + DATA_BYTES]
        if pending is None:
            first = (frame[12] & 7) << 8 | frame[13]
            if first >= DATA_BYTES:
                continue
            pending = payload[first:]
        else:
            pending += payload
        pos = 0
        while len(pending) - pos >= 6:
            size = (pending[pos + 4] << 8 | pending[pos + 5]) + 7
            if size > 2100:
                pending = None
                break
            if len(pending) - pos < size:
                break
            packets.append(pending[pos:pos + size])
            pos += size
        if pending is not None:
            pending = pending[pos:]
    return packets, frames


def read_channels(path: str, progress: Callable[[float], None]) -> Channels:
    packets, frames = _image_packets(path)
    where: List[Tuple[int, int, int]] = []          # channel, time, first block
    qualities: List[int] = []
    coefficients = np.zeros((len(packets), MCU_PER_PACKET, 64), np.int16)
    damaged = 0
    numbers: Counter = Counter()
    for number, p in enumerate(packets):
        if number % 200 == 0:
            progress(number / len(packets))
        apid = (p[0] & 7) << 8 | p[1]
        if apid == TELEMETRY_APID and len(p) > 26:
            numbers[p[26] >> 4] += 1
        if not FIRST_APID <= apid <= FIRST_APID + 5 or len(p) < 21:
            continue                                # telemetry
        block, quality = p[14], p[19]
        if not 0 < quality <= 100 or block % MCU_PER_PACKET or block >= WIDTH // 8:
            damaged += 1
            continue
        target = coefficients[len(where)]
        target[:] = 0
        if not _huffman_decode(p[20:], target):
            damaged += 1
            continue
        stamp = (int.from_bytes(p[6:8], "big") * 86_400_000_000
                 + int.from_bytes(p[8:12], "big") * 1000 + int.from_bytes(p[12:14], "big"))
        where.append((apid - FIRST_APID + 1, stamp, block))
        qualities.append(quality)
    if not where:
        return Channels({}, {}, frames, 0, damaged, 0, np.empty(0), np.empty(0))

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
        pixels, valid, frames, len(where), damaged,
        numbers.most_common(1)[0][0] if numbers else 0,
        np.array([line_of[t] * 8 for t in stamps]), np.array(stamps) / 1e6)


# --- Image processing --------------------------------------------------------

def fill_gaps(pixels: np.ndarray, valid: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
    """Close gaps of up to MAX_GAP_LINES by blending the lines above and below."""
    pixels, valid = pixels.copy(), valid.copy()
    # Data arrive in strips of 112 pixels, so each strip column is all or nothing
    for x in range(0, WIDTH, 112):
        ok = np.flatnonzero(valid[:, x])
        for a, b in zip(ok[:-1], ok[1:]):
            gap = b - a - 1
            if not 0 < gap <= MAX_GAP_LINES:
                continue
            t = (np.arange(1, gap + 1) / (gap + 1))[:, None]
            top, bottom = pixels[a, x:x + 112].astype(np.float32), pixels[b, x:x + 112]
            pixels[a + 1:b, x:x + 112] = np.rint(top * (1 - t) + bottom * t)
            valid[a + 1:b, x:x + 112] = True
    return pixels, valid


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


def render_channel(source: Source, channel: int) -> np.ndarray:
    return _bytes(source.scaled(channel), source.valid(channel))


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
    description: str
    channels: Tuple[int, ...]
    render: Callable[[Source], np.ndarray]


PRODUCTS: Dict[str, Product] = {
    "ch1": Product("channel 1, visible, 0.5-0.7 um", (1,), lambda s: render_channel(s, 1)),
    "ch2": Product("channel 2, near infrared, 0.7-1.1 um", (2,), lambda s: render_channel(s, 2)),
    "ch3": Product("channel 3, shortwave infrared, 1.6-1.8 um", (3,), lambda s: render_channel(s, 3)),
    "ch4": Product("channel 4, infrared, 3.5-4.1 um, warm is bright", (4,), lambda s: render_channel(s, 4)),
    "ch5": Product("channel 5, thermal infrared, 10.5-11.5 um", (5,), lambda s: render_channel(s, 5)),
    "ch6": Product("channel 6, thermal infrared, 11.5-12.5 um", (6,), lambda s: render_channel(s, 6)),
    "ir": Product("infrared with white clouds, from channel 4", (4,), render_ir),
    "ircolor": Product("infrared, high cold clouds in color, from channel 4", (4,), render_ircolor),
    "rgb221": Product("color from channels 2, 2, 1, daylight only", (1, 2), render_rgb221),
}


# --- Terminal output ---------------------------------------------------------

class Ui:
    """Same look as satpidecode: colors and progress only in a terminal."""

    def __init__(self) -> None:
        self.tty = sys.stderr.isatty()
        self.color = self.tty and not os.environ.get("NO_COLOR")
        self.utf8 = (sys.stderr.encoding or "").lower().replace("-", "") == "utf8"
        self._open = False

    def paint(self, code: str, text: str) -> str:
        return f"\033[{code}m{text}\033[0m" if self.color else text

    def symbol(self, utf8: str, ascii_: str) -> str:
        return utf8 if self.utf8 else ascii_

    def line(self, text: str = "") -> None:
        if self._open:
            sys.stderr.write("\r\033[K")
            self._open = False
        print(text, file=sys.stderr, flush=True)

    def field(self, name: str, text: str) -> None:
        self.line("  " + self.paint("2", f"{name:<9}") + text)

    def progress(self, part: float) -> None:
        if not self.tty:
            return
        done = round(part * 20)
        bar = self.paint("36", self.symbol("━", "=") * done) + self.paint("2", self.symbol("━", "-") * (20 - done))
        sys.stderr.write(f"\r\033[K  {bar} {part * 100:3.0f}%  reading image data")
        sys.stderr.flush()
        self._open = True

    def done(self, name: str, text: str) -> None:
        self.line(f"  {self.paint('32', self.symbol('●', '*'))} {name:<9}{text}")

    def skipped(self, name: str, reason: str) -> None:
        self.line("  " + self.paint("2", f"{self.symbol('○', '-')} {name:<9}{reason}"))


# --- Command line ------------------------------------------------------------

def parse_images(text: str) -> List[str]:
    names = [n.strip().lower() for n in text.split(",") if n.strip()]
    unknown = [n for n in names if n not in PRODUCTS]
    if unknown or not names:
        what = f"unknown image '{unknown[0]}'" if unknown else "no image given"
        raise argparse.ArgumentTypeError(f"{what}. Valid: {', '.join(PRODUCTS)}")
    return list(dict.fromkeys(names))


def parse_overlay(text: str) -> List[str]:
    names = [n.strip().lower() for n in text.split(",") if n.strip()]
    for n in names:
        if n not in LAYERS:
            raise argparse.ArgumentTypeError(f"unknown layer '{n}'. Valid: {', '.join(LAYERS)}")
    if not names:
        raise argparse.ArgumentTypeError(f"no layer given. Valid: {', '.join(LAYERS)}")
    return names


def parse_color(text: str) -> Tuple[int, int, int]:
    text = text.strip()
    if len(text) == 6 and all(c in "0123456789abcdefABCDEF" for c in text):
        text = "#" + text                       # config.ini cannot hold a "#"
    try:
        return ImageColor.getrgb(text)[:3]
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"unknown color '{text}'. Examples: yellow, orange, white, ffcc00") from None


def parse_text_size(text: str) -> int:
    if not text.isdigit() or not 8 <= int(text) <= 200:
        raise argparse.ArgumentTypeError("the text size must be a number from 8 to 200")
    return int(text)


def config_defaults(path: str) -> Dict[str, object]:
    """Settings of [render] and the TLE file; argparse checks them like options."""
    config = read_config(path)
    render = config.get("render", {})
    defaults = dict(render.get("style", {}))
    defaults["fill_gaps"] = render.get("fill_gaps", False)
    for name in ("images", "overlay"):
        if render.get(name):
            defaults[name] = render[name]
    if config["paths"].get("tle_file"):
        defaults["tle"] = config["paths"]["tle_file"]
    return defaults


def parse_args() -> argparse.Namespace:
    if "--list-images" in sys.argv[1:]:
        for name, product in PRODUCTS.items():
            print(f"{name:<9}{product.description}")
        raise SystemExit(0)
    p = argparse.ArgumentParser(
        prog="satpirender",
        allow_abbrev=False,
        description="Render images from a CADU file of METEOR-M N2-3 / N2-4 (LRPT 72k).",
        epilog="Exit code: 0 = images written, 2 = nothing to render, 1 = error",
    )
    p.add_argument("--input", required=True, metavar="FILE", help="CADU file of satpidecode or SatDump")
    p.add_argument("--output-dir", required=True, metavar="DIR", help="directory for the images")
    p.add_argument("--images", type=parse_images, metavar="LIST",
                   help="images to render, e.g. ir,rgb221 (default: all that make sense)")
    p.add_argument("--config", metavar="FILE",
                   help="take images, gaps, map, colors and orbit data from the [render] section of this "
                        "config.ini; other options given here override it")
    p.add_argument("--rotate", action="store_true", help="rotate by 180 degrees (northbound pass)")
    p.add_argument("--fill-gaps", action="store_true",
                   help=f"close gaps of up to {MAX_GAP_LINES} lines from the lines above and below")
    g = p.add_argument_group("map")
    g.add_argument("--tle", metavar="FILE", help="orbit data; colors the sea in ircolor, needed for --overlay")
    g.add_argument("--satellite", type=int, choices=(3, 4), default=0,
                   help="3 = METEOR-M N2-3, 4 = N2-4; only used if the data do not say it")
    g.add_argument("--overlay", type=parse_overlay, metavar="LIST",
                   help="also write <name>_map.png with: " + ", ".join(LAYERS))
    what = {"coast": "coastlines and lakes", "borders": "borders", "capitals": "markers of the capitals",
            "metropolises": "markers of other cities with more than 1 million inhabitants",
            "text": "names of the cities"}
    for name, color in DEFAULT_COLORS.items():
        g.add_argument(f"--color-{name}", type=parse_color, default=color, metavar="COLOR",
                       help=f"color of the {what[name]}, name or RRGGBB (default: {color})")
    g.add_argument("--text-size", type=parse_text_size, default=40, metavar="PIXELS",
                   help="size of the names (default: 40)")
    p.add_argument("--list-images", action="store_true", help="show all images and exit")
    p.add_argument("--version", action="version", version=f"satpirender {VERSION}")
    first = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    first.add_argument("--config")
    config_file = first.parse_known_args()[0].config
    if config_file:
        try:
            p.set_defaults(**config_defaults(config_file))
        except (ConfigError, OSError) as e:
            p.error(str(e))
    args = p.parse_args()
    if args.overlay and not args.tle:
        p.error("--overlay needs --tle")
    return args


def make_map(args: argparse.Namespace, ui: Ui, channels: Channels, height: int) -> Optional[GeoMap]:
    """Calculate the position of the image. Without it the plain images are still rendered."""
    # A few frames may not contain the telemetry that names the satellite
    satellite = channels.satellite or args.satellite
    try:
        geo = GeoMap(satellite, args.tle, channels.block_lines, channels.block_seconds, height, COLUMNS)
    except MapError as e:
        ui.line(ui.paint("31", f"  No map: {e}"))
        return None
    ui.field("Position", f"{geo.name}, {geo.start:%Y-%m-%d %H:%M} UTC, orbit data {geo.tle_age_days:.1f} days off")
    if geo.tle_age_days > MAX_TLE_AGE_DAYS:
        ui.line("  " + ui.paint("33", "The orbit data are old, the map may be shifted"))
    return geo


def run(args: argparse.Namespace, ui: Ui) -> int:
    started = time.monotonic()
    ui.line(ui.paint("1;36", "satpirender") + ui.paint("2", f" {VERSION}") + "  METEOR-M MSU-MR")
    ui.field("Input", args.input)
    if args.config:
        ui.field("Config", args.config)
    ui.field("Output", args.output_dir.rstrip("/") + "/")
    channels = read_channels(args.input, ui.progress)
    if not channels.pixels:
        ui.line("  " + ui.paint("33", "No image data found"))
        return 2
    os.makedirs(args.output_dir, exist_ok=True)
    height = next(iter(channels.pixels.values())).shape[0]
    received = np.mean([v.mean() for v in channels.valid.values()])
    numbers = ", ".join(str(c) for c in sorted(channels.pixels))
    ui.field("Data", f"{channels.frames} frames, channels {numbers}, {height} lines, {received * 100:.0f}% received")
    if channels.damaged:
        ui.field("", f"{channels.damaged} damaged packets left out")

    if args.fill_gaps:
        for c in channels.pixels:
            channels.pixels[c], channels.valid[c] = fill_gaps(channels.pixels[c], channels.valid[c])

    geo = make_map(args, ui, channels, height) if args.tle else None
    wants_sea = "ircolor" in (args.images or PRODUCTS) and 4 in channels.pixels
    source = Source(channels, geo.sea() if geo and wants_sea else None)
    ui.line()
    written = 0
    for name in args.images or PRODUCTS:
        product = PRODUCTS[name]
        missing = [c for c in product.channels if not source.has(c)]
        if missing:
            # Without --images only mention what belongs to this pass
            if args.images:
                ui.skipped(name, f"skipped, channel {missing[0]} was not transmitted")
            continue
        if any(source.dark(c) for c in product.channels):
            ui.skipped(name, "skipped, no daylight")
            continue
        pixels = product.render(source)
        if args.rotate:
            pixels = pixels[::-1, ::-1]
        image = Image.fromarray(np.ascontiguousarray(pixels))
        files = [f"{name}.png"]
        image.save(os.path.join(args.output_dir, files[0]), compress_level=4)
        if args.overlay and geo:
            files.append(f"{name}_map.png")
            colors = {n: getattr(args, f"color_{n}") for n in DEFAULT_COLORS}
            shown = source.valid(product.channels[0])
            geo.draw(image, args.overlay, colors, args.text_size, args.rotate, shown).save(
                os.path.join(args.output_dir, files[1]), compress_level=4)
        ui.done(name, f"{', '.join(files)} ({image.width}x{image.height})")
        written += 1
    ui.line()
    ui.field("Time", f"{time.monotonic() - started:.0f} s")
    if args.overlay and geo is None:
        return 1                                    # plain images only, the map is missing
    return 0 if written else 2


def main() -> int:
    args = parse_args()
    ui = Ui()
    try:
        return run(args, ui)
    except (RenderError, OSError) as e:
        ui.line(f"Error: {e}")
        return 1
    except KeyboardInterrupt:
        ui.line("Stopped")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
