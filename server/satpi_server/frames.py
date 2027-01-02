"""satpi server: CADU frames of METEOR-M LRPT 72k

Reading, checking and merging the frames of several stations. A frame is only
accepted if its Reed-Solomon parity is correct, so a station cannot add damaged
data to a picture.

Author: Andreas Horvath
"""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Dict, Iterable, List, NamedTuple, Optional, Tuple

import numpy as np

FRAME_BYTES = 1024
SYNC = b"\x1a\xcf\xfc\x1d"
IMAGER_CHANNEL = 5              # virtual channel of the imager; 63 = fill frames
COUNTER_SIZE = 1 << 24
DATA_START, DATA_BYTES = 14, 882
TELEMETRY_APID = 70
FIRST_APID = 64                 # APID 64 = channel 1 … 69 = channel 6
BLOCKS_PER_LINE = 196           # 8 x 8 pixels each
MCU_PER_PACKET = 14
EPOCH = datetime(2000, 12, 31, tzinfo=timezone.utc)     # day 0 of the on-board clock

Frames = Dict[int, bytes]       # frame number -> 1024 bytes


class FrameError(Exception):
    """The file cannot be used; the message is sent to the station."""


# --- Reed-Solomon (255, 223), interleaved by 4 -------------------------------

def _tables() -> Tuple[np.ndarray, np.ndarray]:
    exp = np.zeros(255, np.uint8)
    log = np.zeros(256, np.int32)
    x = 1
    for i in range(255):
        exp[i], log[x] = x, i
        x <<= 1
        if x & 256:
            x ^= 0x187
    return exp, log


_EXP, _LOG = _tables()


def parity_ok(frames: np.ndarray) -> np.ndarray:
    """Which rows of *frames* (n x 1024) have a correct parity?"""
    words = frames[:, 4:].reshape(-1, 255, 4)
    logs, zero = _LOG[words], words == 0
    power = np.arange(254, -1, -1)
    ok = np.ones(len(frames), bool)
    for root in range(112, 144):                        # roots: alpha^(11 * 112 … 143)
        product = _EXP[(logs + (11 * root * power % 255)[None, :, None]) % 255]
        product[zero] = 0
        ok &= ~np.bitwise_xor.reduce(product, axis=1).any(axis=1)
    return ok


def read(data: bytes) -> Tuple[Frames, int]:
    """Return the correct imager frames of an uploaded file, and the number of all correct frames."""
    if len(data) % FRAME_BYTES:
        raise FrameError(f"the size is not a multiple of {FRAME_BYTES} bytes")
    if not data:
        return {}, 0
    table = np.frombuffer(data, np.uint8).reshape(-1, FRAME_BYTES)
    if not (table[:, :4] == np.frombuffer(SYNC, np.uint8)).all():
        raise FrameError("this is not a CADU file: a sync marker is missing")
    table = table[table[:, 4] >> 6 == 1]
    good: List[np.ndarray] = [table[:0]]
    for start in range(0, len(table), 1000):
        part = table[start:start + 1000]
        good.append(part[parity_ok(part)])
    rows = np.concatenate(good)
    correct = len(np.unique(rows[:, 5:9], axis=0)) if len(rows) else 0      # channel and number
    pictures = rows[rows[:, 5] & 63 == IMAGER_CHANNEL]
    return {int.from_bytes(row[6:9].tobytes(), "big"): row.tobytes() for row in pictures}, correct


def parse(data: bytes) -> Frames:
    """Return the correct imager frames of a file."""
    return read(data)[0]


def in_order(numbers: Iterable[int]) -> List[int]:
    """Sorted frame numbers, also if the counter restarted at 0 during the pass."""
    numbers = list(numbers)
    if numbers and max(numbers) - min(numbers) > COUNTER_SIZE // 2:
        return sorted(numbers, key=lambda n: n + (COUNTER_SIZE if n < COUNTER_SIZE // 2 else 0))
    return sorted(numbers)


def merge(stations: List[Frames]) -> Tuple[Frames, int]:
    """All frames of all stations, and how many copies contradicted each other.

    Correct copies are identical. If they are not, the version that most
    stations received wins, on a tie the one of the station listed first.
    """
    out: Frames = {}
    conflicts = 0
    for number in in_order(set().union(*stations)) if stations else []:
        copies = [s[number] for s in stations if number in s]
        best = copies[0]
        if any(c != best for c in copies[1:]):
            conflicts += 1
            best = Counter(copies).most_common(1)[0][0]
        out[number] = best
    return out, conflicts


# --- Packets inside the frames -----------------------------------------------

def packets(frames: Frames) -> List[bytes]:
    out: List[bytes] = []
    pending: Optional[bytes] = None
    last = None
    for number in in_order(frames):
        frame = frames[number]
        if last is None or number != (last + 1) % COUNTER_SIZE:
            pending = None                              # frame lost: packet is incomplete
        last = number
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
            out.append(pending[pos:pos + size])
            pos += size
        if pending is not None:
            pending = pending[pos:]
    return out


class Place(NamedTuple):
    channel: int
    stamp: int                  # microseconds since EPOCH
    block: int                  # first 8 x 8 block in the line


def place_of(packet: bytes) -> Optional[Place]:
    """Where an image packet belongs; None for telemetry and damaged headers."""
    apid = (packet[0] & 7) << 8 | packet[1]
    if not FIRST_APID <= apid <= FIRST_APID + 5 or len(packet) < 21:
        return None
    block = packet[14]
    if not 0 < packet[19] <= 100 or block % MCU_PER_PACKET or block >= BLOCKS_PER_LINE:
        return None
    stamp = (int.from_bytes(packet[6:8], "big") * 86_400_000_000
             + int.from_bytes(packet[8:12], "big") * 1000 + int.from_bytes(packet[12:14], "big"))
    return Place(apid - FIRST_APID + 1, stamp, block)


def satellite_of(all_packets: List[bytes]) -> int:
    """3 = METEOR-M N2-3, 4 = N2-4, 0 = the telemetry is missing."""
    numbers = Counter(p[26] >> 4 for p in all_packets
                      if (p[0] & 7) << 8 | p[1] == TELEMETRY_APID and len(p) > 26)
    return numbers.most_common(1)[0][0] if numbers else 0


def time_range(all_packets: List[bytes]) -> Optional[Tuple[datetime, datetime]]:
    """Time of the first and the last image line, by the clock of the satellite."""
    stamps = np.array(sorted({p.stamp for p in map(place_of, all_packets) if p}))
    if not len(stamps):
        return None
    stamps = stamps[np.abs(stamps - stamps[len(stamps) // 2]) < 1.5e9]     # single wrong stamps
    return tuple(EPOCH + timedelta(microseconds=int(s)) for s in (stamps[0], stamps[-1]))
