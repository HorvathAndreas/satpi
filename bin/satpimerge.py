#!/usr/bin/env python3
"""satpi – satpimerge

Fill the gaps of a METEOR-M pass with the packets of a second station.

Every LRPT frame carries a number. Frames that this station missed are taken
from the CADU file of a partner station that received the same pass. Both files
only hold frames that passed the error correction, so a frame from either
station is complete and correct.

The partner is read in one of two ways:
  - over SSH with a key (no password prompt), for a station in the same network
  - from cloud storage with rclone, for a station anywhere: it uploads its
    passes there as usual ([copytarget] in its config.ini)
The partner needs no additional software. There is no fallback: if it cannot be
reached or has no such pass, satpimerge stops with an error.

Exit code: 0 = merged file written, 3 = the partner adds nothing,
1 or 2 = error

Author: Andreas Horvath
Project: satpi – Autonomous satellite reception pipeline
"""

from __future__ import annotations

import argparse
import os
import re
import shlex
import subprocess
import sys
import time
from datetime import datetime
from typing import Dict, List, Optional, Tuple

VERSION = "1.1.0"

FRAME_BYTES = 1024
SYNC = b"\x1a\xcf\xfc\x1d"
COUNTER_SIZE = 1 << 24
MAX_START_DIFFERENCE = 300      # seconds between the start times of both stations
POLL_SECONDS = 15               # not faster: firewalls limit new SSH connections
SSH_TIMEOUT = 60
RCLONE_TIMEOUT = 180
NOTHING_ADDED = 3               # exit code; 2 is taken by argparse
CADU_NAME = "meteor_m2-x_lrpt.cadu"

Key = Tuple[int, int]           # virtual channel, frame number


class MergeError(Exception):
    """An expected problem, reported without traceback."""


# --- Terminal output ---------------------------------------------------------

class Ui:
    """Same look as satpidecode and satpirender: colors only in a terminal."""

    def __init__(self) -> None:
        self.color = sys.stderr.isatty() and not os.environ.get("NO_COLOR")
        self.utf8 = (sys.stderr.encoding or "").lower().replace("-", "") == "utf8"

    def paint(self, code: str, text: str) -> str:
        return f"\033[{code}m{text}\033[0m" if self.color else text

    def line(self, text: str = "") -> None:
        print(text, file=sys.stderr, flush=True)

    def field(self, name: str, text: str) -> None:
        self.line("  " + self.paint("2", f"{name:<9}") + text)

    def bar(self, own: List[float], merged: List[float]) -> str:
        """Received share over the pass: own frames, added frames, still missing."""
        full, add, gap = ("█", "▒", "·") if self.utf8 else ("#", "+", ".")
        out = []
        for a, b in zip(own, merged):
            if b - a >= 0.1:
                out.append(self.paint("35", add))
            elif b >= 0.5:
                out.append(self.paint("36", full))
            else:
                out.append(self.paint("2", gap))
        return "".join(out)


# --- CADU files --------------------------------------------------------------

def parse_frames(data: bytes, name: str) -> Dict[Key, bytes]:
    if len(data) % FRAME_BYTES:
        raise MergeError(f"{name}: size is not a multiple of {FRAME_BYTES} bytes, file incomplete?")
    frames: Dict[Key, bytes] = {}
    for pos in range(0, len(data), FRAME_BYTES):
        frame = data[pos:pos + FRAME_BYTES]
        if frame[:4] != SYNC:
            raise MergeError(f"{name}: no sync marker at byte {pos}, not a CADU file")
        frames[(frame[5] & 0x3F, int.from_bytes(frame[6:9], "big"))] = frame
    return frames


def unwrap(own: Dict[Key, bytes], other: Dict[Key, bytes]) -> Dict[Key, int]:
    """Position of every frame in its channel, also if the counter restarts at 0."""
    position: Dict[Key, int] = {}
    keys = set(own) | set(other)
    for channel in {k[0] for k in keys}:
        numbers = [k[1] for k in keys if k[0] == channel]
        wrapped = max(numbers) - min(numbers) > COUNTER_SIZE // 2
        for n in numbers:
            position[(channel, n)] = n + (COUNTER_SIZE if wrapped and n < COUNTER_SIZE // 2 else 0)
    return position


def coverage(keys: List[int], lo: int, hi: int, width: int = 60) -> List[float]:
    span = hi - lo + 1
    width = min(width, span)
    count = [0] * width
    size = [0] * width
    for i in range(span):
        size[i * width // span] += 1
    for k in keys:
        count[(k - lo) * width // span] += 1
    return [c / s for c, s in zip(count, size)]


# --- Partner station ---------------------------------------------------------

def remote_path(path: str) -> str:
    """Quote a path for the remote shell. SSH starts in the home directory."""
    if path == "~":
        path = "."
    elif path.startswith("~/"):
        path = path[2:]
    return shlex.quote(path)


def run_command(cmd: List[str], partner: str, timeout: int) -> bytes:
    try:
        proc = subprocess.run(cmd, capture_output=True, stdin=subprocess.DEVNULL, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise MergeError(f"{partner} did not answer within {timeout} s") from None
    except FileNotFoundError:
        raise MergeError(f"{cmd[0]} is not installed") from None
    if proc.returncode != 0:
        reason = proc.stderr.decode(errors="replace").strip().splitlines()
        raise MergeError(f"{partner}: {reason[-1] if reason else cmd[0] + ' failed'}")
    return proc.stdout


def ssh(host: str, command: str) -> bytes:
    return run_command(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "--", host, command],
                       host, SSH_TIMEOUT)


def rclone(remote: str, *args: str) -> bytes:
    return run_command(["rclone", *args], remote, RCLONE_TIMEOUT)


def split_pass_id(pass_id: str) -> Tuple[datetime, str]:
    match = re.fullmatch(r"(\d{4}-\d\d-\d\d_\d\d-\d\d-\d\d)_([A-Za-z0-9._-]+)", pass_id)
    if not match:
        raise MergeError(f"'{pass_id}' is not a pass id (YYYY-MM-DD_HH-MM-SS_SATELLITE)")
    return datetime.strptime(match.group(1), "%Y-%m-%d_%H-%M-%S"), match.group(2)


def find_partner_pass(listing: str, pass_id: str) -> Optional[str]:
    """The start times of two stations differ by a few seconds."""
    start, satellite = split_pass_id(pass_id)
    best = None
    for name in listing.split():
        try:
            other_start, other_satellite = split_pass_id(name)
        except MergeError:
            continue
        difference = abs((other_start - start).total_seconds())
        if other_satellite == satellite and difference <= MAX_START_DIFFERENCE:
            if best is None or difference < best[0]:
                best = (difference, name)
    return best[1] if best else None


def fetch_remote(remote: str, pass_id: str, wait: int) -> Tuple[str, bytes]:
    """CADU data of the same pass from cloud storage. Waits until it is uploaded."""
    split_pass_id(pass_id)
    base = remote if remote.endswith((":", "/")) else remote + "/"
    deadline = time.monotonic() + wait
    while True:
        listing = rclone(remote, "lsf", "--dirs-only", "--", remote).decode(errors="replace")
        name = find_partner_pass(listing.replace("/", ""), pass_id)
        # The other files of the pass may arrive first
        if name and CADU_NAME in rclone(remote, "lsf", "--files-only", "--", base + name).decode(errors="replace").split("\n"):
            return name, rclone(remote, "cat", "--", f"{base}{name}/{CADU_NAME}")
        if time.monotonic() + POLL_SECONDS > deadline:
            raise MergeError(f"{remote} has no packets of this pass (waited {wait} s)")
        time.sleep(POLL_SECONDS)


def fetch_partner(host: str, directory: str, pass_id: str, wait: int) -> Tuple[str, bytes]:
    """CADU data of the same pass. Waits until the partner has finished receiving."""
    split_pass_id(pass_id)
    base = remote_path(directory)
    # reception.json is written at the end of the reception
    listing = f"cd {base} && for f in */reception.json; do [ -f \"$f\" ] && echo \"${{f%/*}}\"; done; true"
    deadline = time.monotonic() + wait
    while True:
        name = find_partner_pass(ssh(host, listing).decode(errors="replace"), pass_id)
        if name:
            break
        if time.monotonic() + POLL_SECONDS > deadline:
            raise MergeError(f"{host} has no finished reception of this pass (waited {wait} s)")
        time.sleep(POLL_SECONDS)
    file = shlex.quote(f"{name}/{CADU_NAME}")
    return name, ssh(host, f"cd {base} && if [ -f {file} ]; then cat {file}; fi")


# --- Main --------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="satpimerge",
        description="Fill the gaps of a METEOR-M pass with the packets of a second station.",
        epilog="""examples:
  satpimerge.py --input a.cadu --partner-file b.cadu --output merged.cadu
  satpimerge.py --input results/passes/PASS_ID/meteor_m2-x_lrpt.cadu --pass-id PASS_ID \\
                --partner-host satpi7.local --output merged.cadu
  satpimerge.py --input results/passes/PASS_ID/meteor_m2-x_lrpt.cadu --pass-id PASS_ID \\
                --partner-remote dropbox:satpi7 --wait 600 --output merged.cadu""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--input", required=True, metavar="FILE", help="CADU file of this station (may be missing or empty)")
    p.add_argument("--output", required=True, metavar="FILE", help="merged CADU file")
    source = p.add_mutually_exclusive_group(required=True)
    source.add_argument("--partner-file", metavar="FILE", help="CADU file of the partner station")
    source.add_argument("--partner-host", metavar="HOST", help="read the CADU file from this station over SSH, e.g. satpi7.local")
    source.add_argument("--partner-remote", metavar="REMOTE:DIR",
                        help="read the CADU file from cloud storage with rclone, e.g. dropbox:satpi7")
    p.add_argument("--pass-id", metavar="ID",
                   help="pass to look for on the partner, needed for --partner-host and --partner-remote")
    p.add_argument("--partner-dir", metavar="DIR", default="~/satpi/results/passes",
                   help="directory with the passes on the partner (default: %(default)s)")
    p.add_argument("--wait", type=int, default=120, metavar="SECONDS",
                   help="how long to wait for the packets of the partner (default: %(default)s)")
    p.add_argument("--version", action="version", version=f"%(prog)s {VERSION}")
    args = p.parse_args()
    if args.partner_host:
        if not args.pass_id:
            p.error("--partner-host needs --pass-id")
        if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.@-]*", args.partner_host):
            p.error(f"invalid host name '{args.partner_host}'")
    if args.partner_remote:
        if not args.pass_id:
            p.error("--partner-remote needs --pass-id")
        if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_ .+@-]*:.*", args.partner_remote):
            p.error(f"invalid rclone remote '{args.partner_remote}', expected e.g. dropbox:satpi7")
    if args.wait < 0:
        p.error("--wait must not be negative")
    return args


def run(args: argparse.Namespace, ui: Ui) -> int:
    ui.line(ui.paint("1;36", "satpimerge") + ui.paint("2", f" {VERSION}") + "  METEOR-M LRPT, two stations")
    ui.field("Input", args.input)

    own_data = b""
    if os.path.exists(args.input):
        with open(args.input, "rb") as f:
            own_data = f.read()
    own = parse_frames(own_data, args.input)

    if args.partner_host:
        name, data = fetch_partner(args.partner_host, args.partner_dir, args.pass_id, args.wait)
        partner = f"{args.partner_host}, {name}"
    elif args.partner_remote:
        name, data = fetch_remote(args.partner_remote, args.pass_id, args.wait)
        partner = f"{args.partner_remote}, {name}"
    else:
        try:
            with open(args.partner_file, "rb") as f:
                data = f.read()
        except OSError as e:
            raise MergeError(f"{args.partner_file}: {e.strerror}") from None
        partner = args.partner_file
    ui.field("Partner", partner)
    other = parse_frames(data, partner)

    both = [k for k in own if k in other]
    added = [k for k in other if k not in own]
    different = sum(own[k] != other[k] for k in both)
    ui.line()
    ui.field("Frames", f"{len(own)} here, {len(other)} partner, {len(both)} in common")
    # The same number with another content: not the same pass.
    if different > len(both) // 100:
        raise MergeError(f"{different} of {len(both)} common frames differ, the files are not from the same pass")
    if not added:
        ui.field("Result", "the partner adds nothing, no file written")
        return NOTHING_ADDED

    merged = {**other, **own}
    position = unwrap(own, other)
    order = sorted(merged, key=lambda k: (k[0], position[k]))
    tmp = args.output + ".tmp"
    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    with open(tmp, "wb") as f:
        for key in order:
            f.write(merged[key])
    os.replace(tmp, args.output)

    gain = f", +{100 * len(added) / len(own):.1f}%" if own else ""
    ui.field("Added", ui.paint("1;32", f"{len(added)} frames") + f" from the partner{gain}")
    ui.field("Merged", f"{len(merged)} frames")
    channel = max({k[0] for k in merged}, key=lambda c: sum(k[0] == c for k in merged))
    all_pos = [position[k] for k in merged if k[0] == channel]
    lo, hi = min(all_pos), max(all_pos)
    ui.line("           " + ui.bar(coverage([position[k] for k in own if k[0] == channel], lo, hi),
                                   coverage(all_pos, lo, hi)))
    ui.field("Output", args.output)
    return 0


def main() -> int:
    args = parse_args()
    ui = Ui()
    try:
        return run(args, ui)
    except MergeError as e:
        ui.line("  " + ui.paint("1;31", "Error: ") + str(e))
        return 1
    except OSError as e:
        ui.line("  " + ui.paint("1;31", "Error: ") + str(e))
        return 1


if __name__ == "__main__":
    sys.exit(main())
