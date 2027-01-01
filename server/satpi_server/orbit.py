"""satpi server: fetch the orbit data once for all stations and the web site

Runs every few hours:  python -m satpi_server.orbit
"""

from __future__ import annotations

import sys
import urllib.request
from datetime import datetime, timezone

from .files import write_json
from .geo_map import SATELLITES
from .settings import ORBIT

URL = "https://celestrak.org/NORAD/elements/gp.php?CATNR={}&FORMAT=TLE"
FREQUENCY_HZ = 137_900_000


def checksum_ok(line: str) -> bool:
    total = sum(int(c) if c.isdigit() else c == "-" for c in line[:68])
    return len(line) == 69 and line[68] == str(total % 10)


def fetch(norad_id: int) -> tuple[str, str]:
    request = urllib.request.Request(URL.format(norad_id), headers={"User-Agent": "satpi.org"})
    with urllib.request.urlopen(request, timeout=30) as answer:
        lines = [line.rstrip() for line in answer.read(2000).decode("ascii").splitlines()]
    for one, two in zip(lines, lines[1:]):
        if one.startswith(f"1 {norad_id}") and two.startswith(f"2 {norad_id}") and checksum_ok(one) and checksum_ok(two):
            return one, two
    raise ValueError(f"no orbit data for {norad_id}: {' '.join(lines)[:100]!r}")


def main() -> int:
    satellites = []
    for number, (name, norad_id, _) in SATELLITES.items():
        try:
            one, two = fetch(norad_id)
        except (OSError, ValueError) as e:
            print(f"Error: {e}. The old orbit data stay in place.", file=sys.stderr)
            return 1
        satellites.append({"number": number, "name": name, "norad": norad_id,
                           "frequency": FREQUENCY_HZ, "l1": one, "l2": two})
    write_json(ORBIT, {"updated": f"{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ}", "satellites": satellites})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
