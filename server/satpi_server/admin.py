"""satpi server: look after the stations

  python -m satpi_server.admin list
  python -m satpi_server.admin key 5A791 PUBLIC_KEY     the station got a new key
  python -m satpi_server.admin block 5A791
  python -m satpi_server.admin unblock 5A791

New stations register by themselves, see httpdocs/api/register.php. An ID has five
hexadecimal digits, drawn at random. It says nothing about owner or place and stays
the same for good, also if the station moves.
"""

from __future__ import annotations

import argparse
import base64
import binascii
import re

from .files import read_json, write_json
from .settings import STATIONS, STATS


def station_id(text: str) -> str:
    if not re.fullmatch("[0-9A-Fa-f]{5}", text):
        raise argparse.ArgumentTypeError("an ID has five hexadecimal digits, e.g. 5A791")
    return text.upper()


def public_key(text: str) -> str:
    try:
        if len(base64.b64decode(text, validate=True)) == 32:
            return text
    except binascii.Error:
        pass
    raise argparse.ArgumentTypeError("a public key has 32 bytes in base64, 'satpi status' shows it")


def main() -> int:
    parser = argparse.ArgumentParser(prog="satpi_server.admin", description="Look after the stations")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="all stations")
    for name, text in (("key", "replace the public key"), ("block", "refuse uploads"), ("unblock", "accept uploads again")):
        commands.add_parser(name, help=text).add_argument("station", type=station_id)
    commands.choices["key"].add_argument("public_key", type=public_key)
    args = parser.parse_args()

    if args.command == "list":
        for path in sorted(STATIONS.glob("*.json")):
            s, stats = read_json(path), read_json(STATS / path.name, {})
            print(f"{s['id']}  {'active ' if s['active'] else 'blocked'}  {stats.get('frames', 0):>9} frames  "
                  f"since {s['created']}  last {stats.get('last', '-'):<20}  {s['owner']} {s['mail']}")
        return 0
    path = STATIONS / f"{args.station}.json"
    station = read_json(path)
    if station is None:
        print(f"Error: there is no station {args.station}")
        return 1
    if args.command == "key":
        station.pop("key_sha256", None)
        station["public_key"] = args.public_key
        print(f"{station['id']} has a new key")
    else:
        station["active"] = args.command == "unblock"
        print(f"{station['id']} is {'active' if station['active'] else 'blocked'}")
    write_json(path, station, private=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
