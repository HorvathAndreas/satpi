"""satpi server: give out station IDs

  python -m satpi_server.admin add CH "Name of the owner" mail@example.org
  python -m satpi_server.admin list
  python -m satpi_server.admin new-key CH-001
  python -m satpi_server.admin block CH-001
  python -m satpi_server.admin unblock CH-001

An ID consists of the country and a running number. It stays the same for good.
The key is shown only once, the server keeps nothing but its hash.
"""

from __future__ import annotations

import argparse
import hashlib
import re
import secrets
from datetime import datetime, timezone

from .files import read_json, write_json
from .settings import STATIONS, STATS


def new_key() -> tuple[str, str]:
    key = "satpi_" + secrets.token_urlsafe(24)
    return key, hashlib.sha256(key.encode()).hexdigest()


def country(text: str) -> str:
    if not re.fullmatch("[A-Za-z]{2}", text):
        raise argparse.ArgumentTypeError("the country needs two letters, e.g. CH")
    return text.upper()


def main() -> int:
    parser = argparse.ArgumentParser(prog="satpi_server.admin", description="Give out station IDs")
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser("add", help="new station")
    add.add_argument("country", type=country)
    add.add_argument("owner")
    add.add_argument("mail")
    commands.add_parser("list", help="all stations")
    for name, text in (("new-key", "replace a lost key"), ("block", "refuse uploads"), ("unblock", "accept uploads again")):
        commands.add_parser(name, help=text).add_argument("station")
    args = parser.parse_args()

    if args.command == "add":
        taken = [int(p.stem[3:]) for p in STATIONS.glob(f"{args.country}-*.json")]
        station = f"{args.country}-{max(taken, default=0) + 1:03d}"
        key, digest = new_key()
        write_json(STATIONS / f"{station}.json", {
            "id": station, "key_sha256": digest, "owner": args.owner, "mail": args.mail,
            "created": f"{datetime.now(timezone.utc):%Y-%m-%d}", "active": True}, private=True)
        print(f"Station ID   {station}\nStation key  {key}\n\nSend both to {args.mail}. The key cannot be shown again.")
        return 0
    if args.command == "list":
        for path in sorted(STATIONS.glob("*.json")):
            s, stats = read_json(path), read_json(STATS / path.name, {})
            print(f"{s['id']}  {'active ' if s['active'] else 'blocked'}  {stats.get('frames', 0):>9} frames  "
                  f"last {stats.get('last', '-'):<20}  {s['owner']} <{s['mail']}>")
        return 0
    path = STATIONS / f"{args.station.upper()}.json"
    station = read_json(path)
    if station is None:
        print(f"Error: there is no station {args.station}")
        return 1
    if args.command == "new-key":
        key, station["key_sha256"] = new_key()
        print(f"Station key  {key}")
    else:
        station["active"] = args.command == "unblock"
        print(f"{station['id']} is {'active' if station['active'] else 'blocked'}")
    write_json(path, station, private=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
