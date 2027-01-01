# satpi

**Together we get the big picture.** satpi is a joint METEOR satellite reception
project: home-built stations each catch a part of what the weather satellites
METEOR-M N2-3 and N2-4 send, and [satpi.org](https://satpi.org) merges the parts
into one large picture.

Want to take part? **[Start here](https://satpi.org/start.html)**

## How it works

    station (Raspberry Pi)                     satpi.org
    ──────────────────────                     ─────────
    satpireceive   RTL-SDR → raw radio
    satpidecode    radio → correct frames
    satpi          waits for passes, uploads → api/upload.php   checks the signature
                                               worker           checks the parity, merges all stations,
                                                                draws pictures and map
                                               web site         shows the result and who received what

Every frame of 1024 bytes carries a serial number and is protected by a
Reed-Solomon code. Two stations that receive the same frame have exactly the same
bytes. So the server only has to collect all numbers to fill the gaps.

Step by step, with all commands and files: [satpi.org/software.html](https://satpi.org/software.html)

## Folders

| Folder | Content |
|---|---|
| `station/` | everything that runs on the Raspberry Pi: one Python program, two C++ programs, one installer |
| `server/satpi_server/` | checking, merging, pictures, station IDs |
| `server/api/` | upload |
| `server/www/` | web site |

How to run the server: [server/README.md](server/README.md)

## A station in short

    curl -fo install.sh https://satpi.org/install
    bash install.sh
    satpi setup         # position and antenna, gets a station ID
    satpi status        # is everything working?
    satpi passes        # what comes next?
    satpi noise         # how strong is the interference here? For placing the antenna
    satpi gain          # find the best gain during a pass

Settings are in `station/config.ini`. The exact position stays there, satpi.org
gets it rounded to about 10 km.

## Version 1

Until December 2026 satpi was a complete station with its own picture processing,
SatDump, Dropbox upload and measuring tools. That version is still available as
tag `v1`.

## License

Copyright © 2026–2027 Andreas Horvath

satpi is free software: you can use, change and share it under the terms of the
[GNU General Public License version 3](LICENSE). It comes without any
warranty. If you pass on a changed version, its source code has to be open as well.

Some decoder parameters follow meteor_decode, see [station/src/LICENSE](station/src/LICENSE).
