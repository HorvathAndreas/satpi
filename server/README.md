# satpi server

Needs PHP 8.1 or newer, Python 3.10 or newer and a web space with its own system
user. Nothing runs as root.

    ROOT/httpdocs/    web site (server/www), api (server/api), pictures
    ROOT/satpi/       satpi_server, requirements.txt, venv
    ROOT/data/        keys, uploads, frames. Not reachable from outside

`deploy.sh` copies everything to the right place. After that, this gets the newest
version from GitHub:

    bash ROOT/satpi/update.sh ROOT

### Scheduled tasks without Python (Plesk)

Plesk runs the tasks of a web space in a restricted environment (chroot): `/` is
ROOT, and there is no Python. That is good, because the worker reads what strangers
upload. Before the first `update.sh /` put there

    satpi/update.sh
    satpi/ca.pem      root certificates, for example cacert.pem of certifi
    satpi/lib/        libpthread.so.0 libdl.so.2 librt.so.1 libutil.so.1
                      libstdc++.so.6 libgcc_s.so.1 of the same Linux version

Then `python.sh` installs a separate Python into `satpi/`. ROOT is `/` in the tasks.

The photo of me and the video (`andreas.webp`, `how-it-all-started.*`) are not in this
repository. They are only in `ROOT/httpdocs/img`.

## Scheduled tasks

| When | Command |
|---|---|
| every minute | `cd ROOT/satpi && venv/bin/python -m satpi_server.worker` |
| every 6 hours | `cd ROOT/satpi && venv/bin/python -m satpi_server.orbit` |

The worker runs with low priority, one at a time. Its log is `ROOT/data/worker.log`.

## Stations

New stations register by themselves: `satpi setup` makes a pair of keys, sends the
public one to `api/register.php` and gets an ID. The private key never leaves the
station. Every upload is signed with it (Ed25519).

    cd ROOT/satpi
    venv/bin/python -m satpi_server.admin list
    venv/bin/python -m satpi_server.admin block 5A791

## Disk space

For 30 days the server keeps everything: frames of all stations and all pictures in
full size, about 7 MB per pass plus 4 MB per station. After that, one compressed
picture per pass stays (0.4 MB), for good. If less than 80 GB are free on the disk,
older passes shrink earlier. Below 40 GB the server takes no uploads, the stations
keep them and try again.

One day of maps takes about 0.5 MB per part of the world, plus 1 to 2 MB for the
time-lapse, which is deleted after 30 days.

## Statistics and daily maps

`statistics.py` keeps the result of every upload for 90 days in `data/history` and
writes `httpdocs/data/stats/<ID>.json`. `daily.py` lays every pass flat on a map of its
part of the world and blends the passes of a day into `httpdocs/maps`. Both run at the
end of the worker. If one of them fails, the log says so and the pictures still appear.

## What the server trusts

Nothing. Uploads need a valid signature, have a size limit and are never executed. Every
frame has to pass its own error correction, the satellite number and the time in
the data have to fit the pass. If two stations disagree about a frame, the majority
wins and the log says so.
