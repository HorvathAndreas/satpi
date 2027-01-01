# satpi server

Needs PHP 8.1 or newer, Python 3.10 or newer and a web space with its own system
user. Nothing runs as root.

    ROOT/httpdocs/    web site (server/www), api (server/api), pictures
    ROOT/satpi/       satpi_server, requirements.txt, venv
    ROOT/data/        keys, uploads, frames. Not reachable from outside

`deploy.sh` copies everything to the right place. Run it again after every change:

    bash server/deploy.sh /var/www/vhosts/satpi.org

## Scheduled tasks

| When | Command |
|---|---|
| every minute | `cd ROOT/satpi && venv/bin/python -m satpi_server.worker` |
| every 6 hours | `cd ROOT/satpi && venv/bin/python -m satpi_server.orbit` |

The worker runs with low priority, one at a time. Its log is `ROOT/data/worker.log`.

## Station IDs

    cd ROOT/satpi
    venv/bin/python -m satpi_server.admin add CH "Name" mail@example.org
    venv/bin/python -m satpi_server.admin list
    venv/bin/python -m satpi_server.admin block CH-001

The key is shown once. The server only stores its hash.

## What the server trusts

Nothing. Uploads need ID and key, have a size limit and are never executed. Every
frame has to pass its own error correction, the satellite number and the time in
the data have to fit the pass. If two stations disagree about a frame, the majority
wins and the log says so.
