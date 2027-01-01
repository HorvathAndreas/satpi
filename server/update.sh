#!/bin/bash
# Installs the newest version of the satpi server from GitHub:
#   bash ROOT/satpi/update.sh ROOT
# Also works where tasks run in a restricted environment (chroot) without Python,
# see README.md.
set -euo pipefail

root=${1:?Usage: update.sh ROOT, e.g. /var/www/vhosts/satpi.org}
root=${root%/}
cd "$root/satpi"
[[ ! -s ca.pem ]] || export CURL_CA_BUNDLE=$PWD/ca.pem

new=$PWD/source
mkdir -p "$new"
curl -fsSL https://github.com/HorvathAndreas/satpi/archive/refs/heads/main.tar.gz | tar xz --strip-components=1 -C "$new"
[[ -x venv/bin/python ]] || command -v python3 >/dev/null || bash "$new/server/python.sh" "$PWD"
bash "$new/server/deploy.sh" "$root/"
