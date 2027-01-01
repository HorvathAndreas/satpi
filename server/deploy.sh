#!/bin/bash
# Installs or updates the satpi server. Run it as the system user of the web space:
#   bash server/deploy.sh /var/www/vhosts/satpi.org
set -euo pipefail

root=${1:?Usage: deploy.sh ROOT, e.g. /var/www/vhosts/satpi.org}
root=${root%/}
here=$(cd "${0%/*}" && pwd)
[[ -d $root/httpdocs ]] || { echo "Error: $root/httpdocs does not exist"; exit 1; }
[[ $EUID -ne 0 ]] || { echo "Error: run this as the system user of the web space, not as root"; exit 1; }

mkdir -p "$root/satpi" "$root/data" "$root/httpdocs/api"
chmod 700 "$root/data"
cp -r "$here/satpi_server" "$here/requirements.txt" "$here/update.sh" "$root/satpi/"
cp "$here"/api/*.php "$here/api/.user.ini" "$root/httpdocs/api/"
cp -r "$here"/www/. "$root/httpdocs/"
printf -v now '%(%s)T'
for page in index start; do                                     # new addresses, so that no cache shows old files
    html=$(<"$here/www/$page.html")
    printf '%s\n' "${html//'?v=0'/"?v=$now"}" > "$root/httpdocs/$page.html"
done
cp "$here/../station/install.sh" "$root/httpdocs/install"      # web servers often block files ending in .sh

cd "$root/satpi"
[[ -x venv/bin/python ]] || python3 -m venv venv
venv/bin/python -m pip install --quiet --disable-pip-version-check --no-cache-dir -r requirements.txt
[[ -s $root/httpdocs/data/orbit.json ]] || venv/bin/python -m satpi_server.orbit
venv/bin/python -m satpi_server.worker
echo "satpi server installed in $root"
