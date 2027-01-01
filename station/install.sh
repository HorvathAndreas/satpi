#!/bin/bash
# Installs a satpi station on a Raspberry Pi (Raspberry Pi OS or Debian 13 and newer).
# Run it as your normal user: bash install.sh
set -euo pipefail

[[ $EUID -ne 0 ]] || { echo "Error: run this as your normal user, not with sudo"; exit 1; }
. /etc/os-release
[[ ${VERSION_ID:-0} -ge 13 ]] || { echo "Error: this needs Raspberry Pi OS based on Debian 13 (trixie) or newer, this is ${PRETTY_NAME}"; exit 1; }

dir=$HOME/satpi
step() { printf '\n\033[1;36m%s\033[0m\n' "$*"; }

step "1/4  Packages"
sudo apt-get update
sudo apt-get install -y git g++ make pkg-config librtlsdr-dev rtl-sdr python3-sgp4 python3-numpy python3-cryptography

step "2/4  satpi"
if [[ -d $dir/.git ]]; then git -C "$dir" pull --ff-only
else git clone --depth 1 --filter=blob:none --sparse https://github.com/HorvathAndreas/satpi "$dir"; fi
git -C "$dir" sparse-checkout set station       # without the files of the web site
make -C "$dir/station/src"
sudo ln -sf "$dir/station/satpi" /usr/local/bin/satpi

step "3/4  Access to the RTL-SDR"
# The TV driver of the kernel would take the stick
printf 'blacklist %s\n' dvb_usb_rtl28xxu rtl2832 rtl2830 | sudo tee /etc/modprobe.d/satpi.conf >/dev/null
sudo modprobe -r dvb_usb_rtl28xxu 2>/dev/null || true
sudo usermod -aG plugdev "$USER"
sudo udevadm control --reload-rules
sudo udevadm trigger --subsystem-match=usb

step "4/4  Service"
sudo tee /etc/systemd/system/satpi.service >/dev/null <<UNIT
[Unit]
Description=satpi station
Wants=network-online.target time-sync.target
After=network-online.target time-sync.target

[Service]
User=$USER
SupplementaryGroups=plugdev
ExecStart=$dir/station/satpi run
Restart=always
RestartSec=60

[Install]
WantedBy=multi-user.target
UNIT
sudo systemctl daemon-reload
sudo systemctl enable satpi.service

printf '\n\033[1;32mInstalled.\033[0m Next:\n\n  satpi setup\n\n'
