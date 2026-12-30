# Install satpi on a Raspberry Pi

This guide covers everything from hardware selection to a running satpi installation.
It starts with what you need, shows how to prepare a Raspberry Pi using Raspberry Pi Imager
on Windows or macOS, and walks through the full installation and configuration.

Raspberry Pi recommends [Raspberry Pi Imager][rpi-imager] as the standard way to write
Raspberry Pi OS to a microSD card. The Imager can preconfigure hostname, user account,
Wi-Fi, and SSH for a headless setup
(see the [official getting-started guide][rpi-getting-started]).

## 1. What you need

- a Raspberry Pi 4 or Raspberry Pi 5 (the latter with a cooling fan)
- a suitable power supply for your Raspberry Pi
- a microSD card
- a computer with Windows or macOS (to set up the SD card initially)
- an internet connection
- an RTL-SDR compatible USB receiver
- an antenna suitable for weather satellite reception (a QFH antenna gives the best results; a V-dipole works fine for testing)
- optionally an LNA with a 137 MHz filter, powered through the bias-T of the RTL-SDR. satpi works without one, especially with a
  short cable between antenna and receiver. It can still help: at the author's station (2 m cable) the signal-to-noise ratio
  at night was 2 to 4 dB better with an LNA, compared over one pass each. It does not help against noise that the antenna
  itself picks up, e.g. from solar inverters during the day

## 2. Download Raspberry Pi Imager

On your Windows PC or Mac:

1. Open the [Raspberry Pi software page][rpi-software].
2. Download **Raspberry Pi Imager** for your system.
3. Install and launch it.

## 3. Install Raspberry Pi OS Lite 64-bit

1. Insert the microSD card into your computer.
2. Start **Raspberry Pi Imager**.
3. Click **Choose Device** and select your Raspberry Pi model.
4. Click **Choose OS** and select **Raspberry Pi OS Lite (64-bit)**. This is a headless install — no desktop GUI needed.
5. Click **Choose Storage** and select your microSD card.
6. Click **Next**.

## 4. Configure the image before writing

When Raspberry Pi Imager asks whether you want to apply OS customisation settings, choose **Edit Settings**.

Set at least the following:

### General

- hostname — for example: `satpi`
- username — for example: `andreas`
- password
- Wi-Fi SSID and password
- Wi-Fi country

### Services

- enable **SSH**

Save the settings and continue. Raspberry Pi Imager will preconfigure hostname, user account,
network, and SSH during imaging — ideal for a headless setup.

## 5. Write the card and boot the Raspberry Pi

1. Click **Write** in Raspberry Pi Imager.
2. Wait until writing has finished.
3. Remove the card from your computer.
4. Insert the card into the Raspberry Pi.
5. Connect the following:
   - power
   - network cable, or rely on Wi-Fi if configured
   - the RTL-SDR can be connected later — it is not required for the first boot
6. Wait 1 to 2 minutes for the first boot.

## 6. Connect via SSH

Open a terminal on your computer.

- **macOS**: use the **Terminal** app
- **Windows**: use **PowerShell** or **PuTTY**

```bash
ssh YOUR_USER@HOSTNAME.local
```

Replace `YOUR_USER` and `HOSTNAME` with the values you configured in Raspberry Pi Imager.

## 7. Clone the satpi repository

On the Raspberry Pi, update the system and clone the repository:

```bash
sudo apt update
sudo apt install -y git
git clone https://github.com/HorvathAndreas/satpi.git
```

Or as a single copy-paste line:

```bash
sudo apt update && sudo apt install -y git && git clone https://github.com/HorvathAndreas/satpi.git
```

Then run the base installer. It builds SatDump at the end, which takes a while. Use `tmux`, so that the build continues
if the SSH connection drops:

```bash
sudo apt install -y tmux
tmux
cd ~/satpi
scripts/install_base.sh
```

If the connection drops, log in again and continue with `tmux attach`.

If a blue dialog *Configuring msmtp* appears, choose **No** for AppArmor support.

Reboot when the installer has finished:

```bash
sudo reboot
```

## 8. Configure satpi

The installer has created `config/config.ini` from the example. Open it for editing:

```bash
cd ~/satpi
nano config/config.ini
```

Save and exit nano with `Ctrl+O`, `Enter`, `Ctrl+X`.

Adapt at least these settings:

| Section | Settings |
|---|---|
| `[station]` | `name`, `timezone` |
| `[qth]` | `latitude`, `longitude`, `altitude_m` of your antenna |
| `[hardware]` | `source_id` (serial number of the dongle, shown by `rtl_test -t`), `gain`, `bias_t` |
| `[copytarget]` | rclone remote and directory, or `enabled = false` |
| `[notify]` | `mail_to`, or `enabled = false` |
| `[reception_setup]` | description of your antenna, cable, LNA and receiver |

> **Bias-T:** `bias_t = true` puts 5 V on the antenna cable. Only use it with an LNA that is powered through the cable;
> many antennas are a short circuit for direct current. An LNA without power blocks the signal, so with such an LNA
> `bias_t` has to be `true`.

### TLE data source

satpi downloads orbital data (TLE) once a day to predict satellite passes.
The data comes from Celestrak; no account is needed.

Celestrak is phasing out the classic TLE text format in favour of their GP JSON format.
satpi supports GP JSON natively and reconstructs TLE lines from the orbital elements.

First test if Celestrak is reachable from your Raspberry Pi:

```bash
curl --max-time 10 "https://celestrak.org/NORAD/elements/gp.php?CATNR=59051&FORMAT=json"
```

If you see JSON output, set this in `config/config.ini`:

```ini
[network]
tle_url    = https://celestrak.org/NORAD/elements/gp.php?GROUP=weather&FORMAT=json
tle_format = GP_JSON
```

If the command times out, your IP is blocked by Celestrak.
You can request unblocking by e-mail: **TS.Kelso@celestrak.org**
(mention that it is a residential satellite reception system, not a scraper).

### Upload and e-mail (optional)

Configure rclone for cloud-storage upload:

```bash
rclone config
```

Create the mail configuration for msmtp:

```bash
nano ~/.msmtprc
chmod 600 ~/.msmtprc
```

Example for Gmail (use an app password, not your normal password):

```
defaults
auth           on
tls            on
tls_trust_file /etc/ssl/certs/ca-certificates.crt
logfile        ~/.msmtp.log

account gmail
host smtp.gmail.com
port 587
from YOUR_GMAIL_ADDRESS
user YOUR_GMAIL_ADDRESS
password YOUR_APP_PASSWORD

account default : gmail
```

Send a test mail to confirm that msmtp is working
(replace `you@example.com` with your address):

```bash
printf "Subject: satpi test\n\nTest mail.\n" | /usr/bin/msmtp you@example.com
```

### Own programs for METEOR-M (optional)

By default satpi receives and decodes with `rtl_sdr` and SatDump. For the METEOR-M satellites it also has its own
programs, `satpireceive` and `satpidecode`. They have to be compiled on the Raspberry Pi:

```bash
make -C src
```

Then select them in `config/config.ini`:

```ini
[software]
receiver = satpireceive
decoder = satpidecode
```

There is no fallback: if a selected program is missing, the pass fails. `satpirender` (section `[render]`) makes the
finished images after the pass; it works with both decoders. Details: [src/README.md](../src/README.md).

SatDump also decodes every pass again and writes its own images to `MSU-MR/`. If the images of `satpirender` are enough
for you, switch that off. It saves time and about 160 MB per good pass:

```ini
[decode]
enabled = false
```

### Second station (optional)

If a second satpi station receives the same METEOR-M passes, this station can fill its gaps with the packets of the
other one. Set this up only on the station that should make the common images. The other station needs no changes.

**At another place, over the internet:** the other station uploads its passes to cloud storage (`[copytarget]`), and
this station fetches the packets from there, a few megabytes per pass. rclone needs access to the same storage on both
stations. If the other station has `rclone_remote = dropbox` and `rclone_dir = satpi7`, test it and switch it on with:

```bash
rclone lsf dropbox:satpi7
```

```ini
[merge]
enabled = true
partner_remote = dropbox:satpi7
wait_seconds = 600
```

A place some kilometres away already helps, because the local interference and the horizon are different. A place some
hundred kilometres away also makes the images longer.

**In the same network, over SSH** (faster): here with `satpi7.local` as the other station. Create an SSH key without a
passphrase, if there is none yet, and copy it to the other station:

```bash
ls ~/.ssh/id_ed25519 || ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
ssh-copy-id satpi7.local
ssh -o BatchMode=yes satpi7.local hostname      # must work without a question
```

Then switch it on in `config/config.ini`, with either `partner_host` or `partner_remote`:

```ini
[merge]
enabled = true
partner_host = satpi7.local
```

The common images are in `satpimerge/` of every pass to which the other station could add packets. If the user names on
the two stations differ, write `partner_host = USER@satpi7.local`.

## 9. Run the initial pipeline

```bash
cd ~/satpi
python3 bin/update_tle.py
python3 bin/predict_passes.py
python3 bin/schedule_passes.py
python3 bin/generate_refresh_units.py
```

Or as a single copy-paste line:

```bash
python3 bin/update_tle.py && \
python3 bin/predict_passes.py && \
python3 bin/schedule_passes.py && \
python3 bin/generate_refresh_units.py
```

## 10. Verify scheduled timers

```bash
systemctl --user list-timers --all | grep satpi
```

You should see one timer per upcoming pass.

## 11. Wait for results

The results of every pass are in `results/passes/`. If upload and e-mail are configured, they also arrive in your mailbox
with a link to the decoded weather images. Have fun!

## 12. Find the best gain (optional)

The best gain depends on antenna, cable, LNA and local noise. satpi can measure it during a pass:

```bash
make -C src                                               # once, if not done in step 8
python3 bin/optimize_gain.py --list                       # coming passes
python3 bin/optimize_gain.py --pass-id PASS_ID --schedule # starts by itself before the pass
```

This pass is not received normally. The result is in `logs/satpi-gain-sweep-*.log`; enter the recommended gain in
`config/config.ini`. With an LNA, also measure low gains and switch on the bias-T:

```bash
python3 bin/optimize_gain.py --pass-id PASS_ID --schedule --bias-t on --gains 8.7,15.7,20.7,28.0,33.8,38.6,43.4
```

Choose a pass at night, high above the horizon. Repeat the measurement when you change the antenna, cable or LNA.
A restart of the Raspberry Pi deletes a scheduled measurement.

## 13. Update satpi

```bash
cd ~/satpi
git pull
make -C src                             # only if you use satpireceive or satpidecode
python3 bin/generate_refresh_units.py
```

New settings are in `config/config.example.ini`. They are optional: without them everything works as before.

---

[rpi-imager]: https://www.raspberrypi.com/software/
[rpi-getting-started]: https://www.raspberrypi.com/documentation/computers/getting-started.html
[rpi-software]: https://www.raspberrypi.com/software/operating-systems/
