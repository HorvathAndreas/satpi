satpi

Autonomous, config-driven weather satellite reception pipeline for Raspberry Pi.

satpi is a headless workflow for automated weather satellite reception. It downloads and filters TLE data, predicts passes, generates per-pass systemd timers, runs SatDump for live reception, stores structured reception metadata, renders reception plots, imports pass metrics into SQLite, uploads successful results, and can send notification emails.

Features
	•	headless, autonomous workflow
	•	config-driven setup
	•	per-satellite configuration
	•	Skyfield-based pass prediction
	•	systemd-based scheduling
	•	SatDump live reception and offline decode
	•	own receiver, LRPT decoder and image renderer for METEOR-M (optional, see src/README.md)
	•	rendered images with coastlines, borders and cities
	•	structured reception.json output per pass
	•	automatic skyplot and timechart rendering
	•	SQLite-based reception database
	•	reception analysis and antenna-setup optimization tools
	•	noise floor measurement, scheduling, and day/night analysis
	•	broadband spectrum capture and plotting
	•	decoded-image quality scoring
	•	optional upload via rclone
	•	optional notification via msmtp

Quick start

Clone the repository:

sudo apt update
sudo apt install -y git
git clone https://github.com/HorvathAndreas/satpi.git
cd satpi

Run the base installation script:

bash scripts/install_base.sh

Copy the example configuration and create the active local config:

cp config/config.example.ini config/config.ini
nano config/config.ini

Run the workflow manually once:

python3 bin/update_tle.py
python3 bin/predict_passes.py
python3 bin/schedule_passes.py
python3 bin/generate_refresh_units.py

Check active timers:

systemctl --user list-timers --all | grep satpi

Requirements

Hardware
	•	Raspberry Pi 4 or Raspberry Pi 5
	•	RTL-SDR compatible receiver
	•	suitable antenna and RF setup for weather satellite reception

Software
	•	Raspberry Pi OS Lite 64-bit
	•	Python 3
	•	systemd
	•	SatDump
	•	python3-skyfield
	•	python3-numpy
	•	python3-matplotlib
	•	python3-pil
	•	sqlite3
	•	rclone
	•	msmtp

Workflow
	1.	update_tle.py
Downloads fresh TLE data and filters it to the configured satellites.
	2.	predict_passes.py
Calculates upcoming passes for the configured ground station.
	3.	schedule_passes.py
Generates per-pass systemd service and timer units for all relevant future passes. Each unit invokes receive_orchestrator.py with the pass-id.
	4.	receive_orchestrator.py
Runs the per-pass chain triggered by the generated timer: starts receive_pass.py, then hands off to post_processing.py.
	5.	receive_pass.py
Starts SatDump (or satpireceive and satpidecode, see [software] in config.ini) for the pass window and records structured reception data (SNR, BER, sync state, azimuth/elevation samples) into reception.json alongside the raw CADU stream.
	6.	post_processing.py
Decodes the CADU stream via SatDump, renders images with satpirender, imports pass metrics into SQLite, renders plots, copies output, and optionally sends a notification email.
	7.	generate_refresh_units.py
Creates the higher-level refresh service and timer that periodically updates the overall planning state of the system.

Project structure

satpi/
├── bin/
│   ├── analyze_noise_floor.py
│   ├── analyze_reception.py
│   ├── broadband_spectrum.py
│   ├── generate_refresh_units.py
│   ├── import_to_db.py
│   ├── init_reception_db.py
│   ├── measure_noise_floor.py
│   ├── optimize_gain.py
│   ├── optimize_reception.py
│   ├── plot_reception.py
│   ├── post_processing.py
│   ├── predict_passes.py
│   ├── query_reception_db.py
│   ├── receive_orchestrator.py
│   ├── receive_pass.py
│   ├── satpirender.py
│   ├── schedule_passes.py
│   ├── test_reception.py
│   └── update_tle.py
├── lib/
│   ├── data/
│   ├── geo_map.py
│   ├── iq_tee.py
│   ├── log_setup.py
│   ├── parse_frequency.py
│   ├── pass_sampler.py
│   ├── read_config.py
│   ├── satpi_util.py
│   └── sdr_lock.py
├── config/
│   ├── config.ini
│   └── config.example.ini
├── docs/
│   ├── INSTALL.md
│   └── images/
├── logs/
├── results/
│   ├── passes/
│   ├── generated_units/
│   ├── database/
│   ├── reports/
│   └── tle/
├── scripts/
│   ├── install_base.sh
│   └── thin_noise_floor_db.py
├── src/                  satpireceive and satpidecode (C++)
├── systemd/
│   ├── satpi-refresh.service
│   └── satpi-refresh.timer
└── README.md

Per-pass systemd units are generated into results/generated_units/ and linked into
~/.config/systemd/user/ by schedule_passes.py — they are not stored under systemd/.

The pass and refresh timers are systemd user units: they run as the account that
owns the satpi directory and are managed with systemctl --user, without sudo.
Lingering (loginctl enable-linger) keeps them running without a login session.

File overview

lib/read_config.py

Loads, parses, and validates the central config.ini file. It resolves relative project paths against paths.base_dir and converts configuration values into typed Python data structures. Can also be run standalone (--section/--key) to inspect a resolved config value.

lib/sdr_lock.py

System-wide advisory lock (flock on /run/lock/satpi-sdr.lock) for exclusive RTL-SDR access. receive_pass.py waits up to 90 s for it before starting SatDump; measure_noise_floor.py skips a measurement if the lock is held. The kernel releases the lock when the holding process exits, so no stale locks remain.

lib/pass_sampler.py

Library used by receive_pass.py. Parses SatDump's live status lines (SNR, BER, Viterbi/Deframer state) and pairs each sample with azimuth/elevation computed from the TLE and QTH for that instant.

lib/parse_frequency.py

Library used by read_config.py and several bin scripts. Parses human-readable frequency/bandwidth strings (e.g. "137.9 MHz", "1000 kHz") into integer Hz values.

lib/log_setup.py

Library used by the bin scripts. Shared logging setup: one log format, stderr output and an optional (rotating) log file, plus the per-pass log file that receive_pass.py and post_processing.py write into each pass directory.

lib/satpi_util.py

Library with small helpers shared by several bin scripts: locating config.ini, UTC timestamp formatting and satellite-name normalization.

bin/update_tle.py

Downloads current TLE data from the configured source (Celestrak GP JSON or Celestrak classic TXT) and filters it so that only the satellites used by this installation remain in the local TLE file. Also mirrors the filtered TLE into SatDump's own config directory so SatDump does not fetch TLEs itself.

bin/predict_passes.py

Calculates upcoming satellite passes for the configured ground station based on the filtered local TLE file.

bin/schedule_passes.py

Reads the predicted pass data and generates one systemd service and one systemd timer for every future pass that should still be received. Each generated service invokes receive_orchestrator.py --pass-id <id>; the receiver looks the pass up in the pass file by that id. Reconciles instead of rebuilding: unchanged units are left alone (their timers keep running), only new or changed units are written and (re)started, and obsolete ones are removed timer-first — no window without pass timers, no "Unit to trigger vanished" errors. Units of a pass in progress are never touched. Timers use AccuracySec=1s so they fire on the second. Warns on overlapping pass windows.

bin/receive_orchestrator.py

Single-pass workflow integrator, started by the per-pass systemd service. Looks up the pass-id in passes.json, runs receive_pass.py to capture it, then hands off to post_processing.py. Post-processing failure is non-fatal — the raw CADU is preserved on disk and can be reprocessed manually. Supports --testmode for an end-to-end smoke test using [testing] duration_seconds.

bin/receive_pass.py

Captures one scheduled pass. Prepares the pass-specific output directory, starts the programs selected in [software] (SatDump in live mode by default, or satpireceive and satpidecode) for the pass window, records structured per-sample reception data (SNR, BER, Viterbi/Deframer state, azimuth/elevation) into reception.json, and saves the raw CADU stream. Does not decode, import, plot, or notify — that is post_processing.py's job. Supports --testmode (uses [testing] duration_seconds instead of the real pass duration).

bin/post_processing.py

Runs the configurable post-capture chain for one or more passes: offline SatDump decode of the CADU stream, image rendering (satpirender.py), SQLite import (import_to_db.py), plot rendering (plot_reception.py), rclone copy, and email notification. Each step can be forced on/off via --decode/--render/--copy/--notify/--db/--plots, independent of the config.ini defaults. Accepts --pass-id, --reception-json, --pass-output-dir, or --last N to select passes, and --force-decode to redo decoding even if output already exists. Logs to post_processing.log inside the pass directory.

bin/optimize_gain.py

Finds the gain (and bias-T setting) with the best SNR. During one pass satpireceive changes between the settings every second, so all of them are compared at nearly the same satellite position. Can wait for a pass or schedule itself (--schedule). See src/README.md.

bin/satpirender.py

Renders finished images from the CADU file of a METEOR-M pass: single channels, infrared, colored infrared and RGB. With orbit data it colors the sea and writes a second copy of each image with coastlines, borders, capitals and other large cities. Settings: [render] in config.ini. Can also be run by hand, see src/README.md.

src/

satpireceive (reads the RTL-SDR, writes raw IQ data) and satpidecode (METEOR-M LRPT decoder: IQ data to CADU frames and raw images), written in C++. Optional; build with make in src/ and select them in the [software] section of config.ini.

bin/plot_reception.py

Creates plots directly from the SQLite reception database.
	•	with --pass-id (or --date/--start-time/--satellite), it generates a single-pass skyplot, SNR timeline, and signal-state (Viterbi/Deframer) timeline
	•	with --pass-id-list (repeatable) and --output, it draws one combined skyplot of the listed passes, optionally highlighting one with --highlight-pass-id; optimize_reception.py uses this for its per-group skyplots

bin/init_reception_db.py

Initializes or validates the SQLite database schema used for reception history and analysis (setup, pass_header, pass_detail tables). Supports --check (integrity check only), --reset (reinitialize, destructive), --backup (snapshot before reset), and --no-confirm.

bin/import_to_db.py

Imports pass-level metrics and setup information from reception.json into the SQLite reception database. Derives culmination geometry, sync-state statistics, and median SNR/BER from the per-sample data. Accepts --pass-id for a single pass or --all to import every reception.json under the passes output directory. Existing passes are skipped unless --replace is given (delete + re-insert, e.g. after a metric fix: import_to_db.py --all --replace). post_processing.py always imports with --replace, so a retried pass overwrites its earlier failed attempt. Failed receptions (reception_status = failed) are imported too, with an empty sample list.

bin/query_reception_db.py

Queries the SQLite reception database for analysis and reporting: --latest N, --satellite, --pass-id, or --similar-pass-id (geometrically similar passes by elevation/azimuth deltas). --columns {minimal|standard|all} and --show-setup control the output detail.

bin/optimize_reception.py

Groups geometrically similar recorded passes and compares reception setups against each other to evaluate antenna/setup performance. Writes a JSON report and, unless --json-only is given, a landscape-A4 PDF with per-group skyplots (skip with --no-skyplots). Group size thresholds are set via --min-passes-per-group and --min-setups-per-group, with weighting and tolerance parameters read from [optimize_reception] in config.ini.

bin/analyze_reception.py

Scores the decoded image quality of a completed pass per channel (MSU-MR/LRPT or AVHRR/HRPT) using histogram statistics (stddev, range, channel spread), classifying it as good/fair/bad against the [processing_thresholds] config section. Takes a pass directory positionally (default: most recent) or --last N for a batch. Exit code encodes the verdict (0=good, 1=fair, 2=bad, 3=missing/error).

bin/measure_noise_floor.py

Measures the RF noise floor with rtl_power and stores results in results/database/noise_floor.db. Supports one-shot runs as well as several scheduling modes: fixed local times (--start-at), astronomical anchors (--anchor sunrise/sunset/noon/midnight, with --until/--until-anchor), and recurring intervals (--every/--count or the legacy --interval). Can stop conflicting pass timers first (--stop-timers) and can install/remove its own systemd timer (--install-timer/--remove-timer). By default each measurement is stored time-averaged (one value per frequency bin, arithmetic mean of the dBm values); --raw keeps every rtl_power sweep, e.g. for waterfall plots.

bin/analyze_noise_floor.py

Analyzes recorded noise floor measurements, correlates them with actual reception outcomes from reception.db, and renders an hourly profile, heatmap, timeline, and per-measurement waterfall plots plus a day/night comparison. Day and night are split by the actual sunrise and sunset at the QTH for each measurement (fixed 06–18 UTC only if the QTH has no coordinates or the ephemeris is unavailable). Writes a JSON report and (unless --no-pdf) a PDF; --json-only skips plots and PDF entirely. Can optionally upload the report via rclone if configured.

bin/broadband_spectrum.py

Records a wideband RF spectrum with rtl_power over a user-specified frequency range (--fmin/--fmax) and renders it with band annotations (FM, aviation, METEOR, NOAA) and frequency markers. Mainly a diagnostic/site-survey tool, run manually.

bin/test_reception.py

Diagnostic tool that runs a short live SatDump capture with parameters (frequency, gain, sample rate, bandwidth, antenna, duration) taken from config.ini and overridable via CLI flags, for verifying hardware/antenna setup without going through the full pass pipeline.

bin/generate_refresh_units.py

Creates and enables the refresh service and timer that periodically run the higher-level planning chain (update_tle.py → predict_passes.py → schedule_passes.py). Both are systemd user units, so the pipeline manages them without root. On a station that still has the system-wide units of an older version, this script removes those first (the only step that asks for sudo) and recreates the pass timers as user units.

config/config.example.ini

Public example configuration file for new installations. Copy this file to config/config.ini before first use.

config/config.ini

Active local configuration file used by the satpi scripts on a running system. This file is intentionally local and should not be committed.

scripts/install_base.sh

Interactive base installation script for Raspberry Pi OS. It installs required packages, applies base operating system settings, prepares the directory structure, and builds the required SatDump binary.

scripts/thin_noise_floor_db.py

One-off migration that converts an existing raw noise_floor.db into the time-averaged format (same as measure_noise_floor.py writes by default). Builds a new database next to the source and verifies it; the source is not modified.

systemd/satpi-refresh.service

Systemd service that executes the periodic satpi refresh workflow.

systemd/satpi-refresh.timer

Systemd timer that periodically triggers satpi-refresh.service.

results/generated_units/

Contains the generated per-pass systemd service and timer files, created by schedule_passes.py and linked into ~/.config/systemd/user/.

Configuration

Create the active configuration file from the example:

cp config/config.example.ini config/config.ini
nano config/config.ini

Minimum required adjustments

Before running satpi, at minimum you should review and adapt these settings in config/config.ini:
	•	[station]
	•	name
	•	timezone
	•	[qth]
	•	latitude
	•	longitude
	•	altitude_m
	•	[paths]
	•	base_dir if your installation path differs
	•	satdump_bin if SatDump is installed elsewhere
	•	mail_bin if msmtp is installed elsewhere
	•	python_bin if your Python path differs
	•	[hardware]
	•	source_id
	•	gain
	•	sample_rate
	•	bias_t
	•	[satellite.*]
	•	enabled
	•	min_elevation_deg
	•	frequency
	•	bandwidth
	•	pipeline
	•	[copytarget]
	•	enabled
	•	rclone_remote
	•	rclone_dir
	•	[notify]
	•	enabled
	•	mail_to
	•	mail_subject_prefix
	•	[reception_setup]
	•	antenna, SDR, feedline, host, and power-supply description fields should match your real setup

Additional sections worth reviewing once the basic pipeline is running:
	•	[decode] / [database] / [plots] — toggle the post_processing.py steps independently
	•	[processing_thresholds] — scoring thresholds used by analyze_reception.py
	•	[optimize_reception] — geometry tolerances and weighting used by optimize_reception.py
	•	[noise_floor] — measurement window, schedule, and frequency used by measure_noise_floor.py / analyze_noise_floor.py
	•	[testing] — duration_seconds used by --testmode smoke tests

If you only want the basic reception pipeline first, the most important items are:
	•	station and QTH
	•	paths
	•	hardware
	•	satellite definitions
	•	systemd service user

Path handling

All local project paths are configured in the [paths] section.

base_dir is the project root. Most project-specific paths in config.ini are stored relative to base_dir, for example:
	•	results/passes/passes.json
	•	results/passes
	•	results/tle/weather.tle
	•	results/database/reception.db

System binaries remain absolute paths:
	•	satdump_bin
	•	mail_bin
	•	python_bin

Installation notes

The base installation script prepares the operating system and builds SatDump:

bash scripts/install_base.sh

After that, two manual integrations are typically still required.

Configure rclone

rclone config

Configure msmtp

Create the mail configuration file:

nano ~/.msmtprc
chmod 600 ~/.msmtprc

Example structure:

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

Test mail delivery:

printf "Subject: satpi test\n\nTest mail.\n" | /usr/bin/msmtp YOUR_GMAIL_ADDRESS

When the blue Configuring msmtp dialog appears during installation, choose No for AppArmor support.

systemd integration

Generate the refresh units:

python3 bin/generate_refresh_units.py

This creates and links:
	•	satpi-refresh.service
	•	satpi-refresh.timer

The refresh timer runs the planning chain:
	1.	update TLE
	2.	predict passes
	3.	schedule pass timers

Check the result:

systemctl --user list-timers --all | grep satpi

Typical usage

Update TLE data manually:

python3 bin/update_tle.py

Predict passes manually:

python3 bin/predict_passes.py

Generate per-pass timers manually:

python3 bin/schedule_passes.py

Generate refresh units manually:

python3 bin/generate_refresh_units.py

Import all reception JSON files into SQLite:

python3 bin/import_to_db.py --all

Create a combined skyplot from all recorded passes:

python3 bin/plot_reception.py

Create a combined skyplot for a specific satellite:

python3 bin/plot_reception.py --satellite "METEOR-M2 4"

Create plots for one specific pass:

python3 bin/plot_reception.py --pass-id "2026-04-10_16-07-30_METEOR-M2_4"

Run reception optimizer manually:

python3 bin/optimize_reception.py --config config/config.ini

Query the reception database:

python3 bin/query_reception_db.py --latest 10

Score a decoded pass's image quality:

python3 bin/analyze_reception.py --last 1

Reprocess a pass manually (e.g. after a failed post-processing step):

python3 bin/post_processing.py --pass-id "2026-04-10_16-07-30_METEOR-M2_4" --decode --db --plots

Run a single noise floor measurement:

python3 bin/measure_noise_floor.py

Analyze recorded noise floor data:

python3 bin/analyze_noise_floor.py

Capture a broadband spectrum survey:

python3 bin/broadband_spectrum.py --fmin 80MHz --fmax 180MHz

Smoke-test the full per-pass chain in about a minute:

python3 bin/receive_orchestrator.py --pass-id "2026-04-10_16-07-30_METEOR-M2_4" --testmode

Test live reception with the hardware directly:

python3 bin/test_reception.py --duration 15


Output

Pass results

Pass-specific reception results are written to:

results/passes/

Each pass gets its own directory, for example:

results/passes/2026-04-10_16-07-30_METEOR-M2_4/

A pass directory may contain:
	•	reception.json
	•	<pipeline>.cadu (raw CADU stream)
	•	receive_pass.log, satdump_live.log or satpidecode_live.log, post_processing.log
	•	satpirender/ (rendered images, *_map.png with the map)
	•	<pass_id>_skyplot.png, <pass_id>_snr.png, <pass_id>_states.png
	•	decoded image products
	•	MSU-MR/ or AVHRR/
	•	dataset.json
	•	telemetry.json

Planning results

Prediction and planning artifacts are written to:

results/passes/

This directory is intended only for planning-related files such as:
	•	passes.json

Database

Reception history and derived pass metrics are stored in:

results/database/reception.db

Noise floor measurements are stored separately in:

results/database/noise_floor.db

Reports and combined plots

Combined plots and reports are written to:

results/reports/

Typical examples:
	•	skyplot_METEOR-M2_4.png
	•	skyplot_METEOR-M2_4_and_others.png
	•	skyplot_filtered.png

Optimization output

optimize_reception.py writes its report into results/reports/ (configurable via [optimize_reception]):
	•	similar-pass-groups-report.json
	•	similar-pass-groups-report.pdf (unless --json-only)
	•	group_skyplots/ (per-group skyplots, unless --no-skyplots)

Noise floor output

analyze_noise_floor.py writes into results/reports/ (configurable via --output-dir):
	•	noise_floor_report.json / noise_floor_report.pdf
	•	noise_hourly_profile.png, noise_heatmap.png, noise_timeline.png
	•	waterfalls/waterfall_<n>_<timestamp>.png

Runtime logs

General script logs are written to:

logs/

Structured reception data

For every recorded pass, receive_pass.py writes a reception.json file into the pass directory under results/passes/.

This file contains:
	•	pass identifiers and timing
	•	RF settings
	•	reception setup metadata
	•	time-stamped SNR / BER / sync-state samples
	•	azimuth and elevation samples

This JSON file is the basis for:
	•	database import
	•	traceable per-pass metadata storage
	•	later re-import if needed

Plots themselves are generated from the SQLite database, not directly from the JSON files.

Plotting logic

plot_reception.py uses the SQLite database as the source of truth.

Single-pass mode

If --pass-id is given, the script creates:
	•	one skyplot
	•	one SNR timeline
	•	one signal-state (Viterbi/Deframer) timeline

for exactly that pass.

Combined mode

If --pass-id is not given, the script creates one combined skyplot across all passes matching the selected filters.

Filtering supports:
	•	--satellite
	•	reception setup fields such as:
	•	--antenna-type
	•	--antenna-location
	•	--antenna-orientation
	•	--lna
	•	--rf-filter
	•	--feedline
	•	--sdr
	•	--raspberry-pi
	•	--power-supply
	•	--additional-info

Repeated use of the same filter option works as OR within that parameter. Different parameters are combined as AND.

Upload and notifications

If enabled in config.ini, satpi can:
	•	upload results via rclone
	•	create a share link
	•	send a notification email via msmtp

Documentation

Installation guide:

docs/INSTALL.md

Version

Current documented release: v1.4.0

Highlights of v1.4.0:
	•	Celestrak GP JSON support (tle_format = GP_JSON) — no API key required
	•	fix first_deframer_sync_delay_seconds always returning 0
	•	fix median SNR/BER calculation for even-length sample sets
	•	reception.json now includes pass geometry (AOS/LOS azimuth, direction, scheduled times)
	•	HOURLY scheduling frequency now supported in generate_refresh_units.py
	•	INSTALL.md: TLE source selection guide with Celestrak connectivity test
	•	config.example.ini: documented all three TLE source options

Highlights of v1.3.0:
	•	unified plotting in plot_reception.py
	•	single-pass plots now read from SQLite instead of directly from JSON
	•	combined plots and single-pass plots use the same database-backed workflow
	•	reception setup data now includes sdr in the database schema and import path

Author

Andreas Horvath
info[at]andreas-horvath.ch
WhatsApp: +41 79 249 57 12

Project

Autonomous, config-driven weather satellite reception pipeline for Raspberry Pi
