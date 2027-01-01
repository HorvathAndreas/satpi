# satpireceive, satpidecode, satpirender and satpimerge

Four separate programs for satpi:

- **satpireceive** reads the RTL-SDR and writes the raw IQ data (`.cu8`, same format as `rtl_sdr`).
- **satpidecode** turns IQ data of METEOR-M N2-3 / N2-4 (LRPT 72k) into CADU frames and raw images.
  It never touches the dongle.
- **satpirender.py** renders finished images from the CADU file. It is a Python script in `bin/` and does not
  have to be compiled.
- **satpimerge.py** fills the gaps of a pass with the packets of a second station (optional, also Python).

## Build

    sudo apt install build-essential pkg-config librtlsdr-dev libpng-dev
    cd ~/satpi/src
    make

The programs end up in `~/satpi/bin` and are listed in `.gitignore`: they have to be compiled on every
Raspberry Pi.

## Usage (from ~/satpi)

    bin/satpireceive --list                              # show dongles
    bin/satpireceive --device 00000001 --list-gains      # show valid gains
    bin/satpireceive --frequency 137.9MHz --sample-rate 2.4MHz --gain 43.4 --device 00000001 --duration 900 --output pass.cu8
    bin/satpidecode --input pass.cu8 --output-dir images

Render finished images from the CADU file:

    bin/satpirender.py --list-images
    bin/satpirender.py --input images/meteor_m2-x_lrpt.cadu --output-dir finished
    bin/satpirender.py --input images/meteor_m2-x_lrpt.cadu --output-dir finished --images ir,rgb221 --fill-gaps
    bin/satpirender.py --input images/meteor_m2-x_lrpt.cadu --output-dir finished --tle results/tle/weather.tle --overlay coast,borders,capitals
    bin/satpirender.py --input images/meteor_m2-x_lrpt.cadu --output-dir finished --config config/config.ini

Record and decode at the same time:

    bin/satpireceive ... --output pass.cu8 --stdout | bin/satpidecode --input - --sample-rate 2.4MHz --output-dir images

Change between gains while recording (`--bias-t-sweep` also switches the 5 V supply off and on); the `.json` file
says which setting was used from which sample:

    bin/satpireceive --frequency 137.9MHz --sample-rate 2.4MHz --device 00000001 --gain-sweep 28.0,38.6,43.4 --step-time 1 --duration 900 --output sweep.cu8

`bin/optimize_gain.py` uses this to find the gain with the best SNR during one pass. The pass is not received
normally. Measure day and night separately, the noise is different:

    bin/optimize_gain.py --list                                # coming passes
    bin/optimize_gain.py --pass-id ID --schedule               # starts by itself before the pass
    bin/optimize_gain.py --pass-id ID --gains 28.0,38.6,43.4 --bias-t both
    bin/optimize_gain.py --input results/iq/..._gain-sweep.cu8 # evaluate again

With an amplifier at the antenna, also try low gains (e.g. 8.7,15.7,20.7,28.0): the default list may overload the
dongle. An amplifier without supply blocks the signal, "bias-T off" is not the same as "without amplifier".

`--bias-t` is `off`, `on` or `both`. It puts 5 V on the antenna cable: only use it with an amplifier or antenna
that is made for it.

satpidecode takes the sample rate from the `.json` file next to the recording; without that file it needs
`--sample-rate`. `--help` shows all options. Ctrl-C stops cleanly.

## Selecting the software in satpi (config/config.ini)

    [software]
    receiver = satpireceive        ; or rtl_sdr
    decoder = satpidecode          ; or satdump
    satpireceive_bin = bin/satpireceive
    satpidecode_bin = bin/satpidecode

    [render]
    enabled = true                 ; render images after the pass
    images =                       ; empty = all that make sense, or e.g. ir,rgb221
    fill_gaps = false
    overlay = coast,borders,capitals,metropolises   ; empty = no map
    color_coast = ffd84a           ; name or RRGGBB, without #
    color_borders = ff9a3c
    color_capitals = ff3b30
    color_metropolises = ffffff
    color_text = ffffff
    text_size = 25

    [decode]
    enabled = false                ; no additional images by SatDump (MSU-MR/)

    [merge]
    enabled = true                 ; fill gaps from a second station, see below
    partner_host = satpi7.local

There is no fallback to other programs: if one is missing or does not start, the pass fails.

## Output of satpidecode

| File | Content |
|---|---|
| `msu_mr_chN.png` | raw image per channel |
| `meteor_m2-x_lrpt.cadu` | corrected frames, readable by SatDump |
| `reception.csv` | per second: sync, SNR, frequency offset, bit errors, frames |

## Images of satpirender

| Name | Image |
|---|---|
| `ch1` … `ch6` | single channel, geometry corrected, contrast stretched |
| `ir` | infrared with white clouds, from channel 4 |
| `ircolor` | infrared, high cold clouds in color; relative to the warmest area, not calibrated in degrees |
| `rgb221` | color image, only with daylight |

With orbit data (`--tle`) the sea and large lakes are blue in `ircolor`. `--overlay` writes a second copy of
every image, `<name>_map.png`, with coastlines (`coast`), `borders`, `capitals` and `metropolises` (other cities of
more than 1 million inhabitants, without suburbs, and Zurich). The satellite is recognized from its
telemetry. If only a few frames were received, these may be missing; then `--satellite 3` or `--satellite 4` names it
(satpi does that by itself). The position comes from the time stamps in the data and the orbit data, and fits
to about 1 km. The orbit data should be less than 10 days away from the pass. Map data: Natural Earth (public domain),
`lib/data/map.npz`.

`--config config/config.ini` takes all settings of `[render]` and the orbit data from the config file. Options
on the command line override it. `--rotate` is always given on the command line.

Images whose channel was not transmitted, or that need daylight at night, are skipped.

## Two stations (satpimerge)

Two stations that receive the same pass rarely miss the same packets. `bin/satpimerge.py` fills the gaps of this station
with the packets of the other one:

```ini
[merge]
enabled = true
partner_host = satpi7.local
```

`partner_host` is for a station in the same network. It needs an SSH login with a key; test it with
`ssh -o BatchMode=yes satpi7.local true`.

A station at another place is read from the cloud storage it uploads to, with rclone:

```ini
[merge]
enabled = true
partner_remote = dropbox:satpi7
wait_seconds = 600
```

Set only one of the two, and only on the station that should make the common images. After every pass the merged CADU file and its images are in
`results/passes/PASS_ID/satpimerge/`, rendered with the settings of `[render]`. The images of this station alone stay in
`satpirender/`.

- If the other station adds nothing, there is no `satpimerge/` directory.
- There is no fallback: if the other station cannot be reached or has not received the pass, the step fails and
  `satpimerge.log` says why. All other steps still run.

By hand, for an earlier pass:

```bash
python3 bin/post_processing.py --pass-id "PASS_ID" --merge --decode false --render false --db false --plots false --copy false --notify false
```

## Notes

The progress line is only shown in a terminal, not in log files. `NO_COLOR=1` switches the colors off.

The bit error rate is the estimated rate before Viterbi correction. SatDump calculates it differently and
shows higher values for the same signal, so the two numbers cannot be compared.

The interleaved 80k mode is not supported.
