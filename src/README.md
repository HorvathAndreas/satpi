# satpireceive, satpidecode and satpirender

Three separate programs for satpi:

- **satpireceive** reads the RTL-SDR and writes the raw IQ data (`.cu8`, same format as `rtl_sdr`).
- **satpidecode** turns IQ data of METEOR-M N2-3 / N2-4 (LRPT 72k) into CADU frames and raw images.
  It never touches the dongle.
- **satpirender.py** renders finished images from the CADU file. It is a Python script in `bin/` and does not
  have to be compiled.

## Build

    sudo apt install build-essential pkg-config librtlsdr-dev libpng-dev python3-numpy python3-pil python3-skyfield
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
    text_size = 40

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
telemetry; the position comes from the time stamps in the data and the orbit data, and fits to about 1 km. The
orbit data should be less than 10 days away from the pass. Map data: Natural Earth (public domain),
`lib/data/map.npz`.

`--config config/config.ini` takes all settings of `[render]` and the orbit data from the config file. Options
on the command line override it. `--rotate` is always given on the command line.

Images whose channel was not transmitted, or that need daylight at night, are skipped.

## Notes

The progress line is only shown in a terminal, not in log files. `NO_COLOR=1` switches the colors off.

The bit error rate is the estimated rate before Viterbi correction. SatDump calculates it differently and
shows higher values for the same signal, so the two numbers cannot be compared.

The interleaved 80k mode is not supported.
