#!/usr/bin/env python3
"""satpi – optimize_gain

Finds the receiver gain (and bias-T setting) with the best SNR.

During one satellite pass satpireceive changes between the settings every
second. Each setting therefore sees nearly the same satellite position, and the
settings can be compared although the signal rises and falls during the pass.
The signal does not have to be decodable, its power is enough.

SNR = power density in the middle of the signal compared with the noise on both
sides of it. Noise that is stronger in the middle than at the sides is measured
before and after the pass and removed. If the signal is weaker than the noise
(typical during the day), all steps of the pass are added up instead.

The pass used for this is not received normally: its timer is stopped and the
recording has gaps wherever a setting is too weak.

Author: Andreas Horvath
Project: satpi – Autonomous satellite reception pipeline
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "lib"))
from read_config import ConfigError, read_config
from satpi_util import DEFAULT_CONFIG_PATH, normalize_sat_name
from sdr_lock import sdr_lock
from user_units import user_systemctl_cmd

VERSION = "1.1.0"

DEFAULT_GAINS = "20.7,28.0,33.8,38.6,42.1,43.4,44.5,49.6"

# Spectrum (LRPT of METEOR-M: 72 kBaud, about 115 kHz wide)
FFT_SIZE = 4096
SIGNAL_HZ = 20e3            # +- this range is used of the signal, it is flat there
NOISE_HZ = (72e3, 140e3)    # noise on both sides
MAX_SECONDS_PER_STEP = 0.5  # more does not make the result better
SETTLE_SECONDS = 0.1        # after a change of the gain
SETTLE_BIAS_SECONDS = 0.4   # after switching the supply of an amplifier

MARGIN_SECONDS = 60         # recorded before and after the pass, for the noise
MIN_SNR_DB = 2.0            # parts of the pass with less than this are not used
MIN_ROUNDS = 10
MIN_SIGMA = 5.0             # weak signal: must be this far above its uncertainty
FLOOR_DB = -8.0             # lowest SNR that can be measured
SAME_DB = 0.2               # differences below this do not matter
MATCH_SECONDS = 300         # predicted times change a little with every TLE update


class SweepError(Exception):
    """Something prevents the sweep or its evaluation; the message says what."""


class WeakSignal(SweepError):
    """Not enough steps with a signal above the noise."""


class Setting(NamedTuple):
    gain: float
    bias_t: bool

    def __str__(self) -> str:
        return f"{self.gain:.1f} dB" + (", bias-T on" if self.bias_t else "")


class Ui:
    """Terminal output, same style as satpirender."""

    def __init__(self) -> None:
        self._color = sys.stdout.isatty() and not os.environ.get("NO_COLOR")
        self._live = sys.stdout.isatty()

    def paint(self, code: str, text: str) -> str:
        return f"\033[{code}m{text}\033[0m" if self._color else text

    def line(self, text: str = "") -> None:
        if self._live:
            print("\r\033[K", end="")
        print(text, flush=True)

    def field(self, name: str, value: str) -> None:
        self.line(f"  {self.paint('2', f'{name:<10}')}{value}")

    def progress(self, name: str, part: float) -> None:
        if self._live:
            full = int(part * 30)
            print(f"\r\033[K  {name:<10}{'━' * full}{self.paint('2', '─' * (30 - full))} {part:4.0%}", end="", flush=True)


# --- Pass --------------------------------------------------------------------

def _time(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def load_passes(config: Dict[str, Any]) -> List[Dict[str, Any]]:
    path = config["paths"]["pass_file"]
    try:
        with open(path, encoding="utf-8") as f:
            passes = json.load(f)
    except (OSError, ValueError) as e:
        raise SweepError(f"cannot read the predicted passes: {e}") from e
    if isinstance(passes, dict):
        passes = passes.get("passes", [])
    now = datetime.now(timezone.utc)
    return sorted((p for p in passes if _time(p["end"]) > now), key=lambda p: p["start"])


def find_pass(passes: List[Dict[str, Any]], pass_id: str) -> Dict[str, Any]:
    """The pass *pass_id*. A pass predicted again after a TLE update has a slightly different id."""
    for p in passes:
        if p["pass-id"] == pass_id:
            return p
    m = re.fullmatch(r"(\d{4}-\d\d-\d\d_\d\d-\d\d-\d\d)_(.+)", pass_id)
    if m:
        start = datetime.strptime(m[1], "%Y-%m-%d_%H-%M-%S").replace(tzinfo=timezone.utc)
        for p in passes:
            same = normalize_sat_name(p["satellite"]) == normalize_sat_name(m[2].replace("-", " "))
            if same and abs((_time(p["start"]) - start).total_seconds()) < MATCH_SECONDS:
                return p
    raise SweepError(f"pass '{pass_id}' is not among the coming passes (see --list)")


def stop_pass_timer(p: Dict[str, Any]) -> List[str]:
    """Stop the normal reception of this pass. Returns the names of the stopped timers."""
    r = subprocess.run(
        user_systemctl_cmd("list-units", "satpi-pass-*.timer", "--no-legend", "--plain", "--no-pager"),
        capture_output=True, text=True, timeout=20)
    if r.returncode != 0:
        raise SweepError(f"cannot list the pass timers: {r.stderr.strip()}")
    start, end = _time(p["start"]), _time(p["end"])
    stopped = []
    for name in re.findall(r"satpi-pass-\S+\.timer", r.stdout):
        m = re.match(r"satpi-pass-(\d{8}T\d{6})Z", name)
        if not m:
            continue
        at = datetime.strptime(m[1], "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
        if start - timedelta(seconds=MATCH_SECONDS + 300) < at < end:
            s = subprocess.run(user_systemctl_cmd("stop", name), capture_output=True, text=True, timeout=20)
            if s.returncode != 0:
                raise SweepError(f"cannot stop {name}: {s.stderr.strip()}")
            stopped.append(name)
    return stopped


# --- Recording ---------------------------------------------------------------

def record(args: argparse.Namespace, config: Dict[str, Any], ui: Ui) -> str:
    """Wait for the pass, record it with changing settings and return the IQ file."""
    hardware, paths = config["hardware"], config["paths"]
    receiver = config.get("software", {}).get("satpireceive_bin") or os.path.join(paths["base_dir"], "bin", "satpireceive")
    if not os.access(receiver, os.X_OK):
        raise SweepError(f"satpireceive not found: {receiver} (build it with make in src/)")
    iq_dir = config.get("iq_recording", {}).get("output_dir") or os.path.join(paths["base_dir"], "results", "iq")
    p = find_pass(load_passes(config), args.pass_id)
    count = len(args.gains.split(",")) * (2 if args.bias_t == "both" else 1) if args.gains != "all" else 0
    ui.field("Pass", f"{p['satellite']}, {_time(p['start']).astimezone():%Y-%m-%d %H:%M}, {p['max_elevation']:.0f}° high")
    ui.field("Gains", args.gains.replace(",", ", ") + (" dB" if count else " steps of the dongle"))
    ui.field("Bias-T", {"off": "off", "on": "on", "both": "off and on"}[args.bias_t])

    # The pass may be predicted again while waiting (nightly update), so look again shortly before.
    # The timer of the normal reception fires pre_start_seconds before the pass.
    lead = max(MARGIN_SECONDS, config.get("scheduling", {}).get("pre_start", 120)) + 45
    while True:
        wait = (_time(p["start"]) - datetime.now(timezone.utc)).total_seconds() - lead
        if wait <= 0:
            break
        ui.progress("Waiting", 0)
        time.sleep(min(wait, 30))
        if wait < 90:
            p = find_pass(load_passes(config), p["pass-id"])
    p = find_pass(load_passes(config), p["pass-id"])
    for name in stop_pass_timer(p):
        ui.field("Stopped", name)

    os.makedirs(iq_dir, exist_ok=True)
    begin = _time(p["start"]) - timedelta(seconds=MARGIN_SECONDS)
    end = _time(p["end"]) + timedelta(seconds=MARGIN_SECONDS)
    rate = float(hardware["sample_rate"])
    need = (end - begin).total_seconds() * rate * 2 / 1e9
    free = shutil.disk_usage(iq_dir).free / 1e9
    if free < need + 5:
        raise SweepError(f"not enough disk space: {free:.0f} GB free, {need:.0f} GB needed")
    iq_file = os.path.join(iq_dir, f"{p['pass-id']}_gain-sweep.cu8")

    with sdr_lock(timeout=90) as locked:
        if not locked:
            raise SweepError("the RTL-SDR is used by another satpi program")
        time.sleep(max(0.0, (begin - datetime.now(timezone.utc)).total_seconds()))
        seconds = (end - datetime.now(timezone.utc)).total_seconds()
        if seconds < 60:
            raise SweepError("the pass is over")
        cmd = [receiver, "--frequency", str(int(p["frequency_hz"])), "--sample-rate", str(int(rate)),
               "--device", str(hardware["source_id"]), "--gain-sweep", args.gains, "--step-time", str(args.step_time),
               "--duration", str(int(seconds)), "--output", iq_file]
        if args.bias_t != "off":
            cmd.append("--bias-t-sweep" if args.bias_t == "both" else "--bias-t")
        ui.field("Recording", f"{iq_file} ({seconds / 60:.0f} minutes)")
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        try:
            began = time.monotonic()
            while proc.poll() is None:
                ui.progress("Recording", min(1.0, (time.monotonic() - began) / seconds))
                time.sleep(1)
        finally:
            if proc.poll() is None:                     # Ctrl-C: end cleanly, bias-T off
                proc.send_signal(signal.SIGTERM)
                proc.wait(timeout=20)
        messages = proc.stderr.read() if proc.stderr else ""
        if proc.returncode not in (0, 3):
            raise SweepError("satpireceive failed: " + (messages.strip().splitlines() or ["no message"])[-1])
    with open(iq_file + ".json", encoding="utf-8") as f:
        meta = json.load(f)
    meta.update({"pass_id": p["pass-id"], "satellite": p["satellite"], "pass_start": p["start"], "pass_end": p["end"]})
    with open(iq_file + ".json", "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)
    return iq_file


# --- Measurement -------------------------------------------------------------

class Measurement(NamedTuple):
    seconds: np.ndarray         # middle of each step, from the start of the recording
    setting: np.ndarray         # index into settings
    ratio: np.ndarray           # density in the middle / density at the sides
    level: np.ndarray           # total power in dB below full scale
    clipped: np.ndarray         # share of samples at the limit of the converter
    settings: List[Setting]


def measure(iq_file: str, meta: Dict[str, Any], ui: Ui) -> Measurement:
    rate = float(meta["sample_rate"])
    steps = meta["sweep"]["steps"]
    try:
        iq = np.memmap(iq_file, np.uint8, "r")
    except (OSError, ValueError) as e:
        raise SweepError(f"cannot read {iq_file}: {e}") from e
    iq = iq[:len(iq) // 2 * 2].reshape(-1, 2)
    settings = sorted({Setting(s["gain"], s["bias_t"]) for s in steps}, key=lambda s: (s.bias_t, s.gain))
    window = np.hanning(FFT_SIZE).astype(np.float32)
    f = np.abs(np.fft.fftfreq(FFT_SIZE, 1 / rate))
    middle = (f < SIGNAL_HZ) & (f > 1500)               # without the DC peak of the dongle
    sides = (f > NOISE_HZ[0]) & (f < NOISE_HZ[1])
    rows = []
    for i, s in enumerate(steps):
        ui.progress("Measuring", i / len(steps))
        settle = SETTLE_BIAS_SECONDS if i and s["bias_t"] != steps[i - 1]["bias_t"] else SETTLE_SECONDS
        a = int(s["sample"] + (settle if i else 0.0) * rate)
        b = min(int((steps[i + 1]["sample"] if i + 1 < len(steps) else len(iq)) - 0.06 * rate), len(iq))
        blocks = min(b - a, int(MAX_SECONDS_PER_STEP * rate)) // FFT_SIZE
        if blocks < 20:
            continue
        raw = np.asarray(iq[a:a + blocks * FFT_SIZE])
        x = raw.astype(np.float32) - 127.5
        z = (x[:, 0] + 1j * x[:, 1]).reshape(blocks, FFT_SIZE)
        density = np.mean(np.abs(np.fft.fft(z * window, axis=1)) ** 2, axis=0)
        # Medians: single interfering carriers do not count
        rows.append((
            (a + blocks * FFT_SIZE / 2) / rate, settings.index(Setting(s["gain"], s["bias_t"])),
            np.median(density[middle]) / max(np.median(density[sides]), 1e-9),
            10 * np.log10(np.mean(x * x) * 2 / (2 * 127.5 ** 2) + 1e-9),
            np.mean((raw == 0) | (raw == 255))))
    if not rows:
        raise SweepError("the recording is too short")
    t, k, ratio, level, clipped = (np.array(c) for c in zip(*rows))
    return Measurement(t, k.astype(int), ratio, level, clipped, settings)


class Result(NamedTuple):
    setting: Setting
    snr_db: float               # average over the used part of the pass
    difference: float           # to the best setting
    error: float                # uncertainty of the difference (2 sigma)
    level: float
    clipped: float
    count: int
    visible: bool = True        # False: no signal, SNR is an upper limit


def compare(m: Measurement, start: Optional[float], end: Optional[float]) -> Tuple[List[Result], np.ndarray, np.ndarray]:
    """Compare the settings. Returns the results (best first), the SNR and which steps were used."""
    n = len(m.settings)
    base = np.ones(n)
    if start is not None and end is not None:
        quiet = (m.seconds < start - 5) | (m.seconds > end + 5)
        for k in range(n):
            if (quiet & (m.setting == k)).sum() >= 4:
                base[k] = np.median(m.ratio[quiet & (m.setting == k)])
    linear = m.ratio / base[m.setting] - 1
    snr = 10 * np.log10(np.maximum(linear, 10 ** (FLOOR_DB / 10)))

    # Whole rounds are used or not used, never single settings: that would favor the weak ones
    round_time = np.median(np.diff(m.seconds)) * n
    rounds = ((m.seconds - m.seconds[0]) / round_time).astype(int)
    best_half = np.array([np.median(np.sort(snr[rounds == r])[-max(1, n // 2):]) if (rounds == r).any() else FLOOR_DB
                          for r in range(rounds.max() + 1)])
    used = best_half[rounds] >= MIN_SNR_DB
    if start is not None and end is not None:
        used &= (m.seconds > start) & (m.seconds < end)
    if len(np.unique(rounds[used])) < MIN_ROUNDS:
        raise WeakSignal(
            f"signal too weak: only {len(np.unique(rounds[used]))} rounds with more than {MIN_SNR_DB:.0f} dB SNR, "
            f"{MIN_ROUNDS} are needed (best round {best_half.max():.1f} dB). Use a pass with a better signal")

    # SNR = curve over time (straight pieces) + a constant for every setting
    t, y, k = m.seconds[used], snr[used], m.setting[used]
    present = [i for i in range(n) if (k == i).sum() >= 5]
    if len(present) < n:
        raise SweepError("too few measurements for: " + "; ".join(str(m.settings[i]) for i in range(n) if i not in present))
    knots = np.arange(t[0], t[-1] + round_time, max(1.5 * round_time, 10.0))
    curve = np.maximum(0, 1 - np.abs(t[:, None] - knots) / (knots[1] - knots[0])) if len(knots) > 1 else np.ones((len(t), 1))
    curve = curve[:, curve.sum(0) > 0]
    dummy = (k[:, None] == np.arange(n)).astype(float)
    a = np.hstack([curve, dummy[:, 1:] - dummy[:, :1]])     # the constants add up to 0
    weight = np.ones(len(t))
    for _ in range(10):                                     # single disturbed steps count less
        w = a * weight[:, None]
        x = np.linalg.lstsq(w, y * weight, rcond=None)[0]
        rest = y - a @ x
        sigma = max(1.4826 * np.median(np.abs(rest)), 0.02)
        weight = np.sqrt(np.minimum(1, 1.5 * sigma / np.maximum(np.abs(rest), 1e-9)))
    cov = np.linalg.pinv((a * weight[:, None]).T @ (a * weight[:, None])) * max(sigma, np.sqrt(np.sum((rest * weight) ** 2) / max(1, len(t) - a.shape[1]))) ** 2
    c = curve.shape[1]
    turn = np.vstack([-np.ones(n - 1), np.eye(n - 1)])
    effect, cov = turn @ x[c:], turn @ cov[c:, c:] @ turn.T
    top = int(np.argmax(effect))
    mean = float(np.mean(curve @ x[:c]))
    results = [Result(
        m.settings[i], mean + effect[i], effect[i] - effect[top],
        2 * float(np.sqrt(max(0.0, cov[i, i] + cov[top, top] - 2 * cov[i, top]))),
        float(np.median(m.level[used & (m.setting == i)])), float(np.mean(m.clipped[used & (m.setting == i)])),
        int((k == i).sum())) for i in np.argsort(-effect)]
    return results, snr, used


def compare_weak(m: Measurement, start: float, end: float) -> Tuple[List[Result], np.ndarray]:
    """Compare the settings with a signal far below the noise.

    For every setting: ratio = constant + strength * expected shape of the pass. The
    shape is given, it is not taken from the noisy data. Uncertainties come from
    leaving out parts of the pass at random (bootstrap over blocks of rounds).
    """
    n = len(m.settings)
    shape = np.sin(np.pi * np.clip((m.seconds - start) / (end - start), 0, 1)) ** 2
    round_time = np.median(np.diff(m.seconds)) * n
    block = ((m.seconds - m.seconds[0]) / (5 * round_time)).astype(int)     # disturbances last longer than a round
    blocks = block.max() + 1

    def sums(values: np.ndarray) -> np.ndarray:         # per setting and block
        return np.array([np.bincount(block[m.setting == k], values[m.setting == k], blocks) for k in range(n)])

    # Single disturbed steps: limited to 4 sigma around the median of their setting
    ratio = m.ratio.copy()
    for k in range(n):
        q = m.setting == k
        middle = np.median(ratio[q])
        limit = 4 * 1.4826 * np.median(np.abs(ratio[q] - middle))
        ratio[q] = np.clip(ratio[q], middle - limit, middle + limit)
    parts = [sums(v) for v in (np.ones(len(ratio)), shape, ratio, shape * shape, shape * ratio)]

    def strength(weight: np.ndarray) -> np.ndarray:
        c, x, y, xx, xy = (p @ weight for p in parts)
        return (xy - x * y / c) / (xx - x * x / c)

    value = strength(np.ones(blocks))
    rng = np.random.default_rng(1)
    tries = np.array([strength(rng.multinomial(blocks, np.full(blocks, 1 / blocks)).astype(float)) for _ in range(1000)])
    sigma = tries.std(axis=0)
    visible = value > 2 * sigma                         # the others receive nothing, e.g. amplifier without supply
    together = value[visible].mean() / max(tries[:, visible].mean(axis=1).std(), 1e-9) if visible.any() else 0.0
    if together < MIN_SIGMA:
        raise SweepError(f"signal too weak: at most {10 * np.log10(max(value.max(), 1e-3)):.0f} dB SNR. Use a pass with a better signal")
    top = int(np.argmax(np.where(visible, value, 0)))
    value = np.where(visible, value, 2 * sigma)         # upper limit
    snr = 10 * np.log10(value)
    error = 2 * 4.343 * np.std(tries / value - (tries[:, top] / value[top])[:, None], axis=0)
    seen = (m.seconds > start) & (m.seconds < end)
    return [Result(
        m.settings[i], float(snr[i]), float(snr[i] - snr[top]), float(error[i]),
        float(np.median(m.level[seen & (m.setting == i)])), float(np.mean(m.clipped[seen & (m.setting == i)])),
        int((m.setting == i).sum()), bool(visible[i])) for i in np.argsort(-np.where(visible, snr, snr - 100))], seen


def recommend(results: List[Result], current: Setting) -> Tuple[Setting, str]:
    equal = [r for r in results if r.visible and -r.difference <= max(SAME_DB, r.error)]
    now = next((r for r in results if r.setting == current), None)
    if now in equal:
        return current, f"keep {current}, no other setting is measurably better"
    # Among equal settings the lowest gain: more reserve against strong signals
    choice = min(equal, key=lambda r: (r.setting.bias_t, r.setting.gain)).setting
    gain = f"; {current} receives nothing" if now and not now.visible else f", {-now.difference:.1f} dB better than {current}" if now else ""
    return choice, f"{choice}{gain}"


def evaluate(iq_file: str, config: Dict[str, Any], ui: Ui) -> int:
    try:
        with open(iq_file + ".json", encoding="utf-8") as f:
            meta = json.load(f)
    except (OSError, ValueError) as e:
        raise SweepError(f"cannot read the metadata of the recording: {e}") from e
    if not meta.get("sweep", {}).get("steps"):
        raise SweepError("this is not a recording with a gain sweep")
    if meta.get("bytes_not_written_to_file"):
        raise SweepError("the recording has gaps, the steps cannot be assigned")
    m = measure(iq_file, meta, ui)
    start = end = None
    if meta.get("pass_start") and meta.get("pass_end"):
        zero = _time(meta["first_chunk_utc"])
        start, end = ((_time(meta[k]) - zero).total_seconds() for k in ("pass_start", "pass_end"))
    weak = False
    try:
        results, snr, used = compare(m, start, end)
    except WeakSignal:
        if start is None or end is None:
            raise
        weak = True
        results, used = compare_weak(m, start, end)
        snr = 10 * np.log10(m.ratio)
    current = Setting(float(config["hardware"]["gain"]), bool(config["hardware"].get("bias_t", False)))
    choice, text = recommend(results, current)
    if weak and max(r.error for r in results if r.visible) > 1.0 and choice == current:
        text += f" (differences below {max(r.error for r in results if r.visible):.1f} dB cannot be seen with this signal)"

    ui.field("Used", f"{used.sum()} of {len(used)} steps, {used.sum() * np.median(np.diff(m.seconds)) / 60:.1f} minutes with signal")
    if weak:
        ui.field("Note", "signal weaker than the noise, added up over the whole pass; SNR = highest point")
    ui.line()
    ui.line("  " + ui.paint("2", f"{'Setting':<22}{'SNR':>8}{'Difference':>16}   {'Level':>9}  Clipped"))
    worst = max(3.0, *(-r.difference for r in results if r.visible))
    for r in results:
        if not r.visible:
            ui.line(f"  ○ {r.setting!s:<20}{'no signal':>24}   {r.level:>6.1f} dB  {r.clipped:>6.1%}")
            continue
        mark = ui.paint("32", "●") if r.setting == choice else "○"
        name = str(r.setting) + (" (now)" if r.setting == current else "")
        diff = "best" if r.difference == 0 else f"{r.difference:+.1f} ± {r.error:.1f} dB"
        bar = "━" * max(1, round(12 * (1 + r.difference / worst)))
        ui.line(f"  {mark} {name:<20}{r.snr_db:>5.1f} dB{diff:>16}   {r.level:>6.1f} dB  {r.clipped:>6.1%}  {ui.paint('36', bar)}")
    ui.line()
    ui.line("  " + ui.paint("1", "Recommendation: ") + text)
    report = os.path.join(config["paths"]["reports_dir"], os.path.basename(iq_file).removesuffix(".cu8") + ".json")
    os.makedirs(os.path.dirname(report), exist_ok=True)
    with open(report, "w", encoding="utf-8") as f:
        json.dump({
            "iq_file": iq_file, "pass_id": meta.get("pass_id"), "satellite": meta.get("satellite"),
            "recorded_utc": meta.get("first_chunk_utc"), "recommendation": choice._asdict(), "text": text, "weak_signal": weak,
            "results": [{**r.setting._asdict(), **{k: round(v, 4) for k, v in r._asdict().items() if k != "setting"}} for r in results],
            "steps": [{"seconds": round(float(t), 2), **m.settings[k]._asdict(), ("ratio_db" if weak else "snr_db"): round(float(v), 3), "used": bool(u)}
                      for t, k, v, u in zip(m.seconds, m.setting, snr, used)],
        }, f, indent=1)
    ui.field("Report", report)
    return 0


# --- Command line ------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="optimize_gain", allow_abbrev=False,
        description="Find the gain (and bias-T setting) with the best SNR during one satellite pass.",
        epilog="The pass is not received normally. The recording stays with the other IQ recordings.")
    what = p.add_mutually_exclusive_group(required=True)
    what.add_argument("--list", action="store_true", help="show the coming passes and exit")
    what.add_argument("--pass-id", metavar="ID", help="record this pass and evaluate it (waits until it begins)")
    what.add_argument("--input", metavar="FILE", help="evaluate a recording made earlier")
    p.add_argument("--schedule", action="store_true",
                   help="with --pass-id: do not wait, start by itself before the pass")
    p.add_argument("--gains", default=DEFAULT_GAINS, metavar="LIST",
                   help=f"gains to compare, or all (default: {DEFAULT_GAINS})")
    p.add_argument("--bias-t", choices=("off", "on", "both"), default="off",
                   help="5 V supply for an amplifier at the antenna; both = every gain without and with it. "
                        "Only for antennas and amplifiers that tolerate 5 V (default: off)")
    p.add_argument("--step-time", type=float, default=1.0, metavar="S", help="seconds per step (default: 1)")
    p.add_argument("--config", default=str(DEFAULT_CONFIG_PATH), metavar="FILE", help="path to config.ini")
    p.add_argument("--version", action="version", version=f"optimize_gain {VERSION}")
    args = p.parse_args()
    if args.schedule and not args.pass_id:
        p.error("--schedule needs --pass-id")
    if not 0.5 <= args.step_time <= 60:
        p.error("--step-time must be from 0.5 to 60 seconds")
    if args.gains != "all" and not re.fullmatch(r"\s*\d+(\.\d+)?\s*(,\s*\d+(\.\d+)?\s*)*", args.gains):
        p.error(f"cannot read the gains '{args.gains}'. Example: 28.0,33.8,43.4")
    args.gains = args.gains.replace(" ", "")
    return args


def schedule(args: argparse.Namespace, config: Dict[str, Any], ui: Ui) -> int:
    """Start this program by itself 5 minutes before the pass, with a one-time user timer."""
    p = find_pass(load_passes(config), args.pass_id)
    at = _time(p["start"]) - timedelta(minutes=5)
    if at < datetime.now(timezone.utc) + timedelta(seconds=30):
        raise SweepError("the pass begins too soon for --schedule, start without it")
    user_systemctl_cmd()                                # sets the environment for systemd-run
    unit = "satpi-gain-sweep-" + re.sub(r"[^A-Za-z0-9]+", "-", p["pass-id"])
    log = os.path.join(config["paths"]["log_dir"], unit + ".log")
    cmd = ["systemd-run", "--user", f"--unit={unit}", f"--on-calendar={at:%Y-%m-%d %H:%M:%S} UTC",
           "--timer-property=AccuracySec=1s", f"--property=StandardOutput=append:{log}",
           f"--property=StandardError=append:{log}",
           sys.executable, os.path.abspath(__file__), "--pass-id", p["pass-id"], "--gains", args.gains,
           "--bias-t", args.bias_t, "--step-time", str(args.step_time), "--config", os.path.abspath(args.config)]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
    if r.returncode != 0:
        raise SweepError(f"cannot create the timer: {r.stderr.strip()}")
    ui.field("Pass", f"{p['satellite']}, {_time(p['start']).astimezone():%Y-%m-%d %H:%M}, {p['max_elevation']:.0f}° high")
    ui.field("Starts", f"{at.astimezone():%Y-%m-%d %H:%M}, by itself (lost after a restart of the Raspberry Pi)")
    ui.field("Result", log)
    ui.field("Cancel", f"systemctl --user stop {unit}.timer")
    return 0


def main() -> int:
    args = parse_args()
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    ui = Ui()
    ui.line(ui.paint("1", f"optimize_gain {VERSION}") + ui.paint("2", "  gain and bias-T with the best SNR"))
    try:
        config = read_config(args.config)
        if args.list:
            for p in load_passes(config):
                ui.line(f"  {p['pass-id']:<36}{_time(p['start']).astimezone():%a %d %b %H:%M}  {p['max_elevation']:>3.0f}°")
            return 0
        if args.schedule:
            return schedule(args, config, ui)
        iq_file = args.input or record(args, config, ui)
        if args.input:
            ui.field("Input", iq_file)
        return evaluate(iq_file, config, ui)
    except BrokenPipeError:                             # e.g. --list | head
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        return 0
    except (SweepError, ConfigError, OSError, subprocess.SubprocessError) as e:
        ui.line(ui.paint("31", f"  Error: {e}"))
        return 1
    except KeyboardInterrupt:
        ui.line("  Stopped")
        return 130


if __name__ == "__main__":
    sys.exit(main())
