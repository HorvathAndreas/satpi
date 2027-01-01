"""satpi – measurements with the radio of this station

gain    which gain receives best? During one pass satpireceive changes between
        several gains every second. Each of them sees nearly the same position of
        the satellite, so they can be compared although the signal rises and falls.
        The signal does not have to be decodable, its power is enough.
noise   how strong is the interference right here? Once a second, for finding a
        good place for the antenna.

Author: Andreas Horvath, https://satpi.org
"""

from __future__ import annotations

from typing import Any, Dict, Iterator, List, NamedTuple, Optional, Tuple

import numpy as np

WANTED_GAINS = (9, 14, 19, 24, 29, 34, 38.6, 42, 44, 49.6)

# Spectrum (LRPT of METEOR-M: 72 kBaud, about 115 kHz wide)
FFT_SIZE = 4096
SIGNAL_HZ = 20e3            # +- this range is used of the signal, it is flat there
NOISE_HZ = (72e3, 140e3)    # noise on both sides
MAX_SECONDS_PER_STEP = 0.5  # more does not make the result better
SETTLE_SECONDS = 0.1        # after a change of the gain
SETTLE_BIAS_SECONDS = 0.4   # after switching the supply of an amplifier

MIN_SNR_DB = 2.0            # parts of the pass with less than this are not used
MIN_ROUNDS = 10
MIN_SIGMA = 5.0             # weak signal: must be this far above its uncertainty
FLOOR_DB = -8.0             # lowest SNR that can be measured
SAME_DB = 0.2               # differences below this do not matter


class SweepError(Exception):
    """Something prevents the evaluation; the message says what."""


class WeakSignal(SweepError):
    """Not enough steps with a signal above the noise."""


class Setting(NamedTuple):
    gain: float
    bias_t: bool

    def __str__(self) -> str:
        return f"{self.gain:.1f} dB"


class Measurement(NamedTuple):
    seconds: np.ndarray         # middle of each step, from the start of the recording
    setting: np.ndarray         # index into settings
    ratio: np.ndarray           # density in the middle / density at the sides
    level: np.ndarray           # total power in dB below full scale
    clipped: np.ndarray         # share of samples at the limit of the converter
    settings: List[Setting]


def measure(iq_file: str, meta: Dict[str, Any]) -> Measurement:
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


class Evaluation(NamedTuple):
    results: List[Result]       # best first
    choice: float               # recommended gain
    text: str


def gains_to_try(possible: List[float], current: float) -> List[float]:
    """Every tuner has its own steps. Lower ones than about 9 dB never receive best."""
    return sorted({min(possible, key=lambda g: abs(g - wanted)) for wanted in WANTED_GAINS} | {current})


def evaluate(iq_file: str, meta: Dict[str, Any], start: float, end: float, current: float) -> Evaluation:
    """Compare the gains of a recording. *start* and *end*: seconds of rise and set in it."""
    if meta.get("bytes_not_written_to_file"):
        raise SweepError("the recording has gaps, the steps cannot be assigned")
    m = measure(iq_file, meta)
    try:
        results = compare(m, start, end)[0]
    except WeakSignal:
        results = compare_weak(m, start, end)[0]
    choice, text = recommend(results, Setting(current, m.settings[0].bias_t))
    return Evaluation(results, choice.gain, text)


# --- Noise -------------------------------------------------------------------

def noise_levels(stream: Any, rate: int) -> Iterator[Tuple[float, float]]:
    """Once a second: noise in the channel of the satellite in dB below full scale, share of clipped samples."""
    window = np.hanning(FFT_SIZE).astype(np.float32)
    f = np.abs(np.fft.fftfreq(FFT_SIZE, 1 / rate))
    channel = (f > 1500) & (f < 60e3)
    while True:
        data = stream.read(rate * 2)
        if len(data) < rate * 2:
            return
        raw = np.frombuffer(data, np.uint8)[:FFT_SIZE * 2 * 200]
        x = raw.astype(np.float32).reshape(-1, FFT_SIZE, 2) - 127.5
        density = np.abs(np.fft.fft((x[..., 0] + 1j * x[..., 1]) * window, axis=1)) ** 2
        power = density[:, channel].mean(axis=0).sum() / (FFT_SIZE * (window ** 2).sum())
        yield 10 * np.log10(power / 127.5 ** 2 + 1e-12), float(np.mean((raw == 0) | (raw == 255)))
