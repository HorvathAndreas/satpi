#!/usr/bin/env python3
"""Combine the IQ recordings of one pass from two stations.

Two receivers with independent clocks record the same pass.  This tool

  decimate   reduces a raw 2.4 MS/s cu8 recording to 300 kS/s cs16
  combine    aligns two decimated recordings in time, sample rate, frequency
             and phase, then forms a two-antenna beam that maximises the
             ratio of in-band power (the LRPT signal) to out-of-band power
             (noise and interference, measured next to the signal)

The combined stream is written as cs16 and can be decoded offline, e.g.
  satdump meteor_m2-x_lrpt baseband OUT.cs16 OUTDIR --samplerate 300000 \
          --baseband_format cs16
"""
import argparse
import json
import os
import sys
from datetime import datetime

import numpy as np
from scipy import fft as sfft
from scipy import signal

FS = 300_000            # working sample rate
DECIM = 8
NTAPS = 257             # NTAPS-1 must be a multiple of DECIM
PASS_HZ = 135_000       # decimation filter passband edge
I16_SCALE = 200.0
IN_HZ = 62_000          # |f| <= IN_HZ: signal band
OUT_LO, OUT_HI = 80_000, 130_000   # reference band for noise/interference
SEG = 65536             # tracking segment (0.218 s)
SUB = 2048              # covariance sub-block (6.8 ms)


def log(*a):
    print(*a, file=sys.stderr, flush=True)


# --------------------------------------------------------------------------
# decimate
# --------------------------------------------------------------------------
def cmd_decimate(args):
    meta = json.load(open(args.input + ".json"))
    fs_raw = meta["sample_rate"]
    if fs_raw != FS * DECIM:
        sys.exit(f"unexpected sample rate {fs_raw}")
    h = signal.firwin(NTAPS, (PASS_HZ + 15_000), fs=fs_raw, window="hamming").astype(np.float32)
    out = sys.stdout.buffer if args.output == "-" else open(args.output, "wb")
    n_new = 1 << 22
    tail = np.zeros(NTAPS - 1, np.complex64)
    q0 = (NTAPS - 1) // DECIM
    total = 0
    with open(args.input, "rb") as f:
        while True:
            raw = np.frombuffer(f.read(n_new * 2), np.uint8)
            raw = raw[: len(raw) // (2 * DECIM) * 2 * DECIM]
            if len(raw) == 0:
                break
            x = (raw.astype(np.float32) - 127.5).view(np.complex64)
            buf = np.concatenate([tail, x])
            y = signal.upfirdn(h, buf, down=DECIM)[q0:q0 + len(x) // DECIM]
            tail = buf[-(NTAPS - 1):]
            y = y * I16_SCALE
            o = np.empty(2 * len(y), np.int16)
            o[0::2] = np.clip(np.rint(y.real), -32767, 32767)
            o[1::2] = np.clip(np.rint(y.imag), -32767, 32767)
            out.write(o.tobytes())
            total += len(y)
    if args.output != "-":
        out.close()
        meta_out = dict(meta, iq_file=args.output, format="cs16", bytes_per_sample=4,
                        sample_rate=FS, samples=total, decimated_from=args.input)
        json.dump(meta_out, open(args.output + ".json", "w"), indent=2)
    log(f"decimated {total} samples")


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------
def open_iq(path):
    """Memory-map an interleaved integer IQ file; returns an (n, 2) view."""
    dt = {".cs8": np.int8, ".cs16": np.int16}[os.path.splitext(path)[1]]
    m = np.memmap(path, dt, "r")
    return m[: len(m) // 2 * 2].reshape(-1, 2)


def cplx(m, start, n):
    """Samples [start, start+n) as complex64, zero-padded outside the file."""
    out = np.zeros(n, np.complex64)
    a, b = max(start, 0), min(start + n, len(m))
    if b > a:
        blk = np.asarray(m[a:b], np.float32)
        out[a - start:b - start] = blk[:, 0] + 1j * blk[:, 1]
    return out


def start_time(path, override):
    if override:
        return datetime.fromisoformat(override.replace("Z", "+00:00")).timestamp()
    meta = json.load(open(path + ".json"))
    return datetime.fromisoformat(meta["first_chunk_utc"].replace("Z", "+00:00")).timestamp()


def coarse_lag(m1, m2, n0, guess, search=int(0.3 * FS), blk=4096, nblk=32, step=16384,
               f_max=450.0, f_step=50.0):
    """Lag L (x1[n] matches x2[n+L]) and rough frequency offset.

    Short coherent cross-correlations, summed incoherently over many blocks,
    for a grid of frequency offsets.
    """
    nfft = 1 << int(np.ceil(np.log2(2 * search + blk)))
    bin_hz = FS / nfft
    shifts = [int(round(f / bin_hz)) for f in np.arange(-f_max, f_max + 1, f_step)]
    acc = np.zeros((len(shifts), 2 * search + 1), np.float32)
    for k in range(nblk):
        n = n0 + k * step
        a = cplx(m1, n, blk)
        b = cplx(m2, n + guess - search, 2 * search + blk)
        a /= np.sqrt(np.sum(np.abs(a) ** 2)) + 1e-30
        b /= np.sqrt(np.mean(np.abs(b) ** 2) * blk) + 1e-30
        A = np.conj(sfft.fft(a, nfft, workers=4))
        B = sfft.fft(b, nfft, workers=4)
        for i, sh in enumerate(shifts):
            c = sfft.ifft(np.roll(A, sh) * B, workers=4)[:2 * search + 1]
            acc[i] += c.real ** 2 + c.imag ** 2
    i, k = np.unravel_index(int(np.argmax(acc)), acc.shape)
    quality = (acc[i, k] - np.median(acc)) / (np.std(acc) + 1e-30)
    # x2 ~ x1 * exp(-j 2 pi df t)  ->  peak where conj(A) is rolled by -df
    return guess - search + int(k), float(quality), -shifts[i] * bin_hz


def seg_peak(x1, x2, f_lo, f_hi, dec=64, nfft=8192):
    """Frequency, complex amplitude and coherence of x1*conj(x2)."""
    z = (x1 * np.conj(x2)).reshape(-1, dec).sum(1)
    spec = np.fft.fft(z, nfft)
    f = np.fft.fftfreq(nfft, dec / FS)
    sel = np.flatnonzero((f >= f_lo) & (f <= f_hi))
    mag = np.abs(spec[sel])
    i = int(np.argmax(mag))
    k = sel[i]
    # parabolic refinement of the peak frequency
    a, b, c = np.abs(spec[(k - 1) % nfft]), np.abs(spec[k]), np.abs(spec[(k + 1) % nfft])
    d = 0.5 * (a - c) / (a - 2 * b + c + 1e-30)
    freq = f[k] + d * FS / dec / nfft
    # complex amplitude at the refined frequency, referenced to the segment centre
    t = (np.arange(len(z)) - (len(z) - 1) / 2) * dec / FS
    amp = np.sum(z * np.exp(-2j * np.pi * freq * t))
    norm = np.sqrt(np.sum(np.abs(x1) ** 2) * np.sum(np.abs(x2) ** 2)) + 1e-30
    return freq, amp, float(np.abs(amp) / norm)


# --------------------------------------------------------------------------
# combine
# --------------------------------------------------------------------------
def track(m1, m2, guess, t_from, t_to):
    """Per-segment lag, frequency offset, phase and coherence."""
    n_from, n_to = int(t_from * FS), int(t_to * FS)
    # 1. coarse lag and frequency offset at several places
    pts = []
    span = 32 * 16384
    for n0 in np.linspace(n_from, n_to - span, 4).astype(int):
        L, q, f = coarse_lag(m1, m2, int(n0), guess)
        pts.append((n0 + span / 2, L, q, f))
        log(f"  coarse @ {n0 / FS:7.1f} s: lag {L:+d} samples, df {f:+.0f} Hz, quality {q:5.1f}")
    pts = np.array(pts)
    good = pts[pts[:, 2] > 12]
    if len(good) < 2:
        sys.exit("no common signal found for coarse alignment")
    med = np.median(good[:, 1])
    good = good[np.abs(good[:, 1] - med) < 1500]
    slope, icpt = np.polyfit(good[:, 0], good[:, 1], 1)
    log(f"  coarse model: lag = {icpt:+.1f} {slope * 1e6:+.3f} ppm * n   ({len(good)} points)")

    # 2. frequency offset near the best point
    nb = int(good[np.argmax(good[:, 2]), 0])
    fb = float(good[np.argmax(good[:, 2]), 3])
    Lb = int(round(slope * nb + icpt))
    best = max((seg_peak(cplx(m1, nb, SEG), cplx(m2, nb + Lb + j, SEG), fb - 60, fb + 60) + (j,)
                for j in range(-4, 5)), key=lambda r: r[2])
    f0 = best[0]
    log(f"  frequency offset about {f0:+.1f} Hz (coherence {best[2]:.3f}, lag corr {best[3]:+d})")

    # 3. fine tracking per segment
    centres = np.arange(n_from, n_to - SEG, SEG)
    rows = []
    f_prev = f0
    for n0 in centres:
        Lm = slope * (n0 + SEG / 2) + icpt
        Li = int(round(Lm))
        x1 = cplx(m1, int(n0), SEG)
        x2w = cplx(m2, int(n0) + Li - 3, SEG + 6)
        r = [seg_peak(x1, x2w[j:j + SEG], f_prev - 40, f_prev + 40) for j in range(7)]
        mags = np.array([abs(v[1]) for v in r])
        j = int(np.argmax(mags[1:-1])) + 1
        a, b, c = mags[j - 1], mags[j], mags[j + 1]
        d = 0.5 * (a - c) / (a - 2 * b + c + 1e-30)
        freq, amp, coh = r[j]
        rows.append((n0 + SEG / 2, Li - 3 + j + d, freq, np.angle(amp), coh))
        if coh > 0.02:
            f_prev = 0.8 * f_prev + 0.2 * freq
    return np.array(rows)


def smooth_tracks(tr):
    """Lag model (quadratic) and unwrapped phase track from the segment table."""
    n, lag, freq, ph, coh = tr.T
    thr = max(0.01, 0.3 * np.median(coh))
    ok = coh > thr
    if ok.sum() < 10:
        sys.exit("stations are not coherent enough to track")
    w = coh[ok]
    p = np.polyfit(n[ok], lag[ok], 2, w=w)
    res = lag[ok] - np.polyval(p, n[ok])
    keep = np.abs(res) < 0.5
    p = np.polyfit(n[ok][keep], lag[ok][keep], 2, w=w[keep])
    log(f"  lag fit: rms residual {np.std(res[keep]):.3f} samples, "
        f"clock offset {p[1] * 1e6:+.3f} ppm, {keep.sum()}/{len(n)} segments used")
    # unwrap the phase from segment to segment using the measured frequency
    idx = np.flatnonzero(ok)
    un = np.empty(len(idx))
    un[0] = ph[idx[0]]
    for a, b in zip(range(len(idx) - 1), range(1, len(idx))):
        ia, ib = idx[a], idx[b]
        pred = un[a] + 2 * np.pi * 0.5 * (freq[ia] + freq[ib]) * (n[ib] - n[ia]) / FS
        un[b] = ph[ib] + 2 * np.pi * np.round((pred - ph[ib]) / (2 * np.pi))
    return p, n[idx], un


def aligned_block(m2, lagpoly, ph_n, ph_un, n0, nblk, margin=64):
    """Channel 2 resampled onto channel 1's sample grid and phase."""
    lag = np.polyval(lagpoly, n0 + nblk / 2)
    Li = int(np.floor(lag))
    frac = lag - Li
    x = cplx(m2, n0 + Li - margin, nblk + 2 * margin)
    X = np.fft.fft(x)
    f = np.fft.fftfreq(len(x))
    x = np.fft.ifft(X * np.exp(2j * np.pi * f * frac))[margin:margin + nblk]
    n = n0 + np.arange(nblk)
    ph = np.interp(n, ph_n, ph_un)
    # outside the tracked range continue with the edge frequency
    return (x * np.exp(1j * ph)).astype(np.complex64)


def covariances(x1, x2):
    """In-band and out-of-band 2x2 covariances per sub-block (per-bin mean)."""
    k = len(x1) // SUB
    X1 = np.fft.fft(x1[:k * SUB].reshape(k, SUB), axis=1)
    X2 = np.fft.fft(x2[:k * SUB].reshape(k, SUB), axis=1)
    f = np.abs(np.fft.fftfreq(SUB, 1 / FS))
    out = []
    for mask in (f <= IN_HZ, (f >= OUT_LO) & (f <= OUT_HI)):
        a, b = X1[:, mask], X2[:, mask]
        R = np.empty((k, 2, 2), np.complex128)
        R[:, 0, 0] = np.mean(np.abs(a) ** 2, 1)
        R[:, 1, 1] = np.mean(np.abs(b) ** 2, 1)
        R[:, 0, 1] = np.mean(a * np.conj(b), 1)
        R[:, 1, 0] = np.conj(R[:, 0, 1])
        out.append(R)
    return out


def boxcar(R, k):
    if k <= 1:
        return R
    ker = np.ones(k) / k
    flat = R.reshape(len(R), -1)
    sm = np.stack([np.convolve(flat[:, i], ker, mode="same") for i in range(flat.shape[1])], 1)
    return sm.reshape(R.shape)


def weights(Rin, Rout):
    """Max in-band/out-of-band beamformer; distortionless towards the signal."""
    load = 1e-3 * np.trace(Rout, axis1=1, axis2=2).real[:, None, None] * np.eye(2)
    B = Rout + load
    lam, V = np.linalg.eig(np.linalg.solve(B, Rin))
    i = np.argmax(lam.real, axis=1)
    v = V[np.arange(len(V)), :, i]
    a = np.einsum("kij,kj->ki", B, v)                 # signal steering vector
    a = a * np.exp(-1j * np.angle(a[:, :1])) / np.linalg.norm(a, axis=1, keepdims=True)
    w = v / np.conj(np.einsum("ki,ki->k", np.conj(v), a))[:, None]    # w^H a = 1
    return w, lam.real[np.arange(len(V)), i], a


def cmd_combine(args):
    m1, m2 = open_iq(args.ch1), open_iq(args.ch2)
    t1, t2 = start_time(args.ch1, args.t1), start_time(args.ch2, args.t2)
    guess = int(round((t1 - t2) * FS))
    dur = len(m1) / FS
    t_from, t_to = args.t_from, min(args.t_to or dur, dur)
    log(f"ch1 {dur:.1f} s, ch2 {len(m2) / FS:.1f} s, start difference {t1 - t2:+.3f} s")

    tr = track(m1, m2, guess, t_from, t_to)
    lagpoly, ph_n, ph_un = smooth_tracks(tr)
    np.save(args.out + ".track.npy", tr)

    n_from = int(t_from * FS)
    nblk = 1 << 15
    nblocks = (int(t_to * FS) - n_from) // nblk
    total = nblocks * nblk
    tmp = np.memmap(args.out + ".ch2aligned.tmp", np.complex64, "w+", shape=(total,))
    Rin, Rout = [], []
    for b in range(nblocks):
        n0 = n_from + b * nblk
        x1 = cplx(m1, n0, nblk)
        x2 = aligned_block(m2, lagpoly, ph_n, ph_un, n0, nblk)
        tmp[b * nblk:(b + 1) * nblk] = x2
        ri, ro = covariances(x1, x2)
        Rin.append(ri)
        Rout.append(ro)
    Rin, Rout = np.concatenate(Rin), np.concatenate(Rout)
    Rin_s, Rout_s = boxcar(Rin, args.smooth), boxcar(Rout, args.smooth)
    w, lam, a = weights(Rin_s, Rout_s)

    def db(x):
        return 10 * np.log10(np.maximum(x, 1e-12))

    ratio1 = Rin_s[:, 0, 0].real / Rout_s[:, 0, 0].real
    ratio2 = Rin_s[:, 1, 1].real / Rout_s[:, 1, 1].real
    coh_in = np.abs(Rin_s[:, 0, 1]) / np.sqrt(Rin_s[:, 0, 0].real * Rin_s[:, 1, 1].real)
    coh_out = np.abs(Rout_s[:, 0, 1]) / np.sqrt(Rout_s[:, 0, 0].real * Rout_s[:, 1, 1].real)
    t = (n_from + (np.arange(len(lam)) + 0.5) * SUB) / FS
    diag = np.stack([t, db(ratio1 - 1), db(ratio2 - 1), db(lam - 1), coh_in, coh_out,
                     db(Rout_s[:, 0, 0].real), db(Rout_s[:, 1, 1].real)], 1)
    np.save(args.out + ".diag.npy", diag)

    # apply: weights interpolated linearly between sub-block centres
    centres = (np.arange(len(w)) + 0.5) * SUB
    modes = {"gevd": None, "ch1": None, "ch2": None}
    outs = {k: open(f"{args.out}.{k}.cs16", "wb") for k in modes}
    # common output scale: rms about 1500 counts
    rms = {"ch1": np.sqrt(np.mean(Rin[:, 0, 0].real + Rout[:, 0, 0].real) / SUB * 2),
           "ch2": np.sqrt(np.mean(Rin[:, 1, 1].real + Rout[:, 1, 1].real) / SUB * 2)}
    for b in range(nblocks):
        s = slice(b * nblk, (b + 1) * nblk)
        x1 = cplx(m1, n_from + b * nblk, nblk)
        x2 = np.asarray(tmp[s])
        n = np.arange(s.start, s.stop)
        w1 = np.interp(n, centres, w[:, 0].real) + 1j * np.interp(n, centres, w[:, 0].imag)
        w2 = np.interp(n, centres, w[:, 1].real) + 1j * np.interp(n, centres, w[:, 1].imag)
        y = np.conj(w1) * x1 + np.conj(w2) * x2
        if b == 0:
            rms["gevd"] = float(np.sqrt(np.mean(np.abs(y) ** 2))) or 1.0
        for k, v in (("gevd", y), ("ch1", x1), ("ch2", x2)):
            v = v * (1500.0 / max(rms[k], 1e-9))
            o = np.empty(2 * nblk, np.int16)
            o[0::2] = np.clip(np.rint(v.real), -32767, 32767)
            o[1::2] = np.clip(np.rint(v.imag), -32767, 32767)
            outs[k].write(o.tobytes())
    for f in outs.values():
        f.close()
    del tmp
    os.remove(args.out + ".ch2aligned.tmp")

    # summary in 60 s steps
    log("\n   t[s]  SNR ch1  SNR ch2  SNR comb  coh_in  coh_out  noise1  noise2   (dB, medians)")
    for lo in np.arange(t[0], t[-1], 60):
        s = (t >= lo) & (t < lo + 60)
        med = np.median(diag[s], 0)
        log(f" {lo:6.0f}  {med[1]:7.1f}  {med[2]:7.1f}  {med[3]:8.1f}  {med[4]:6.3f}  {med[5]:7.3f}"
            f"  {med[6]:6.1f}  {med[7]:6.1f}")
    log(f"\nwritten: {args.out}.gevd.cs16 / .ch1.cs16 / .ch2.cs16 at {FS} S/s, "
        f"t0 = ch1 start + {t_from:.1f} s")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("decimate", help="raw cu8 (with .json sidecar) -> 300 kS/s cs16")
    d.add_argument("input")
    d.add_argument("output", help="output file, or - for stdout")
    d.set_defaults(func=cmd_decimate)
    c = sub.add_parser("combine", help="align and combine two decimated recordings")
    c.add_argument("ch1")
    c.add_argument("ch2")
    c.add_argument("out", help="output prefix")
    c.add_argument("--t1", help="UTC start of ch1 (default: from sidecar)")
    c.add_argument("--t2", help="UTC start of ch2 (default: from sidecar)")
    c.add_argument("--t-from", type=float, default=0.0, help="start within ch1 [s]")
    c.add_argument("--t-to", type=float, default=None, help="end within ch1 [s]")
    c.add_argument("--smooth", type=int, default=15, help="covariance averaging, sub-blocks of 6.8 ms")
    c.set_defaults(func=cmd_combine)
    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
