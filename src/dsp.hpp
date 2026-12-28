// Demodulator: 8 bit IQ of the RTL2832U -> soft OQPSK symbols (72 kSym/s, RRC 0.5)
#pragma once
#include <algorithm>
#include <cmath>
#include <complex>
#include <cstdint>
#include <functional>
#include <vector>

using cf = std::complex<float>;
constexpr double kPi = 3.14159265358979323846;
constexpr double kSymRate = 72000.0;

// ---------------------------------------------------------------- mixer and decimation
// Moves the signal to 0 Hz and decimates.
class FrontEnd {
public:
    void init(double fsIn, double shiftHz) {
        dec_ = std::max(1, (int)std::floor(fsIn / 215000.0));
        fsOut_ = fsIn / dec_;
        int n = dec_ == 1 ? 1 : dec_ * 16 + 1;
        h_.assign(n, 1.0f);
        if (n > 1) {
            double fc = 75000.0 / fsIn, sum = 0;         // passes +-54 kHz plus Doppler
            for (int i = 0; i < n; i++) {
                double t = i - (n - 1) / 2.0, x = 2.0 * i / (n - 1) - 1;
                double s = t == 0 ? 2 * fc : std::sin(2 * kPi * fc * t) / (kPi * t);
                double w = 0.42 + 0.5 * std::cos(kPi * x) + 0.08 * std::cos(2 * kPi * x);
                h_[i] = (float)(s * w);
                sum += h_[i];
            }
            for (auto &v : h_) v /= (float)sum;
        }
        re_.assign(2 * n, 0); im_.assign(2 * n, 0);
        pos_ = cnt_ = 0;
        step_ = std::polar(1.0, -2 * kPi * shiftHz / fsIn);
        osc_ = 1.0;
        for (int i = 0; i < 256; i++) lut_[i] = ((float)i - 127.4f) / 128.0f;
    }
    double fsOut() const { return fsOut_; }
    double clip() { double c = total_ ? (double)clipped_ / total_ : 0; clipped_ = total_ = 0; return c; }

    void process(const uint8_t *in, size_t bytes, std::vector<cf> &out) {
        const int n = (int)h_.size();
        for (size_t k = 0; k + 1 < bytes; k += 2) {
            const uint8_t a = in[k], b = in[k + 1];
            clipped_ += (a == 0 || a == 255 || b == 0 || b == 255);
            const float x = lut_[a], y = lut_[b], c = (float)osc_.real(), s = (float)osc_.imag();
            osc_ *= step_;
            re_[pos_] = re_[pos_ + n] = x * c - y * s;
            im_[pos_] = im_[pos_ + n] = x * s + y * c;
            if (++pos_ == n) pos_ = 0;
            if (++cnt_ == dec_) {
                cnt_ = 0;
                float i = 0, q = 0;
                const float *hr = h_.data(), *r = &re_[pos_], *m = &im_[pos_];
                for (int t = 0; t < n; t++) { i += hr[t] * r[t]; q += hr[t] * m[t]; }
                out.emplace_back(i, q);
            }
        }
        total_ += bytes / 2;
        osc_ /= std::abs(osc_);
    }
private:
    int dec_ = 1, pos_ = 0, cnt_ = 0;
    double fsOut_ = 0;
    std::vector<float> h_, re_, im_;
    std::complex<double> osc_{1.0}, step_{1.0};
    float lut_[256];
    uint64_t clipped_ = 0, total_ = 0;
};

inline void fft(std::vector<cf> &a) {
    const size_t n = a.size();
    for (size_t i = 1, j = 0; i < n; i++) {
        size_t b = n >> 1;
        for (; j & b; b >>= 1) j ^= b;
        j ^= b;
        if (i < j) std::swap(a[i], a[j]);
    }
    for (size_t len = 2; len <= n; len <<= 1) {
        const std::complex<double> w = std::polar(1.0, -2 * kPi / len);
        std::complex<double> t = 1.0;
        for (size_t k = 0; k < len / 2; k++, t *= w) {
            const cf tw((float)t.real(), (float)t.imag());
            for (size_t i = k; i < n; i += len) {
                const cf u = a[i], v = a[i + len / 2] * tw;
                a[i] = u + v; a[i + len / 2] = u - v;
            }
        }
    }
}

// ---------------------------------------------------------------- OQPSK demodulator
class Demod {
public:
    std::function<void(float, float)> onSymbol;   // I, and Q half a symbol later
    bool locked = false;                          // set by the decoder once frames arrive

    void init(double fs, double maxHz) {
        fs_ = fs; sps_ = fs / kSymRate; maxHz_ = maxHz;
        taps_ = 2 * (int)std::ceil(4 * sps_) + 1;
        bank_.assign((kPhases + 1) * taps_, 0);
        for (int p = 0; p <= kPhases; p++) {
            double sum = 0;
            for (int i = 0; i < taps_; i++) {
                // sample i lies (i - mid) steps from the integer point; wanted is the value at +p/kPhases
                double t = (i - (taps_ - 1) / 2 - (double)p / kPhases) / sps_;
                bank_[p * taps_ + i] = (float)rrc(t);
                sum += bank_[p * taps_ + i];
            }
            for (int i = 0; i < taps_; i++) bank_[p * taps_ + i] /= (float)sum;
        }
        reset();
    }
    void reset() {
        buf_.assign(taps_, cf(0, 0));
        base_ = 0; next_ = taps_; half_ = 0; period_ = sps_;
        theta_ = omega_ = 0; agc_ = 1; level_ = 0.5f; locked = false;
        acq_.clear(); psd_.assign(kFft, 0.0); blocks_ = 0;
        i0_ = q0_ = i1_ = pI_ = pQ_ = 0; m2_ = 1; m4_ = 3;
    }
    double freqHz() const { return omega_ * fs_ / (2 * kPi); }
    // Es/N0 from the 2nd and 4th moment of the samples; 0 dB means no signal
    double snrDb() const {
        const double S = std::sqrt(std::max(0.0, (3 * m2_ * m2_ - m4_) / 2)), N = m2_ - S;
        return S <= 0 || N <= 0 ? 0 : std::max(0.0, 10 * std::log10(S / N));
    }

    void process(const std::vector<cf> &in) {
        for (cf x : in) {
            x *= agc_;
            const float m = std::abs(x);
            agc_ *= 1 + 0.001f * std::max(-20.0f, 1 - m);
            if (!(agc_ < 1e6f)) agc_ = 1e6f;
            if (!locked) acquire(x);
            const float c = std::cos((float)theta_), s = std::sin((float)theta_);
            theta_ += omega_;
            if (theta_ > kPi) theta_ -= 2 * kPi; else if (theta_ < -kPi) theta_ += 2 * kPi;
            buf_.emplace_back(x.real() * c + x.imag() * s, x.imag() * c - x.real() * s);
            while (next_ + taps_ / 2 + 1 < (double)(base_ + (int64_t)buf_.size())) strobe();
        }
        // drop what has been used
        int64_t drop = (int64_t)next_ - taps_ - base_;
        if (drop > 4096) { buf_.erase(buf_.begin(), buf_.begin() + drop); base_ += drop; }
    }
private:
    static constexpr int kPhases = 64, kFft = 4096, kBlocks = 12;

    static double rrc(double t) {
        const double a = 0.5, at = 4 * a * t;
        if (std::fabs(t) < 1e-9) return 1 - a + 4 * a / kPi;
        if (std::fabs(std::fabs(at) - 1) < 1e-6)
            return a / std::sqrt(2.0) * ((1 + 2 / kPi) * std::sin(kPi / (4 * a)) + (1 - 2 / kPi) * std::cos(kPi / (4 * a)));
        return (std::sin(kPi * t * (1 - a)) + at * std::cos(kPi * t * (1 + a))) / (kPi * t * (1 - at * at));
    }

    void strobe() {
        const int64_t at = (int64_t)std::floor(next_);
        const int p = (int)std::lround((next_ - at) * kPhases);
        const float *h = &bank_[p * taps_];
        const cf *b = &buf_[at - base_ - (taps_ - 1) / 2];
        float i = 0, q = 0;
        for (int t = 0; t < taps_; t++) { i += h[t] * b[t].real(); q += h[t] * b[t].imag(); }
        i /= level_; q /= level_;

        const bool rail = half_ == 0;                       // true: I is valid, false: Q is valid
        float te;
        if (rail) { te = (i - pI_) * i1_; pI_ = i; i0_ = i; q0_ = q; }
        else      { te = (q - pQ_) * q0_; pQ_ = q; i1_ = i; }
        te = std::clamp(te, -1.0f, 1.0f);
        float pe = std::clamp(rail ? (i >= 0 ? q : -q) : (q >= 0 ? -i : i), -1.0f, 1.0f);

        theta_ += 0.02 * pe; omega_ += 2.5e-5 * pe;         // carrier loop, follows the Doppler shift
        const double lim = 2 * kPi * maxHz_ / fs_;
        omega_ = std::clamp(omega_, -lim, lim);
        period_ = std::clamp(period_ - (locked ? 1e-5 : 4e-5) * te, sps_ * 0.9985, sps_ * 1.0015);
        next_ += period_ / 2 - (locked ? 0.010 : 0.025) * te;

        const float v = std::fabs(rail ? i : q);
        level_ = std::clamp(level_ * (1 + 0.0005f * std::clamp(v * v - 1, -4.0f, 4.0f)), 1e-3f, 10.0f);
        m2_ += 0.00005 * (v * v - m2_); m4_ += 0.00005 * (v * v * v * v - m4_);
        if (!rail && onSymbol) onSymbol(i0_, q);
        half_ ^= 1;
    }

    // Coarse frequency search: squared OQPSK has lines at 2*f +- symbol rate
    void acquire(cf x) {
        acq_.push_back(x * x);
        if ((int)acq_.size() < kFft) return;
        fft(acq_);
        double all = 1e-12;
        for (auto &v : acq_) all += std::norm(v);
        for (int k = 0; k < kFft; k++) psd_[k] += std::norm(acq_[k]) / all;
        acq_.clear();
        if (++blocks_ < kBlocks) return;
        blocks_ = 0;
        const int d = (int)std::floor(kSymRate * kFft / fs_), max = (int)std::lround(2 * maxHz_ * kFft / fs_);
        auto P = [&](int k) { return psd_[((k % kFft) + kFft) % kFft]; };
        int best = 0; double bp = 0, sum = 0;
        for (int k = -max; k <= max; k++) {
            double v = std::max(P(k + d), P(k + d + 1)) + std::max(P(k - d), P(k - d - 1));
            sum += v;
            if (v > bp) { bp = v; best = k; }
        }
        std::fill(psd_.begin(), psd_.end(), 0.0);
        const double hz = best * fs_ / kFft / 2;
        if (bp > 3 * sum / (2 * max + 1) && std::fabs(hz - freqHz()) > 120) omega_ = 2 * kPi * hz / fs_;
    }

    double fs_ = 0, sps_ = 0, maxHz_ = 0, next_ = 0, period_ = 0, theta_ = 0, omega_ = 0, m2_ = 1, m4_ = 3;
    int taps_ = 0, half_ = 0, blocks_ = 0;
    int64_t base_ = 0;
    std::vector<float> bank_;
    std::vector<cf> buf_, acq_;
    std::vector<double> psd_;
    float agc_ = 1, level_ = 0.5f, i0_ = 0, q0_ = 0, i1_ = 0, pI_ = 0, pQ_ = 0;
};
