// LRPT decoder: soft symbols -> CADU (Viterbi, NRZ-M, descrambler, Reed-Solomon)
// Tables and packet layout follow meteor_decode by dbdexter-dev (MIT license, see LICENSE).
#pragma once
#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <vector>

// ---------------------------------------------------------------- convolutional code K=7, r=1/2 (0x79, 0x5B)
namespace conv {
inline int parity(unsigned x) { return __builtin_parity(x); }
// state = 7 bit shift register, newest bit on top
inline int out(int reg) { return parity(reg & 0x79) << 1 | parity(reg & 0x5b); }

class Viterbi {
public:
    // soft: 2*n values (G1, G2), positive = 1. Returns the bit error rate before correction.
    double decode(const int8_t *soft, int n, uint8_t *bits) {
        dec_.assign(n, 0);
        int32_t m[64] = {0}, t[64];
        for (int k = 0; k < n; k++) {
            const int x = soft[2 * k], y = soft[2 * k + 1];
            const int bm[4] = {-x - y, -x + y, x - y, x + y};
            uint64_t d = 0;
            // new state s (6 bits, newest on top); predecessors are (s<<1 & 63) and +1
            for (int s = 0; s < 64; s++) {
                const int p = (s << 1) & 63, in = s >> 5;
                const int a = m[p] + bm[tab_[in << 6 | p]], b = m[p + 1] + bm[tab_[in << 6 | (p + 1)]];
                if (b > a) { t[s] = b; d |= 1ull << s; } else t[s] = a;
            }
            dec_[k] = d;
            const int32_t ref = t[0];
            for (int s = 0; s < 64; s++) m[s] = t[s] - ref;
        }
        int s = (int)(std::max_element(m, m + 64) - m), wrong = 0;
        for (int k = n - 1; k >= 0; k--) {
            const int in = s >> 5, p = ((s << 1) & 63) | (int)(dec_[k] >> s & 1), o = tab_[in << 6 | p];
            bits[k] = (uint8_t)in;
            wrong += ((o >> 1) != (soft[2 * k] > 0)) + ((o & 1) != (soft[2 * k + 1] > 0));
            s = p;
        }
        return wrong / (2.0 * n);
    }
    Viterbi() { for (int r = 0; r < 128; r++) tab_[r] = (uint8_t)out(r); }
private:
    uint8_t tab_[128];
    std::vector<uint64_t> dec_;
};
}  // namespace conv

// ---------------------------------------------------------------- Reed-Solomon (255,223), interleaved by 4
class ReedSolomon {
public:
    ReedSolomon() {
        int x = 1;
        for (int i = 0; i < 255; i++) { exp_[i] = exp_[i + 255] = (uint8_t)x; log_[x] = i; x <<= 1; if (x & 256) x ^= 0x187; }
    }
    // corrects the 1020 bytes after the sync word; number of corrections or -1
    int fix(uint8_t *d) const {
        int total = 0;
        for (int i = 0; i < 4; i++) {
            uint8_t b[255];
            for (int j = 0; j < 255; j++) b[j] = d[4 * j + i];
            const int e = block(b);
            if (e < 0) return -1;
            total += e;
            for (int j = 0; j < 255; j++) d[4 * j + i] = b[j];
        }
        return total;
    }
private:
    uint8_t exp_[510];
    int log_[256] = {0};
    uint8_t mul(uint8_t a, uint8_t b) const { return a && b ? exp_[log_[a] + log_[b]] : 0; }
    uint8_t div(uint8_t a, uint8_t b) const { return a ? exp_[(log_[a] - log_[b] + 255) % 255] : 0; }
    uint8_t beta(int e) const { return exp_[((11 * e) % 255 + 255) % 255]; }   // roots: beta^112..143, beta = alpha^11
    int block(uint8_t *b) const {
        uint8_t S[32]; bool any = false;
        for (int j = 0; j < 32; j++) {
            const uint8_t r = beta(112 + j); uint8_t v = 0;
            for (int i = 0; i < 255; i++) v = mul(v, r) ^ b[i];
            S[j] = v; any |= v != 0;
        }
        if (!any) return 0;
        uint8_t C[33] = {1}, B[33] = {1}, bb = 1;                                // Berlekamp-Massey
        int L = 0, m = 1;
        for (int n = 0; n < 32; n++) {
            uint8_t dl = S[n];
            for (int i = 1; i <= L; i++) dl ^= mul(C[i], S[n - i]);
            if (!dl) { m++; continue; }
            uint8_t T[33]; memcpy(T, C, 33);
            const uint8_t f = div(dl, bb);
            for (int i = 0; i + m < 33; i++) C[i + m] ^= mul(f, B[i]);
            if (2 * L <= n) { L = n + 1 - L; memcpy(B, T, 33); bb = dl; m = 1; } else m++;
        }
        if (L > 16) return -1;
        uint8_t O[32] = {0};
        for (int i = 0; i < 32; i++) for (int j = 0; j <= std::min(i, L); j++) O[i] ^= mul(S[i - j], C[j]);
        int found = 0; int pos[16]; uint8_t val[16];
        for (int e = 0; e < 255; e++) {                                          // error location X = beta^e
            uint8_t v = 0, o = 0, dv = 0;
            for (int i = 0; i <= L; i++) v ^= mul(C[i], beta(-e * i));
            if (v) continue;
            if (found == L) return -1;
            for (int i = 0; i < 32; i++) o ^= mul(O[i], beta(-e * i));
            for (int i = 1; i <= L; i += 2) dv ^= mul(C[i], beta(-e * (i - 1)));
            if (!dv) return -1;
            pos[found] = 254 - e; val[found++] = mul(beta(e * (1 - 112)), div(o, dv));
        }
        if (found != L) return -1;
        for (int i = 0; i < L; i++) b[pos[i]] ^= val[i];
        return L;
    }
};

// ---------------------------------------------------------------- frames
class LrptDecoder {
public:
    static constexpr int kFrame = 8192, kEdge = 64;
    std::function<void(const uint8_t *)> onCadu;      // 1024 bytes, descrambled and corrected
    std::function<void(bool)> onLock;
    bool locked() const { return locked_ && proven_; }
    uint64_t good = 0, bad = 0;
    double ber = 0.5; int rsFixed = 0;

    LrptDecoder() {
        int st = 0xff;
        for (int i = 0; i < 255; i++) { int b = 0; for (int j = 0; j < 8; j++) { int nb = (st >> 7 ^ st >> 5 ^ st >> 3 ^ st) & 1; b = b << 1 | (st & 1); st = st >> 1 | nb << 7; } pn_[i] = (uint8_t)b; }
        int reg = 0, last = 0;
        for (int i = 0; i < 32; i++) { last ^= 0x1acffc1du >> (31 - i) & 1; reg = reg >> 1 | last << 6; int o = conv::out(reg); sync_[2 * i] = o & 2 ? 1 : -1; sync_[2 * i + 1] = o & 1 ? 1 : -1; }
    }

    void symbol(float i, float q) {
        s_.push_back(quant(i)); s_.push_back(quant(q));
        const int64_t have = base_ + (int64_t)s_.size() / 2;
        if (!locked_) {
            // sync word here AND one frame earlier: only then it is no coincidence
            const int64_t at = have - 32 - kFrame;
            if (at < base_ + kEdge + 1 || at < notBefore_) return trim(have - kFrame - 256);
            const Fit now = fit(at + kFrame);
            if (now.score < 0.5f) return;
            const Fit before = fit(at);
            if (before.score < 0.5f || now.score + before.score < 1.2f) return;
            locked_ = true; proven_ = false; start_ = at; way_ = before.way; miss_ = 0;
        }
        while (locked_ && base_ + (int64_t)s_.size() / 2 >= start_ + kFrame + kEdge + 2) frame();
    }

private:
    struct Fit { int way; float score; };
    static int8_t quant(float v) { return (int8_t)std::clamp((int)std::lround(v * 70), -127, 127); }
    int8_t at(int64_t half) const { return s_[half - 2 * base_]; }
    // OQPSK leaves open which rail leads and the sign of Q: four ways
    void pair(int64_t sym, int way, int8_t *o) const {
        const int64_t k = 2 * sym;
        if (way & 1) { o[0] = at(k - 1); o[1] = at(k); } else { o[0] = at(k); o[1] = at(k + 1); }
        if (way & 2) o[1] = (int8_t)-o[1];
    }
    Fit fit(int64_t sym) const {
        Fit best{0, 0};
        for (int lead = 0; lead < 2; lead++) {
            int c1 = 0, c2 = 0, mag = 0;
            for (int k = 7; k < 32; k++) {           // the first symbols depend on the frame before
                int8_t o[2]; pair(sym + k, lead, o);
                c1 += o[0] * sync_[2 * k]; c2 += o[1] * sync_[2 * k + 1]; mag += std::abs(o[0]) + std::abs(o[1]);
            }
            if (!mag) continue;
            const float p = (float)std::abs(c1 + c2) / mag, m = (float)std::abs(c1 - c2) / mag;
            if (p > best.score) best = {lead, p};
            if (m > best.score) best = {lead | 2, m};
        }
        return best;
    }
    bool attempt(int64_t start, int way, uint8_t *c, double &ber) {
        const int n = kFrame + 2 * kEdge;
        soft_.resize(2 * n); bits_.resize(n);
        for (int k = 0; k < n; k++) pair(start - kEdge + k, way, &soft_[2 * k]);
        ber = vit_.decode(soft_.data(), n, bits_.data());
        memset(c, 0, 1024);
        for (int k = 0; k < kFrame; k++) c[k >> 3] |= (bits_[kEdge + k] ^ bits_[kEdge + k - 1]) << (7 - (k & 7));   // NRZ-M
        for (int i = 0; i < 1020; i++) c[4 + i] ^= pn_[i % 255];
        const int e = rs_.fix(c + 4);
        if (e >= 0) rsFixed = e;
        return e >= 0;
    }
    void frame() {
        const Fit next = fit(start_ + kFrame);
        uint8_t c[1024]; double b;
        bool ok = attempt(start_, way_, c, b);
        ber = b;
        if (!ok && next.score > 0.5f && next.way != way_) { ok = attempt(start_, next.way, c, b); if (ok) ber = b; }
        if (ok) {
            if (!proven_) { proven_ = true; if (onLock) onLock(true); }
            miss_ = 0; good++;
            c[0] = 0x1a; c[1] = 0xcf; c[2] = 0xfc; c[3] = 0x1d;
            if (onCadu) onCadu(c);
        } else {
            if (proven_) bad++;
            if (!proven_ || ++miss_ > 4) { if (proven_ && onLock) onLock(false); locked_ = proven_ = false; notBefore_ = start_ + 1; return; }
        }
        start_ += kFrame;
        if (next.score > 0.5f) way_ = next.way;
        trim(start_ - kEdge - 2);
    }
    void trim(int64_t keepFrom) {
        const int64_t d = keepFrom - base_;
        if (d > 16384) { s_.erase(s_.begin(), s_.begin() + 2 * d); base_ += d; }
    }
    std::vector<int8_t> s_, soft_; std::vector<uint8_t> bits_;
    int64_t base_ = 0, start_ = 0, notBefore_ = 0; int way_ = 0, miss_ = 0;
    bool locked_ = false, proven_ = false;
    int8_t sync_[64]; uint8_t pn_[255];
    conv::Viterbi vit_; ReedSolomon rs_;
};
