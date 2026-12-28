// LRPT decoder: soft symbols -> CADU (Viterbi, NRZ-M, descrambler, Reed-Solomon) -> MSU-MR image strips
// Tables and packet layout follow meteor_decode by dbdexter-dev (MIT license, see LICENSE).
#pragma once
#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <map>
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

// ---------------------------------------------------------------- image strips (JPEG-like)
struct Strip { int apid; uint64_t timeUs; int x; uint8_t px[8][112]; };

class McuDecoder {
public:
    McuDecoder() {
        for (int x = 0; x < 8; x++) for (int u = 0; u < 8; u++)
            cos_[x][u] = (float)((u ? 1.0 : std::sqrt(0.5)) * std::cos((2 * x + 1) * u * 3.14159265358979323846 / 16) / 2);
        // expand the Huffman table (standard JPEG, luminance AC) to 16 bits
        static const int size[17] = {0, 0, 2, 1, 3, 3, 2, 4, 3, 5, 5, 4, 4, 0, 0, 1, 125};
        int code = 0, idx = 0;
        ac_.assign(65536, {0, 0});
        for (int len = 1; len <= 16; len++, code <<= 1)
            for (int i = 0; i < size[len]; i++, code++, idx++)
                for (int f = 0; f < 1 << (16 - len); f++) ac_[(code << (16 - len)) + f] = {(uint8_t)len, kAc[idx]};
    }
    bool decode(const uint8_t *d, int len, int q, uint8_t out[8][112]) {
        bit_ = 0; end_ = len * 8; d_ = d;
        int dc = 0;
        const int cr = q < 50 ? 5000 / std::max(1, q) : 200 - 2 * q;
        for (int b = 0; b < 14; b++) {
            float F[64] = {0};
            const int c16 = peek16(); int cat, pre;
            if (c16 >> 14 == 0) { cat = 0; pre = 2; }
            else if (c16 >> 13 < 7) { cat = (c16 >> 13) - 1; pre = 3; }
            else { pre = 4; cat = 6; while (cat <= 11 && (c16 >> (16 - pre)) == (1 << pre) - 1) { pre++; cat++; } if (cat > 11) return false; }
            bit_ += pre;
            dc += value(cat);
            F[0] = (float)(dc * quant(0, cr));
            for (int r = 1; r < 64; r++) {
                const auto e = ac_[peek16()];
                if (!e.first) return false;
                bit_ += e.first;
                if (!e.second) break;
                r += e.second >> 4;
                const int v = value(e.second & 15);
                if (r > 63) return false;
                F[kZig[r]] = (float)(v * quant(kZig[r], cr));
            }
            if (bit_ > end_ + 7) return false;
            float t[64];
            for (int y = 0; y < 8; y++) for (int x = 0; x < 8; x++) { float s = 0; for (int u = 0; u < 8; u++) s += cos_[x][u] * F[y * 8 + u]; t[y * 8 + x] = s; }
            for (int x = 0; x < 8; x++) for (int y = 0; y < 8; y++) { float s = 0; for (int v = 0; v < 8; v++) s += cos_[y][v] * t[v * 8 + x]; out[y][b * 8 + x] = (uint8_t)std::clamp((int)std::lround(s + 128), 0, 255); }
        }
        return true;
    }
private:
    int peek16() const { int v = 0; for (int i = 0; i < 3; i++) { int p = (bit_ >> 3) + i; v = v << 8 | (p * 8 < end_ ? d_[p] : 0); } return v >> (8 - (bit_ & 7)) & 0xffff; }
    int value(int cat) { if (!cat) return 0; const int v = peek16() >> (16 - cat); bit_ += cat; return v >> (cat - 1) ? v : v - (1 << cat) + 1; }
    static int quant(int i, int cr) { return std::max(1, (kQuant[i] * cr / 50 + 1) / 2); }
    int bit_ = 0, end_ = 0; const uint8_t *d_ = nullptr;
    float cos_[8][8];
    std::vector<std::pair<uint8_t, uint8_t>> ac_;
    static constexpr uint8_t kQuant[64] = {16,11,10,16,24,40,51,61,12,12,14,19,26,58,60,55,14,13,16,24,40,57,69,56,14,17,22,29,51,87,80,62,18,22,37,56,68,109,103,77,24,35,55,64,81,104,113,92,49,64,78,87,103,121,120,101,72,92,95,98,112,100,103,99};
    static constexpr uint8_t kZig[64] = {0,1,8,16,9,2,3,10,17,24,32,25,18,11,4,5,12,19,26,33,40,48,41,34,27,20,13,6,7,14,21,28,35,42,49,56,57,50,43,36,29,22,15,23,30,37,44,51,58,59,52,45,38,31,39,46,53,60,61,54,47,55,62,63};
    static constexpr uint8_t kAc[162] = {1,2,3,0,4,17,5,18,33,49,65,6,19,81,97,7,34,113,20,50,129,145,161,8,35,66,177,193,21,82,209,240,36,51,98,114,130,9,10,22,23,24,25,26,37,38,39,40,41,42,52,53,54,55,56,57,58,67,68,69,70,71,72,73,74,83,84,85,86,87,88,89,90,99,100,101,102,103,104,105,106,115,116,117,118,119,120,121,122,131,132,133,134,135,136,137,138,146,147,148,149,150,151,152,153,154,162,163,164,165,166,167,168,169,170,178,179,180,181,182,183,184,185,186,194,195,196,197,198,199,200,201,202,210,211,212,213,214,215,216,217,218,225,226,227,228,229,230,231,232,233,234,241,242,243,244,245,246,247,248,249,250};
};

// ---------------------------------------------------------------- frames
class LrptDecoder {
public:
    static constexpr int kFrame = 8192, kEdge = 64;
    std::function<void(const uint8_t *)> onCadu;      // 1024 bytes, descrambled and corrected
    std::function<void(const Strip &)> onStrip;
    std::function<void(bool)> onLock;
    bool locked() const { return locked_ && proven_; }
    uint64_t good = 0, bad = 0, strips = 0;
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

    void vcdu(const uint8_t *c) {                    // also used directly for finished .cadu files
        if ((c[4] >> 6) != 1 || (c[5] & 63) != 5) return;                       // 63 = fill frames
        const int cnt = c[6] << 16 | c[7] << 8 | c[8], hp = (c[12] & 7) << 8 | c[13];
        if (cnt != ((last_ + 1) & 0xffffff) || last_ < 0) sync_ok_ = false;
        last_ = cnt;
        const uint8_t *d = c + 14;
        if (!sync_ok_) { if (hp >= 882) return; pk_.assign(d + hp, d + 882); sync_ok_ = true; }
        else pk_.insert(pk_.end(), d, d + 882);
        size_t p = 0;
        while (pk_.size() - p >= 6) {
            const size_t len = (pk_[p + 4] << 8 | pk_[p + 5]) + 7;
            if (len > 2100) { sync_ok_ = false; pk_.clear(); return; }
            if (pk_.size() - p < len) break;
            packet(&pk_[p], (int)len);
            p += len;
        }
        pk_.erase(pk_.begin(), pk_.begin() + p);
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
            vcdu(c);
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
    void packet(const uint8_t *p, int len) {
        const int apid = (p[0] & 7) << 8 | p[1];
        if (apid < 64 || apid > 69 || len < 21) return;
        const uint64_t t = (uint64_t)(p[6] << 8 | p[7]) * 86400000000ull + ((uint64_t)p[8] << 24 | p[9] << 16 | p[10] << 8 | p[11]) * 1000ull + (p[12] << 8 | p[13]);
        const int mcu = p[14], q = p[19];
        if (!q || mcu % 14 || mcu >= 196) return;
        Strip s; s.apid = apid; s.timeUs = t; s.x = mcu * 8;
        if (!jpg_.decode(p + 20, len - 20, q, s.px)) return;
        strips++;
        if (onStrip) onStrip(s);
    }
    std::vector<int8_t> s_, soft_; std::vector<uint8_t> bits_, pk_;
    int64_t base_ = 0, start_ = 0, notBefore_ = 0; int way_ = 0, miss_ = 0, last_ = -1;
    bool locked_ = false, proven_ = false, sync_ok_ = false;
    int8_t sync_[64]; uint8_t pn_[255];
    conv::Viterbi vit_; ReedSolomon rs_; McuDecoder jpg_;
};
