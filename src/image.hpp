// Builds images: sorts strips by time stamp, writes PNG
#pragma once
#include <png.h>

#include <cstdio>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "lrpt.hpp"

struct Image {
    int w = 0, h = 0, ch = 1;
    std::vector<uint8_t> px;
    Image() = default;
    Image(int w_, int h_, int c) : w(w_), h(h_), ch(c), px((size_t)w_ * h_ * c, 0) {}
};

inline bool writePng(const std::string &path, const Image &im) {
    FILE *f = fopen(path.c_str(), "wb");
    if (!f) return false;
    png_structp p = png_create_write_struct(PNG_LIBPNG_VER_STRING, nullptr, nullptr, nullptr);
    png_infop i = png_create_info_struct(p);
    if (setjmp(png_jmpbuf(p))) { png_destroy_write_struct(&p, &i); fclose(f); return false; }
    png_init_io(p, f);
    png_set_IHDR(p, i, im.w, im.h, 8, im.ch == 3 ? PNG_COLOR_TYPE_RGB : PNG_COLOR_TYPE_GRAY, PNG_INTERLACE_NONE, PNG_COMPRESSION_TYPE_DEFAULT, PNG_FILTER_TYPE_DEFAULT);
    png_write_info(p, i);
    for (int y = 0; y < im.h; y++) png_write_row(p, &im.px[(size_t)y * im.w * im.ch]);
    png_write_end(p, nullptr);
    png_destroy_write_struct(&p, &i);
    return fclose(f) == 0;
}

inline Image rotate180(const Image &a) {
    Image b(a.w, a.h, a.ch);
    const size_t n = (size_t)a.w * a.h;
    for (size_t k = 0; k < n; k++) for (int c = 0; c < a.ch; c++) b.px[(n - 1 - k) * a.ch + c] = a.px[k * a.ch + c];
    return b;
}

class Picture {
public:
    static constexpr int kWidth = 1568;
    static constexpr double kLineUs = 1231070.0;     // time between two blocks of 8 lines
    void add(const Strip &s) {
        auto &row = rows_[s.timeUs][s.apid];
        if (row.empty()) row.assign(kWidth * 8, 0);
        for (int y = 0; y < 8; y++) memcpy(&row[y * kWidth + s.x], s.px[y], 112);
    }
    bool empty() const { return rows_.empty(); }
    size_t lines() const { return rows_.size() * 8; }

    std::map<int, Image> build() const {
        std::map<int, Image> out;
        if (rows_.empty()) return out;
        // leave out bad time stamps: everything far from the median
        std::vector<uint64_t> t;
        for (auto &r : rows_) t.push_back(r.first);
        const uint64_t mid = t[t.size() / 2];
        std::vector<std::pair<int, const std::map<int, std::vector<uint8_t>> *>> at;
        int idx = 0; uint64_t prev = 0; std::set<int> apids;
        for (auto &r : rows_) {
            const uint64_t d = r.first > mid ? r.first - mid : mid - r.first;
            if (d > 1500ull * 1000000) continue;
            if (prev) idx += (int)std::lround((r.first - prev) / kLineUs);
            prev = r.first;
            at.push_back({idx, &r.second});
            for (auto &c : r.second) apids.insert(c.first);
        }
        for (int a : apids) out.emplace(a, Image(kWidth, (idx + 1) * 8, 1));
        for (auto &[line, chans] : at) for (auto &[a, px] : *chans) {
            uint8_t *dst = &out[a].px[(size_t)line * 8 * kWidth];
            for (size_t k = 0; k < px.size(); k++) if (px[k]) dst[k] = px[k];
        }
        return out;
    }

private:
    std::map<uint64_t, std::map<int, std::vector<uint8_t>>> rows_;
};
