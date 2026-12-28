// satpidecode - decodes IQ data of METEOR-M N2-3 / N2-4 (LRPT, 72k OQPSK) to CADU frames and images
// Author: Andreas Horvath, project satpi
#include <getopt.h>
#include <stdarg.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <ctime>

#include "dsp.hpp"
#include "image.hpp"
#include "lrpt.hpp"
#include "units.hpp"

static constexpr const char *kVersion = "2.0.0";
static constexpr double kMaxOffsetHz = 12000;   // search range for Doppler and crystal error
static constexpr double kLostAfter = 10;        // seconds without lock before the signal counts as lost

static std::atomic<bool> g_stop{false};
static void onSignal(int) { g_stop = true; }

struct Options {
    double rate = -1, status = 0;
    bool rotate = false;
    std::string out, input;
};

static void usage() {
    fputs(
        "satpidecode - decode IQ data of METEOR-M N2-3 / N2-4 (LRPT 72k)\n\n"
        "  satpidecode --input pass.cu8 --output-dir images\n"
        "  satpireceive ... --stdout | satpidecode --input - --sample-rate 2.4MHz --output-dir images\n\n"
        "Required\n"
        "  --input FILE       IQ recording (.cu8), or '-' for the stream of satpireceive;\n"
        "                     a finished .cadu file works too, then only the images are built\n"
        "  --output-dir DIR   directory for CADU file, raw images and statistics\n"
        "  --sample-rate F    sample rate of the recording, e.g. 2.4MHz (units Hz, kHz, MHz);\n"
        "                     not needed if FILE.json written by satpireceive exists\n\n"
        "Optional\n"
        "  --rotate           rotate the raw images by 180 degrees (northbound pass)\n"
        "  --status S         print SNR, bit error rate and sync state to stdout every S seconds\n"
        "  --version          print the program version\n"
        "  --help             print this help\n\n"
        "satpirender.py turns the CADU file into finished images.\n\n"
        "Exit code: 0 = image decoded, 2 = no signal decoded, 1 = error\n", stdout);
}

static int fail(const std::string &s) { fprintf(stderr, "Error: %s\n", s.c_str()); return 1; }

// ---------------------------------------------------------------- metadata file of the recording
struct Meta { bool found = false; double rate = 0, freq = 0; time_t start = 0; };

static Meta readMeta(const std::string &path) {
    Meta m;
    FILE *f = fopen(path.c_str(), "r");
    if (!f) return m;
    std::string t; char b[4096];
    for (size_t n; (n = fread(b, 1, sizeof b, f)) > 0 && t.size() < 1000000;) t.append(b, n);
    fclose(f);
    m.found = true;
    auto value = [&](const char *key) -> const char * {
        size_t i = t.find("\"" + std::string(key) + "\"");
        if (i == std::string::npos || (i = t.find(':', i)) == std::string::npos) return "";
        i = t.find_first_not_of(" \t\"", i + 1);
        return i == std::string::npos ? "" : t.c_str() + i;
    };
    m.rate = strtod(value("sample_rate"), nullptr);
    m.freq = strtod(value("frequency_hz"), nullptr);
    struct tm g = {};
    if (sscanf(value("first_chunk_utc"), "%d-%d-%dT%d:%d:%d", &g.tm_year, &g.tm_mon, &g.tm_mday, &g.tm_hour, &g.tm_min, &g.tm_sec) == 6) {
        g.tm_year -= 1900; g.tm_mon -= 1;
        m.start = timegm(&g);
    }
    return m;
}

static std::string format(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static std::string format(const char *fmt, ...) {
    char b[1024]; va_list a; va_start(a, fmt); vsnprintf(b, sizeof b, fmt, a); va_end(a); return b;
}
static std::string utc(time_t t, const char *fmt) {
    char b[64]; struct tm g; gmtime_r(&t, &g); strftime(b, sizeof b, fmt, &g); return b;
}
static std::string clock(double s) { return format("%02d:%02d", (int)s / 60, (int)s % 60); }

// ---------------------------------------------------------------- terminal output (stderr)
class Ui {
public:
    Ui() {
        tty_ = isatty(2);
        color_ = tty_ && !getenv("NO_COLOR");
        const char *l = getenv("LC_ALL"); if (!l || !*l) l = getenv("LC_CTYPE"); if (!l || !*l) l = getenv("LANG");
        std::string s = l ? l : ""; for (char &c : s) c = (char)toupper((unsigned char)c);
        utf_ = s.find("UTF-8") != std::string::npos || s.find("UTF8") != std::string::npos;
    }
    bool tty() const { return tty_; }
    std::string paint(const char *code, const std::string &s) const { return color_ ? "\033[" + std::string(code) + "m" + s + "\033[0m" : s; }
    std::string bold(const std::string &s) const { return paint("1", s); }
    std::string dim(const std::string &s) const { return paint("2", s); }
    std::string green(const std::string &s) const { return paint("32", s); }
    std::string yellow(const std::string &s) const { return paint("33", s); }
    std::string red(const std::string &s) const { return paint("31", s); }
    std::string sym(const char *u, const char *a) const { return utf_ ? u : a; }

    void line(const std::string &s) { clear(); fprintf(stderr, "%s\n", s.c_str()); }
    void field(const char *name, const std::string &v) { line("  " + dim(format("%-9s", name)) + v); }
    void live(const std::string &s) { if (tty_) { fprintf(stderr, "\r\033[K%s", s.c_str()); fflush(stderr); open_ = true; } }
    void clear() { if (open_) { fputs("\r\033[K", stderr); open_ = false; } }

    int width() const { winsize w; return ioctl(2, TIOCGWINSZ, &w) == 0 && w.ws_col ? w.ws_col : 80; }
    std::string bar(double p, int n) const {
        const int k = std::clamp((int)std::lround(p * n), 0, n);
        std::string a, b;
        for (int i = 0; i < k; i++) a += sym("━", "=");
        for (int i = k; i < n; i++) b += sym("━", "-");
        return paint("36", a) + dim(b);
    }
    std::string snr(double db) const {
        const std::string t = format("%4.1f dB", db);
        return db >= 6 ? green(t) : db >= 3 ? yellow(t) : red(t);
    }
    // SNR over the whole recording, one character per time slot
    std::string spark(const std::vector<float> &v, int n) const {
        static const char *u[] = {"▁", "▂", "▃", "▄", "▅", "▆", "▇", "█"};
        static const char *a[] = {".", ".", ":", ":", "+", "+", "#", "#"};
        n = std::min<int>(n, (int)v.size());
        float top = 1; for (float x : v) top = std::max(top, x);
        std::string o;
        for (int i = 0; i < n; i++) {
            const size_t from = v.size() * i / n, to = std::max(from + 1, v.size() * (i + 1) / n);
            float m = 0; for (size_t k = from; k < to; k++) m = std::max(m, v[k]);
            if (m <= 0) { o += dim(sym("·", " ")); continue; }
            const int q = std::clamp((int)(m / top * 7.99f), 0, 7);
            o += m >= 6 ? green(utf_ ? u[q] : a[q]) : m >= 3 ? yellow(utf_ ? u[q] : a[q]) : red(utf_ ? u[q] : a[q]);
        }
        return o;
    }
private:
    bool tty_ = false, color_ = false, utf_ = false, open_ = false;
};

// ---------------------------------------------------------------- images
static const char *channelName(int n) {
    static const char *names[] = {"visible, 0.5-0.7 um", "near infrared, 0.7-1.1 um", "shortwave infrared, 1.6-1.8 um", "infrared, 3.5-4.1 um", "thermal infrared, 10.5-11.5 um", "thermal infrared, 11.5-12.5 um"};
    return n >= 1 && n <= 6 ? names[n - 1] : "unknown";
}

// A visible channel at night holds nothing but a little noise
static bool isDark(const Image &im) {
    size_t hist[256] = {0}, n = 0;
    for (uint8_t v : im.px) if (v) { hist[v]++; n++; }
    size_t s = 0; int v = 255;
    while (v > 0 && (s += hist[v]) < n / 100 + 1) v--;
    return v < 20;
}

static bool writeImages(const Picture &pic, const Options &o, Ui &ui) {
    auto ch = pic.build();
    bool ok = true;
    ui.line("");
    ui.line(ui.bold("  Raw images") + ui.dim("  in " + o.out + "/"));
    for (auto &[a, im] : ch) {
        const int n = a - 63; const bool dark = n <= 3 && isDark(im);
        const std::string name = "msu_mr_ch" + std::to_string(n) + ".png";
        if (o.rotate) im = rotate180(im);
        if (!writePng(o.out + "/" + name, im)) { ui.line(ui.red("Error: cannot write " + o.out + "/" + name)); ok = false; continue; }
        ui.line(format("  %s channel %d  %-31s", (dark ? ui.dim(ui.sym("○", "-")) : ui.green(ui.sym("●", "*"))).c_str(), n, channelName(n)) + name + (dark ? ui.dim("  dark, no daylight") : ""));
    }
    return ok;
}

static bool mkdirs(const std::string &p) {
    for (size_t i = 1; i <= p.size(); i++)
        if (i == p.size() || p[i] == '/') mkdir(p.substr(0, i).c_str(), 0755);
    struct stat s; return stat(p.c_str(), &s) == 0 && S_ISDIR(s.st_mode);
}

int main(int argc, char **argv) {
    Options o;
    enum { INPUT = 1, OUT, RATE, ROTATE, STATUS, VERSION, HELP };
    static const option lo[] = {{"input", 1, 0, INPUT}, {"output-dir", 1, 0, OUT}, {"sample-rate", 1, 0, RATE}, {"rotate", 0, 0, ROTATE}, {"status", 1, 0, STATUS}, {"version", 0, 0, VERSION}, {"help", 0, 0, HELP}, {0, 0, 0, 0}};
    for (int c; (c = getopt_long(argc, argv, "", lo, nullptr)) != -1;) switch (c) {
        case INPUT: o.input = optarg; break;
        case OUT: o.out = optarg; break;
        case RATE: if (!parseFrequency(optarg, o.rate)) return fail(std::string("cannot read sample rate '") + optarg + "'. Examples: 2400000, 2.4MHz, \"2.4 MHz\" (units Hz, kHz, MHz, GHz)"); break;
        case ROTATE: o.rotate = true; break;
        case STATUS: { char *e; o.status = strtod(optarg, &e); if (e == optarg || *e || !(o.status >= 1)) return fail("--status expects a number of seconds, at least 1"); break; }
        case VERSION: printf("satpidecode %s\n", kVersion); return 0;
        case HELP: usage(); return 0;
        default: return 1;
    }
    if (optind < argc) return fail(std::string("unknown argument '") + argv[optind] + "'");
    std::string missing;
    if (o.input.empty()) missing += " --input";
    if (o.out.empty()) missing += " --output-dir";
    if (!missing.empty()) return fail("missing:" + missing + " (see --help)");
    const bool isCadu = o.input.size() > 5 && o.input.substr(o.input.size() - 5) == ".cadu", stream = o.input == "-";
    Meta meta;
    if (!isCadu) {
        if (!stream && access(o.input.c_str(), R_OK) != 0) return fail(o.input + ": " + strerror(errno));
        if (!stream) meta = readMeta(o.input + ".json");
        if (meta.found && meta.rate <= 0) return fail(o.input + ".json contains no sample_rate");
        if (meta.found && o.rate > 0 && meta.rate != o.rate) return fail(format("--sample-rate %.0f contradicts the metadata file (%.0f)", o.rate, meta.rate));
        if (meta.found) o.rate = meta.rate;
        if (o.rate < 0) return fail(stream ? std::string("missing: --sample-rate (always needed with --input -)") : "missing: --sample-rate, because " + o.input + ".json does not exist");
        if (o.rate < 200e3 || o.rate > 3.2e6) return fail("the sample rate must be between 200 kHz and 3.2 MHz");
        if (stream && isatty(0)) return fail("no data: --input - needs the output of satpireceive --stdout");
    }
    if (!mkdirs(o.out)) return fail("cannot create directory " + o.out);

    struct sigaction sa = {}; sa.sa_handler = onSignal;
    sigaction(SIGINT, &sa, nullptr); sigaction(SIGTERM, &sa, nullptr);

    Ui ui;
    Picture pic; LrptDecoder dec;
    dec.onStrip = [&](const Strip &s) { pic.add(s); };
    ui.line(ui.bold(ui.paint("36", "satpidecode")) + ui.dim(format(" %s", kVersion)) + "  METEOR-M LRPT 72k");

    if (isCadu) {                                         // finished frames: only build the images
        FILE *f = fopen(o.input.c_str(), "rb");
        if (!f) return fail(o.input + ": " + strerror(errno));
        ui.field("Input", o.input);
        uint8_t c[1024];
        while (fread(c, 1, 1024, f) == 1024) dec.vcdu(c);
        fclose(f);
        if (pic.empty()) { ui.line("  no image data found"); return 2; }
        return writeImages(pic, o, ui) ? 0 : 1;
    }

    FILE *in = stream ? stdin : fopen(o.input.c_str(), "rb");
    if (!in) return fail(o.input + ": " + strerror(errno));
    double total = 0;                                     // length in seconds, 0 = unknown (stream)
    struct stat st;
    if (!stream && fstat(fileno(in), &st) == 0) total = st.st_size / 2 / o.rate;
    ui.field("Input", stream ? "live stream" : o.input);
    std::string d = format("%.6g MS/s", o.rate / 1e6);
    if (meta.freq > 0) d += format(", %.6g MHz", meta.freq / 1e6);
    if (total > 0) d += ", " + clock(total) + " min";
    if (meta.start) d += ", recorded " + utc(meta.start, "%Y-%m-%d %H:%M:%S UTC");
    ui.field("Signal", d);
    ui.field("Output", o.out + "/");
    ui.line("");

    FrontEnd fe; fe.init(o.rate, 0);
    Demod dem; dem.init(fe.fsOut(), kMaxOffsetHz);
    dem.onSymbol = [&](float i, float q) { dec.symbol(i, q); };
    const std::string caduPath = o.out + "/meteor_m2-x_lrpt.cadu", csvPath = o.out + "/reception.csv";
    FILE *cadu = fopen(caduPath.c_str(), "wb"), *csv = fopen(csvPath.c_str(), "w");
    if (!cadu || !csv) return fail(o.out + " is not writable");
    fputs("utc,second,sync,snr_db,offset_hz,ber,rs_corrections,frames_good,frames_bad,clipping_percent\n", csv);
    bool writeOk = true;
    dec.onCadu = [&](const uint8_t *c) { writeOk &= fwrite(c, 1, 1024, cadu) == 1024; };
    dec.onLock = [&](bool on) { dem.locked = on; };

    const time_t begin = stream ? time(nullptr) : meta.start;
    auto stamp = [&](double s) { return begin ? utc(begin + (time_t)s, "%H:%M:%S UTC") : clock(s); };

    std::vector<uint8_t> raw; std::vector<cf> bb; std::vector<float> snrs;
    uint64_t samples = 0, nextStat = (uint64_t)o.rate, nextLine = nextStat;
    double peak = 0, firstLock = -1, lastLock = -1, synced = 0; bool signal = false;
    const auto t0 = std::chrono::steady_clock::now();
    while (!g_stop) {
        raw.resize(65536); raw.resize(fread(raw.data(), 1, 65536, in)); if (raw.size() < 2) break;
        bb.clear(); fe.process(raw.data(), raw.size(), bb); dem.process(bb);
        samples += raw.size() / 2;
        if (samples < nextStat) continue;
        nextStat += (uint64_t)o.rate;
        const double now = samples / o.rate, clip = 100 * fe.clip(), snr = dem.snrDb(), ber = dec.locked() ? dec.ber : 0.5;
        const bool lk = dec.locked();
        fprintf(csv, "%s,%.0f,%d,%.1f,%.0f,%.4f,%d,%llu,%llu,%.2f\n", begin ? utc(begin + (time_t)now, "%Y-%m-%dT%H:%M:%SZ").c_str() : "", now, lk, snr, dem.freqHz(), ber, lk ? dec.rsFixed : 0, (unsigned long long)dec.good, (unsigned long long)dec.bad, clip);
        fflush(csv); fflush(cadu);
        snrs.push_back(lk ? (float)std::max(0.1, snr) : 0.0f);
        peak = std::max(peak, snr);
        if (lk) {
            synced++; lastLock = now; if (firstLock < 0) firstLock = now;
            if (!signal) { signal = true; ui.line("  " + ui.green(ui.sym("▲", "+")) + " " + stamp(now) + "  signal acquired"); }
        } else if (signal && now - lastLock >= kLostAfter) {
            signal = false; ui.line("  " + ui.yellow(ui.sym("▼", "-")) + " " + stamp(lastLock) + "  signal lost");
        }
        if (o.status > 0 && samples >= nextLine) {        // same wording as SatDump, read by pass_sampler.py
            nextLine += (uint64_t)(o.status * o.rate);
            const char *s = lk ? "SYNCED" : "NOSYNC";
            printf("SNR : %.6fdB, Peak SNR: %.6fdB\nViterbi : %s BER : %.6f, Deframer : %s\n", snr, peak, s, ber, s);
            fflush(stdout);
        }
        if (ui.tty()) {
            const int w = ui.width();
            std::string l = "  ";
            if (total > 0) l += (w >= 100 ? ui.bar(now / total, 20) + " " : "") + format("%3.0f%%  ", 100 * std::min(1.0, now / total));
            l += clock(now) + "  " + (lk ? ui.green(ui.sym("● ", "") + "LOCK  ") : ui.dim(ui.sym("○ ", "") + "search"));
            if (lk) l += "  " + ui.snr(snr) + (w >= 80 ? format("  BER %.3f", ber) : "") + (w >= 100 ? format("  %+5.0f Hz", dem.freqHz()) : "");
            l += format("  %llu frames", (unsigned long long)dec.good);
            if (clip > 1) l += "  " + ui.red("OVERLOAD");
            ui.live(l);
        }
    }
    for (int k = 0; k < 80; k++) dec.symbol(0, 0);        // evaluate the last frame as well
    const double took = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count(), len = samples / o.rate;
    if (signal) ui.line("  " + ui.yellow(ui.sym("▼", "-")) + " " + stamp(lastLock) + (len - lastLock < 2 ? "  end of data" : "  signal lost"));

    writeOk &= fclose(cadu) == 0; fclose(csv);
    if (in != stdin) fclose(in);
    bool err = false;
    if (!writeOk) { ui.line(ui.red("Error: CADU file is incomplete (disk full?)")); err = true; }

    ui.line("");
    if (!dec.good) ui.line("  " + ui.yellow("No signal decoded") + format(" in %s min", clock(len).c_str()));
    else {
        std::vector<float> l; for (float x : snrs) if (x > 0) l.push_back(x);
        std::sort(l.begin(), l.end());
        ui.line(ui.bold("  Result"));
        ui.field("Frames", ui.bold(format("%llu", (unsigned long long)dec.good)) + format(" good, %llu bad (%.1f%%)", (unsigned long long)dec.bad, 100.0 * dec.good / (dec.good + dec.bad)));
        if (firstLock >= 0) ui.field("Signal", stamp(firstLock) + " to " + stamp(lastLock) + ", " + clock(synced) + " min in sync");
        if (!l.empty()) {
            ui.field("SNR", format("median %.1f dB, peak %.1f dB", l[l.size() / 2], l.back()));
            ui.field("", ui.spark(snrs, 60));
        }
        ui.field("Image", format("%zu lines", pic.lines()));
    }
    if (!stream) ui.field("Time", format("%.0f s, %.0fx real time", took, len / std::max(0.001, took)));
    if (!pic.empty() && !writeImages(pic, o, ui)) err = true;
    ui.line("");
    return err ? 1 : pic.empty() ? 2 : 0;
}
