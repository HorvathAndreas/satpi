// satpireceive - reads the RTL-SDR and writes the raw IQ data (cu8, like rtl_sdr)
// Author: Andreas Horvath, project satpi
#include <getopt.h>
#include <rtl-sdr.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <deque>
#include <fcntl.h>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "units.hpp"

static constexpr const char *kVersion = "1.3.0";
using Clock = std::chrono::steady_clock;
static constexpr uint32_t kBlock = 16 * 16384;          // like rtl_sdr
static constexpr size_t kMaxQueue = 128u << 20;         // reserve while the output is stuck (~27 s at 2.4 MS/s)
static std::atomic<bool> g_stop{false};
static void onSignal(int) { g_stop = true; }

static void usage() {
    fputs(
        "satpireceive - record raw IQ data from the RTL-SDR (cu8, same format as rtl_sdr)\n\n"
        "Required\n"
        "  --frequency F      center frequency: 137900000, 137.9MHz or \"137.9 MHz\"\n"
        "                     units Hz, kHz, MHz, GHz (upper or lower case), Hz if there is none\n"
        "  --sample-rate F    sample rate: 2400000, 2.4MHz or \"2.4 MHz\", units as above\n"
        "                     valid: 225001 to 300000 and 900001 to 3200000 Hz\n"
        "  --gain DB          gain, must be a step of the dongle (see --list-gains)\n"
        "  --device SERIAL    serial number of the dongle (see --list)\n"
        "  --output FILE      IQ file; metadata go to FILE.json. Not needed with --stdout\n\n"
        "Optional\n"
        "  --duration S       stop after S seconds, otherwise on Ctrl-C or SIGTERM\n"
        "  --bias-t           switch on the 5 V supply while the program is running\n"
        "  --stdout           write the stream to stdout (as well)\n"
        "  --list             show the connected dongles and their gain steps\n"
        "  --list-gains       show only the valid gains of --device, one per line\n"
        "  --version          print the program version\n"
        "  --help             print this help\n\n"
        "Exit code: 0 = complete, 3 = recording has gaps, 1 = error\n", stdout);
}

static int fail(const std::string &s) { fprintf(stderr, "Error: %s\n", s.c_str()); return 1; }

static int listDevices() {
    const int n = (int)rtlsdr_get_device_count();
    if (!n) return fail("no RTL-SDR found");
    for (int i = 0; i < n; i++) {
        char m[256] = "", p[256] = "", s[256] = "";
        rtlsdr_get_device_usb_strings(i, m, p, s);
        printf("%d: %s %s, SN %s\n", i, m, p, s);
        rtlsdr_dev_t *d = nullptr;
        if (rtlsdr_open(&d, i) < 0) { puts("   (busy or no permission)"); continue; }
        std::vector<int> g(std::max(0, rtlsdr_get_tuner_gains(d, nullptr)));
        if (!g.empty()) rtlsdr_get_tuner_gains(d, g.data());
        printf("   gains (dB):");
        for (int v : g) printf(" %.1f", v / 10.0);
        puts("");
        rtlsdr_close(d);
    }
    return 0;
}

// ISO time in UTC with microseconds, like Python isoformat()
static std::string iso(std::chrono::system_clock::time_point t) {
    const auto us = std::chrono::duration_cast<std::chrono::microseconds>(t.time_since_epoch()).count();
    const time_t sec = (time_t)(us / 1000000); struct tm g; gmtime_r(&sec, &g);
    char a[32], b[48]; strftime(a, sizeof a, "%Y-%m-%dT%H:%M:%S", &g);
    snprintf(b, sizeof b, "%s.%06dZ", a, (int)(us % 1000000));
    return b;
}
static std::string quoted(const std::string &s) {
    std::string o = "\"";
    for (unsigned char c : s) { if (c == '"' || c == '\\') { o += '\\'; o += (char)c; } else if (c < 32) { char b[8]; snprintf(b, sizeof b, "\\u%04x", c); o += b; } else o += (char)c; }
    return o + "\"";
}

static int listGains(const std::string &device) {
    const int i = rtlsdr_get_index_by_serial(device.c_str());
    if (i < 0) return fail("dongle with serial number '" + device + "' not found (see --list)");
    rtlsdr_dev_t *d = nullptr;
    if (rtlsdr_open(&d, (uint32_t)i) < 0) return fail("cannot open the RTL-SDR. Is another program using it?");
    std::vector<int> g(std::max(0, rtlsdr_get_tuner_gains(d, nullptr)));
    if (!g.empty()) rtlsdr_get_tuner_gains(d, g.data());
    rtlsdr_close(d);
    if (g.empty()) return fail("cannot read the gain steps");
    for (int v : g) printf("%.1f\n", v / 10.0);
    return 0;
}

struct Shared {
    std::mutex m; std::condition_variable cv;
    std::deque<std::vector<uint8_t>> q;
    size_t queued = 0, maxQueued = 0; uint64_t dropped = 0, bytes = 0;
    Clock::time_point first, last; std::chrono::system_clock::time_point firstUtc, lastUtc; bool ended = false; int rc = 0;
};

static void onData(unsigned char *d, uint32_t n, void *u) {
    auto *s = (Shared *)u;
    std::lock_guard<std::mutex> l(s->m);
    s->last = Clock::now();
    s->lastUtc = std::chrono::system_clock::now();
    if (!s->bytes) { s->first = s->last; s->firstUtc = s->lastUtc; }
    s->bytes += n;
    if (s->queued + n > kMaxQueue) { s->dropped += n; return; }
    s->q.emplace_back(d, d + n); s->queued += n; s->maxQueued = std::max(s->maxQueued, s->queued);
    s->cv.notify_one();
}

static bool writeAll(int fd, const uint8_t *p, size_t n) {
    while (n) {
        const ssize_t k = write(fd, p, n);
        if (k < 0) { if (errno == EINTR) { if (g_stop) return false; continue; } return false; }
        p += k; n -= (size_t)k;
    }
    return true;
}

int main(int argc, char **argv) {
    double freq = -1, rate = -1, gain = -1, seconds = 0; bool bias = false, tee = false, gainsOnly = false;
    std::string device, out;
    enum { FREQ = 1, RATE, GAIN, DEVICE, OUTPUT, DURATION, BIAS, STDOUT, LIST, GAINS, VERSION, HELP };
    static const option lo[] = {{"frequency", 1, 0, FREQ}, {"sample-rate", 1, 0, RATE}, {"gain", 1, 0, GAIN}, {"device", 1, 0, DEVICE}, {"output", 1, 0, OUTPUT}, {"duration", 1, 0, DURATION}, {"bias-t", 0, 0, BIAS}, {"stdout", 0, 0, STDOUT}, {"list", 0, 0, LIST}, {"list-gains", 0, 0, GAINS}, {"version", 0, 0, VERSION}, {"help", 0, 0, HELP}, {0, 0, 0, 0}};
    auto num = [](const char *s) { char *e; const double v = strtod(s, &e); if (e == s || *e) { fprintf(stderr, "Error: '%s' is not a number\n", s); exit(1); } return v; };
    for (int c; (c = getopt_long(argc, argv, "", lo, nullptr)) != -1;) switch (c) {
        case FREQ: if (!parseFrequency(optarg, freq)) return fail(std::string("cannot read frequency '") + optarg + "'. Examples: 137900000, 137.9MHz, \"137.9 MHz\" (units Hz, kHz, MHz, GHz)"); break;
        case RATE: if (!parseFrequency(optarg, rate)) return fail(std::string("cannot read sample rate '") + optarg + "'. Examples: 2400000, 2.4MHz, \"2.4 MHz\" (units Hz, kHz, MHz, GHz)"); break;
        case GAIN: gain = num(optarg); break;
        case DEVICE: device = optarg; break;
        case OUTPUT: out = optarg; break;
        case DURATION: seconds = num(optarg); if (seconds <= 0) return fail("--duration must be greater than 0"); break;
        case BIAS: bias = true; break;
        case STDOUT: tee = true; break;
        case LIST: return listDevices();
        case GAINS: gainsOnly = true; break;
        case VERSION: printf("satpireceive %s\n", kVersion); return 0;
        case HELP: usage(); return 0;
        default: return 1;
    }
    if (optind < argc) return fail(std::string("unknown argument '") + argv[optind] + "'");
    if (gainsOnly) return device.empty() ? fail("missing: --device (serial number, see --list)") : listGains(device);
    std::string missing;
    if (freq < 0) missing += " --frequency";
    if (rate < 0) missing += " --sample-rate";
    if (gain == -1) missing += " --gain";
    if (device.empty()) missing += " --device";
    if (out.empty() && !tee) missing += " --output";
    if (!missing.empty()) return fail("missing:" + missing + " (see --help)");
    if (freq < 500e3 || freq > 1766e6) {
        char b[200]; snprintf(b, sizeof b, "frequency %.10g Hz is outside of 500 kHz to 1766 MHz.%s", freq, freq < 1e5 ? " Is the unit missing, e.g. MHz?" : "");
        return fail(b);
    }
    if (!((rate >= 225001 && rate <= 300000) || (rate >= 900001 && rate <= 3200000))) {
        char b[32]; snprintf(b, sizeof b, "%.10g", rate);
        return fail(std::string("the dongle does not support a sample rate of ") + b + " Hz. Valid: 225001 to 300000 and 900001 to 3200000 Hz" + (rate < 1e4 ? ". Is the unit missing, e.g. MHz?" : ""));
    }
    if (tee && isatty(1)) return fail("stdout is a terminal, send the raw data to a file or pipe");

    struct sigaction sa = {}; sa.sa_handler = onSignal;
    sigaction(SIGINT, &sa, nullptr); sigaction(SIGTERM, &sa, nullptr);
    signal(SIGPIPE, SIG_IGN);

    const int n = (int)rtlsdr_get_device_count();
    if (n <= 0) return fail("no RTL-SDR found. Is it plugged in, and are the udev rules installed?");
    const int idx = rtlsdr_get_index_by_serial(device.c_str());
    if (idx < 0) return fail("dongle with serial number '" + device + "' not found (see --list)");
    rtlsdr_dev_t *dev = nullptr;
    if (rtlsdr_open(&dev, (uint32_t)idx) < 0) return fail("cannot open the RTL-SDR. Is another program using it?");
    struct Closer { rtlsdr_dev_t *d; bool bias = false; ~Closer() { if (bias) rtlsdr_set_bias_tee(d, 0); rtlsdr_close(d); } } closer{dev};
    if (rtlsdr_set_sample_rate(dev, (uint32_t)rate) < 0) return fail("cannot set the sample rate");
    if (rtlsdr_set_center_freq(dev, (uint32_t)std::lround(freq)) < 0) return fail("cannot set the frequency");
    {
        std::vector<int> g(std::max(0, rtlsdr_get_tuner_gains(dev, nullptr)));
        if (g.empty() || rtlsdr_get_tuner_gains(dev, g.data()) <= 0) return fail("cannot read the gain steps");
        const int want = (int)std::lround(gain * 10);
        if (std::fabs(gain * 10 - want) > 0.01 || std::find(g.begin(), g.end(), want) == g.end()) {
            std::string l; char b[16];
            for (int v : g) { snprintf(b, sizeof b, " %.1f", v / 10.0); l += b; }
            snprintf(b, sizeof b, "%g", gain);
            return fail(std::string("the dongle has no gain step of ") + b + " dB. Valid:" + l);
        }
        if (rtlsdr_set_tuner_gain_mode(dev, 1) < 0 || rtlsdr_set_tuner_gain(dev, want) < 0) return fail("cannot set the gain");
    }
    rtlsdr_set_agc_mode(dev, 0);
    if (bias) { if (rtlsdr_set_bias_tee(dev, 1) < 0) return fail("cannot switch on the bias-T"); closer.bias = true; }
    if (rtlsdr_reset_buffer(dev) < 0) return fail("cannot reset the USB buffer");

    int fd = -1;
    if (!out.empty() && (fd = open(out.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644)) < 0) return fail(out + ": " + strerror(errno));
    fprintf(stderr, "satpireceive: %.4f MHz, %.0f S/s, %.1f dB%s\n", rtlsdr_get_center_freq(dev) / 1e6, (double)rtlsdr_get_sample_rate(dev), gain, bias ? ", bias-T on" : "");
    const double realRate = rtlsdr_get_sample_rate(dev) ? rtlsdr_get_sample_rate(dev) : rate;

    Shared s;
    std::thread th([&] {
        const int r = rtlsdr_read_async(dev, onData, &s, 15, kBlock);
        std::lock_guard<std::mutex> l(s.m); s.ended = true; s.rc = r; s.cv.notify_all();
    });
    const uint64_t limit = seconds > 0 ? (uint64_t)(seconds * rate) * 2 : 0;
    uint64_t written = 0, inFile = 0; std::string error, fileError;
    while (!g_stop && (!limit || written < limit)) {
        std::vector<uint8_t> b;
        {
            std::unique_lock<std::mutex> l(s.m);
            // short waits, so that Ctrl-C works quickly even without data
            const auto until = Clock::now() + std::chrono::seconds(5);
            while (s.q.empty() && !s.ended && !g_stop && Clock::now() < until) s.cv.wait_for(l, std::chrono::milliseconds(200));
            if (g_stop) break;
            if (s.q.empty()) { error = "the RTL-SDR no longer delivers data (USB unplugged?)"; break; }
            b = std::move(s.q.front()); s.q.pop_front(); s.queued -= b.size();
        }
        if (limit) b.resize((size_t)std::min<uint64_t>(b.size(), limit - written));
        if (fd >= 0 && !writeAll(fd, b.data(), b.size())) {
            if (!g_stop) { fileError = strerror(errno); error = out + ": " + strerror(errno); fprintf(stderr, "Error: %s, the file ends here\n", error.c_str()); }
            close(fd); fd = -1;
            if (!tee) break;                             // otherwise at least keep the live stream going
        }
        else if (fd >= 0) inFile += b.size();
        if (tee && !writeAll(1, b.data(), b.size())) {
            tee = false;                                 // the reader of the pipe has stopped
            if (fd < 0) break;
            if (!g_stop) fputs("Note: stdout was closed, recording to the file continues\n", stderr);
        }
        written += b.size();
    }
    {
        // Cancel repeatedly: the first call may come before the read loop has started
        std::unique_lock<std::mutex> l(s.m);
        while (!s.ended) { l.unlock(); rtlsdr_cancel_async(dev); l.lock(); s.cv.wait_for(l, std::chrono::milliseconds(200), [&] { return s.ended; }); }
    }
    th.join();
    if (fd >= 0 && close(fd) < 0 && error.empty()) error = out + ": " + strerror(errno);

    // Anything missing? Compare arrival time and amount (the only way to see USB losses)
    const double span = std::chrono::duration<double>(s.last - s.first).count();
    const double lost = s.bytes ? std::max(0.0, span * realRate - (double)(s.bytes - std::min<uint64_t>(s.bytes, kBlock)) / 2) : 0;
    fprintf(stderr, "satpireceive: %.1f s, %.1f MB written, %.2f s dropped, about %.2f s lost on USB, buffer max %.1f MB\n", written / 2 / rate, written / 1e6, s.dropped / 2 / rate, lost / realRate, s.maxQueued / 1e6);
    if (!out.empty() && s.bytes) {
        const std::string jp = out + ".json";
        FILE *j = fopen(jp.c_str(), "w");
        if (!j) { if (error.empty()) error = jp + ": " + strerror(errno); }
        else {
            fprintf(j, "{\n  \"iq_file\": %s,\n  \"format\": \"cu8\",\n  \"bytes_per_sample\": 2,\n  \"sample_rate\": %.0f,\n  \"frequency_hz\": %.0f,\n  \"gain\": %.1f,\n  \"device\": %s,\n  \"bias_t\": %s,\n  \"receiver\": \"satpireceive\",\n  \"receiver_version\": \"%s\",\n"
                       "  \"size_bytes\": %llu,\n  \"samples\": %llu,\n  \"first_chunk_utc\": \"%s\",\n  \"last_chunk_utc\": \"%s\",\n  \"block_bytes\": %u,\n  \"bytes_not_written_to_file\": %llu,\n  \"samples_missing_estimate\": %.0f,\n  \"write_error\": %s\n}\n",
                    quoted(out).c_str(), rate, freq, gain, quoted(device).c_str(), bias ? "true" : "false", kVersion, (unsigned long long)inFile, (unsigned long long)inFile / 2, iso(s.firstUtc).c_str(), iso(s.lastUtc).c_str(), kBlock,
                    (unsigned long long)s.dropped, lost, fileError.empty() ? "null" : quoted(fileError).c_str());
            if (fclose(j) && error.empty()) error = jp + ": " + strerror(errno);
        }
    }
    if (!error.empty()) return fail(error);
    if (!written) return fail("no data received");
    return s.dropped || lost > 0.05 * realRate ? 3 : 0;
}
