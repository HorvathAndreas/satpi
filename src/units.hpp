// Reads frequencies and sample rates with a unit (like lib/parse_frequency.py)
#pragma once
#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstdlib>
#include <string>

// "137900000", "137.9MHz", "137,9 mhz" -> Hz
static bool parseFrequency(std::string text, double &hz) {
    std::replace(text.begin(), text.end(), ',', '.');    // like parse_frequency.py
    const size_t start = text.find_first_not_of(' ');
    if (start == std::string::npos || !(isdigit((unsigned char)text[start]) || text[start] == '.')) return false;
    char *e;
    const double v = strtod(text.c_str() + start, &e);
    if (e == text.c_str() + start || v > 1e15) return false;
    while (*e == ' ') e++;
    std::string unit(e);
    while (!unit.empty() && unit.back() == ' ') unit.pop_back();
    for (char &c : unit) c = (char)tolower((unsigned char)c);
    double f;
    if (unit.empty() || unit == "hz") f = 1;
    else if (unit == "khz") f = 1e3;
    else if (unit == "mhz") f = 1e6;
    else if (unit == "ghz") f = 1e9;
    else return false;
    hz = (double)std::llround(v * f);
    return true;
}
