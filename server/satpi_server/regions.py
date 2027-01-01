"""Which part of the world is a station in? For the selection on the web site.

Author: Andreas Horvath
"""

from __future__ import annotations


def region(lat: float, lon: float) -> str:
    """Rough borders, enough to sort pictures."""
    if lat < -60:
        return "Antarctica"
    if lat < 30 and (lon < -150 or lon > 160) or lat < 0 and lon > 130 or lat < -10 and lon > 110:
        return "Oceania"
    if lon < -32:
        return "North America" if lat > 12.6 or lat > 7.5 and lon < -77.5 else "South America"
    if lon < -13 and lat > 27:
        return "Europe"                                 # Canary Islands, Madeira, Azores, Iceland
    north_coast = 35.95 if lon < -1 else 37.4 if lon < 11.3 else 33.5
    red_sea = 32.5 + max(0.0, 30 - lat) * 0.617
    if lat < north_coast and lon < (red_sea if lat > 12 else 52):
        return "Africa"
    if lat > 34.5 and lon < (60 if lat > 41 else 27):
        return "Europe"
    return "Asia"
