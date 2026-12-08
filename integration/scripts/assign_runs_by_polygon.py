#!/usr/bin/env python3
"""Assign each active dog run to the ZIP area (ZCTA) that contains it, using its geometry.

Point-in-polygon matching (proposal section 5, D2): every vertex of the run's outline is
tested against the D4 ZCTA polygons, and the run gets the ZCTA that contains most of its
vertices. Runs whose vertices fall in several ZCTAs are assigned to the majority and listed
with the split in the `note` column. The Parks `zipcode` field is kept for comparison: it is
blank for some runs and for others names a ZIP that does not contain the run.

    python3 assign_runs_by_polygon.py <d2_cleaned.tsv> <d4_zcta.csv> > d2_polygon_zcta.tsv

d2_cleaned.tsv: Member 3's clean_d2 output (16 tab-separated columns, `-` for stdin).
d4_zcta.csv:    raw NYC OTI ZCTA export with a `Geometry` WKT column (d4_zcta.csv).
Output (tab-separated, no header): objectid, zcta, note, listed_zip, name
(zcta is empty when no ZCTA contains the run).
Uses only the standard library.
"""
import csv
import re
import sys
from collections import Counter

RING = re.compile(r"\(([^()]+)\)")


def rings(wkt):
    """All rings of a (MULTI)POLYGON as lists of (x, y). Holes are included."""
    out = []
    for body in RING.findall(wkt):
        pts = []
        for pair in body.split(","):
            x, y = pair.split()
            pts.append((float(x), float(y)))
        out.append(pts)
    return out


def inside(x, y, polygon_rings):
    """Even-odd rule over every ring, so holes and multipolygon parts are handled."""
    hit = False
    for ring in polygon_rings:
        n = len(ring)
        j = n - 1
        for i in range(n):
            xi, yi = ring[i]
            xj, yj = ring[j]
            if (yi > y) != (yj > y) and x < (xj - xi) * (y - yi) / (yj - yi) + xi:
                hit = not hit
            j = i
    return hit


def bbox(polygon_rings):
    xs = [p[0] for r in polygon_rings for p in r]
    ys = [p[1] for r in polygon_rings for p in r]
    return min(xs), min(ys), max(xs), max(ys)


def load_zctas(path):
    csv.field_size_limit(sys.maxsize)
    zctas = []
    with open(path, newline="") as f:
        reader = csv.DictReader(f)
        code_col = next(c for c in reader.fieldnames if c.strip().lower() in ("zip code", "zcta", "zcta5", "modzcta"))
        geom_col = next(c for c in reader.fieldnames if c.strip().lower() in ("geometry", "the_geom"))
        for row in reader:
            rs = rings(row[geom_col])
            if rs:
                zctas.append((row[code_col].strip().zfill(5), bbox(rs), rs))
    return zctas


def locate(x, y, zctas):
    for code, (x0, y0, x1, y1), rs in zctas:
        if x0 <= x <= x1 and y0 <= y <= y1 and inside(x, y, rs):
            return code
    return None


def main():
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    zctas = load_zctas(sys.argv[2])
    src = sys.stdin if sys.argv[1] == "-" else open(sys.argv[1], newline="")
    for line in src:
        f = line.rstrip("\n").split("\t")
        if len(f) < 16 or f[15].strip().upper() != "ACTIVE":
            continue
        objectid, listed, name = f[0], f[9], f[12]
        votes = Counter(locate(x, y, zctas) for r in rings(f[2]) for x, y in r)
        votes.pop(None, None)
        if not votes:
            print(f"{objectid}\t\tNO_ZCTA_CONTAINS_RUN\t{listed}\t{name}")
            continue
        (best, n), total = votes.most_common(1)[0], sum(votes.values())
        note = "ALL_VERTICES" if n == total else "SPLIT " + ",".join(f"{c}:{k}" for c, k in votes.most_common())
        print(f"{objectid}\t{best}\t{note}\t{listed}\t{name}")


if __name__ == "__main__":
    main()
