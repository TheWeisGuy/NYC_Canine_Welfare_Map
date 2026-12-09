#!/usr/bin/env python3
"""Join the combined-by-ZIP table to the D4 ZCTA boundaries and write a GeoJSON for mapping.

usage: python3 build_geojson.py <combined.tsv> <d4_zcta.csv> <out.geojson>

Standard library only. Each feature is one ZCTA outline carrying every column of the combined
table. Numeric columns become numbers, and \\N (Hive NULL) becomes null. Coordinates are rounded
to 6 decimals (about 0.1 m). The script fails if any area in the table has no boundary.
"""
import csv
import json
import re
import sys

INT_COLS = {"license_periods", "active_dog_runs", "dog_off_leash_reports", "pop_est", "pop_moe",
            "inc_est", "inc_moe", "inc_quartile", "license_quartile", "runs_per_1k_quartile",
            "review_flag"}
FLOAT_COLS = {"runs_per_1k_licenses", "inc_cv", "licenses_per_1k_pop", "reports_per_1k_pop"}

PAIR = re.compile(r"(-?\d+(?:\.\d+)?(?:[eE]-?\d+)?)\s+(-?\d+(?:\.\d+)?(?:[eE]-?\d+)?)")


def wkt_to_geojson(wkt):
    """MULTIPOLYGON or POLYGON WKT -> GeoJSON geometry dict."""
    wkt = wkt.strip()
    kind, _, body = wkt.partition("(")
    kind = kind.strip().upper()
    body = "(" + body
    body = PAIR.sub(lambda m: "[%s,%s]" % (round(float(m.group(1)), 6), round(float(m.group(2)), 6)), body)
    coords = json.loads(body.replace("(", "[").replace(")", "]"))
    if kind == "MULTIPOLYGON":
        return {"type": "MultiPolygon", "coordinates": coords}
    if kind == "POLYGON":
        return {"type": "Polygon", "coordinates": coords}
    raise ValueError("unsupported geometry: " + kind)


def convert(col, value):
    if value in ("\\N", "", "NULL"):
        return None
    if col in INT_COLS:
        return int(value)
    if col in FLOAT_COLS:
        return float(value)
    return value


def main():
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    combined_path, d4_path, out_path = sys.argv[1:]

    csv.field_size_limit(10 ** 9)
    shapes = {}
    with open(d4_path, newline="") as f:
        reader = csv.DictReader(f)
        zip_col = next(c for c in reader.fieldnames if c.strip().lower() in ("zip code", "zcta", "zip"))
        geom_col = next(c for c in reader.fieldnames if c.strip().lower() in ("geometry", "the_geom", "wkt"))
        for row in reader:
            shapes[row[zip_col].strip().zfill(5)] = row[geom_col]

    features, missing = [], []
    with open(combined_path, newline="") as f:
        header = f.readline().rstrip("\n").split("\t")
        for line in f:
            values = line.rstrip("\n").split("\t")
            if len(values) != len(header):
                sys.exit("bad row (%d columns): %s" % (len(values), line[:80]))
            props = {c: convert(c, v) for c, v in zip(header, values)}
            wkt = shapes.get(props["zcta"])
            if wkt is None:
                missing.append(props["zcta"])
                continue
            features.append({"type": "Feature", "properties": props, "geometry": wkt_to_geojson(wkt)})

    if missing:
        sys.exit("no boundary for %d areas: %s" % (len(missing), " ".join(missing)))

    with open(out_path, "w") as f:
        json.dump({"type": "FeatureCollection", "features": features}, f, separators=(",", ":"))
    unused = len(set(shapes) - {ft["properties"]["zcta"] for ft in features})
    print("wrote %d features to %s (%d boundaries not in the table)" % (len(features), out_path, unused))


if __name__ == "__main__":
    main()
