#!/usr/bin/env bash
# Copy each member's area-level output into our own HDFS area so the integration
# script never reads another user's Hive database.
#
# Usage: integration/scripts/stage_inputs.sh [d1-local-file] [d2-local-file] [acs-local-file]
#   With no arguments, copies directly from teammates' HDFS folders (needs read access).
#   A local file argument (sent by a teammate) is uploaded instead of the HDFS copy.
#   Pass "-" to skip an argument.
set -uo pipefail

BASE=/user/$USER/pawprint
IN=$BASE/inputs
# Override any source with an env var, e.g. D1_SRC=$BASE/d1_dogs/aggregate/by_zip if you ran D1 yourself.
D1_SRC=${D1_SRC:-/user/yy6389_nyu_edu/pawprint/d1_dogs/aggregate/by_zip}   # Member 1 (d1_dog_licensing/README.md)
D2_SRC=${D2_SRC:-/user/akp7948_nyu_edu/nyc_pawprint/output/clean_d2}       # Member 3 (commands.sh in their zip)
ACS_SRC=${ACS_SRC:-/user/kc6369_nyu_edu/acs/joined}                        # Member 2 (d3_acs/README.md)

stage() {  # name, local-file-or-dash, hdfs-src-dir, glob
  local name=$1 file=$2 src=$3 glob=$4 dst=$IN/$1
  hdfs dfs -mkdir -p "$dst"
  if [[ -n $file && $file != - ]]; then
    hdfs dfs -put -f "$file" "$dst/" && echo "OK   $name <- $file" && return
  elif [[ -n $src ]]; then
    hdfs dfs -rm -f -skipTrash "$dst/*" >/dev/null 2>&1
    hdfs dfs -cp "$src/$glob" "$dst/" && echo "OK   $name <- $src/$glob" && return
  fi
  echo "MISS $name: no copy. Ask the owner for the file, then rerun with it as an argument." >&2
}

stage d1_licenses "${1:-}" "$D1_SRC" 'part-*'
# Only part-m-* : the clean_d2 folder also holds rejected-m-* files.
stage d2_dog_runs "${2:-}" "$D2_SRC" 'part-m-*'
stage acs_joined  "${3:-}" "$ACS_SRC" 'part-*'

# ZCTA containing each dog run (point-in-polygon against the D4 boundaries).
# D4_GEOM is the raw OTI ZCTA CSV with its Geometry column (d5_311/data/raw/d4_zcta.csv).
D4_GEOM=${D4_GEOM:-$HOME/d4_zcta.csv}
HERE="$(cd "$(dirname "$0")" && pwd)"
hdfs dfs -mkdir -p "$IN/d2_polygon_zcta"
if [[ -f $D4_GEOM ]] && hdfs dfs -cat "$IN/d2_dog_runs/part-m-*" 2>/dev/null \
     | python3 "$HERE/assign_runs_by_polygon.py" - "$D4_GEOM" > /tmp/d2_polygon_zcta.$$.tsv \
     && [[ -s /tmp/d2_polygon_zcta.$$.tsv ]]; then
  hdfs dfs -put -f /tmp/d2_polygon_zcta.$$.tsv "$IN/d2_polygon_zcta/d2_polygon_zcta.tsv" \
    && echo "OK   d2_polygon_zcta <- $(wc -l < /tmp/d2_polygon_zcta.$$.tsv) runs matched against $D4_GEOM"
else
  echo "MISS d2_polygon_zcta: need $D4_GEOM (set D4_GEOM=...) and staged d2_dog_runs. Runs fall back to the listed zipcode." >&2
fi
rm -f /tmp/d2_polygon_zcta.$$.tsv

echo; hdfs dfs -count "$IN"/*
echo "D5 311 aggregate:"; hdfs dfs -ls "$BASE/d5_311/aggregate/by_zip" || echo "MISS d5: no 311 output found (see d5_311/README.md)" >&2
