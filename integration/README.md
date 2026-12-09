# Integration: combined table by NYC area code (Member 4, hpw2708)

[hive/pawprint_combined_by_zip.hql](hive/pawprint_combined_by_zip.hql) joins every member's
area-level output onto the 221 D4 codes and builds the income comparison.

The script never reads another member's Hive database. Each input is copied into our own HDFS
area under `/user/hpw2708_nyu_edu/pawprint/inputs/`, and the script creates tables over those copies.

## Inputs

| Folder | Source | Format |
|---|---|---|
| `inputs/d1_licenses/` | Member 1, `/user/yy6389_nyu_edu/pawprint/d1_dogs/aggregate/by_zip/part-*` | `zip, license_periods, distinct_license_rows, identical_repeat_rows`, one row per D4 code, 2026 extract |
| `inputs/d2_dog_runs/` | Member 3, `/user/akp7948_nyu_edu/nyc_pawprint/output/clean_d2/part-m-*` | 16 tab-separated columns: objectid, ZIP in column 9, status in column 15 |
| `inputs/acs_joined/` | Member 2, `/user/kc6369_nyu_edu/acs/joined/part-*` | `zcta, pop_est, pop_moe, pop_cv, pop_flags, inc_est, inc_moe, inc_cv, inc_flags, match_status` |
| `inputs/d2_polygon_zcta/` | made by `stage_inputs.sh` with [scripts/assign_runs_by_polygon.py](scripts/assign_runs_by_polygon.py) | `objectid, zcta, note, listed_zip, name`: the ZCTA containing each active run |
| `d5_311/aggregate/by_zip/` | Member 4, output of `d5_311/scripts/run_d5_hdfs.sh` | one row per D4 code, also used as the 221-code spine |

Any source path can be overridden with `D1_SRC`, `D2_SRC` or `ACS_SRC`. The polygon step needs the raw D4
CSV with geometry (`d5_311/data/raw/d4_zcta.csv`), by default at `~/d4_zcta.csv` on the cluster (`D4_GEOM=...`). If an input folder is empty, the script still runs and that source counts as 0 everywhere.

## Run on the cluster

```bash
integration/scripts/stage_inputs.sh            # copy from teammates' HDFS folders
# or, with files a teammate sent you (use - to skip one):
integration/scripts/stage_inputs.sh d1_by_zip.tsv clean_d2.tsv acs_joined.tsv
hive -f integration/hive/pawprint_combined_by_zip.hql
```

## Outputs (in `hpw2708_nyu_edu`)

**`pawprint_combined_by_zip`** (ORC, one row per area code):
`zcta, license_periods, active_dog_runs, runs_per_1k_licenses, dog_off_leash_reports,
pop_est, pop_moe, pop_flags, inc_est, inc_moe, inc_cv, inc_flags, inc_quartile,
licenses_per_1k_pop, reports_per_1k_pop, license_quartile, runs_per_1k_quartile, review_flag, acs_status`

- License, run and report counts are `0` when an area has no matched records. ACS columns are NULL
  when the estimate is missing. `acs_status` gives the reason: `OK`, `NO_INCOME`, `NO_POPULATION` or `NO_ACS_ROW`.
- Ratios are NULL when the denominator is 0.
- Dog runs: the count is distinct active `objectid`s. By default (`d2_location=polygon`) each run is
  counted in the ZCTA that contains its outline (point-in-polygon on every vertex, standard-library
  Python). This places all 92 runs. The Parks `zipcode` field is blank for 10 runs, and for 16 others
  it names a ZIP that does not contain the run (e.g. 105th Street Dog Run: listed 10024, located
  in 10025). The script lists those 16. Set `d2_location=listed` to use the `zipcode` field
  first, as a sensitivity check. In that mode a run listing two ZIPs (`10459, 10472`) counts in both.
  Change the value in the CONFIG block: `--hivevar` on the command line does not work, because the
  script's own `set` line overrides it. For example:
  `sed 's/^set hivevar:d2_location=polygon;/set hivevar:d2_location=listed;/' integration/hive/pawprint_combined_by_zip.hql > ~/pawprint_listed.hql`.
  That run overwrites the tables and export, so rerun the normal script afterwards.
  Result (December 2026): 19 review-flag areas in both modes. 15 are the same. Polygon mode
  flags 10011, 10028, 11226 and 11385, and listed mode flags 10023, 10025, 10128 and 11238 instead.
- `inc_quartile` is `ntile(4)` over NYC median household income (1 = lowest), the same as
  `d3_acs/hive/acs_tables.hql`, with `zcta` as tie-breaker. Areas top-coded at 250,001 can fall in either Q3 or Q4.
- `review_flag = 1`: the area is in the top licensing quartile and either has no listed run or is in
  the bottom quartile of runs per 1,000 license periods (proposal §7). Quartiles are computed over
  areas with at least one license period, and ties are broken by `zcta`.

**`pawprint_income_comparison`**: one row per income quartile, plus `NONE` for areas without an
income estimate. It holds counts, pooled ratios, zero-run areas, review-flag areas and high-CV/top-coded counts.

The script prints reconciliation checks (expected: 221 combined rows, 221 ACS rows, 96,019 license
periods, 92 active runs, 3,004 311 reports). It then lists unmatched codes, runs with no valid ZIP and flagged areas.
Finally it exports the combined table as tab-separated text to `pawprint/final/combined_by_zip`
for the map.

## Saved results (`output/`)

Copies of the final run (December 2026, `d2_location=polygon`), for the map and the report:

- `output/pawprint_combined_by_zip.tsv`: the exported combined table with a header row
  (221 areas, columns as above). Missing values are `\N`. Totals: 96,019 license periods,
  92 active runs, 3,004 311 reports, 19 review-flag areas.
- `output/pawprint_income_comparison.tsv`: `pawprint_income_comparison` with a header row.

- `output/pawprint_combined_by_zip.geojson`: the same 221 rows joined to the D4 ZCTA outlines,
  ready for kepler.gl, QGIS, geojson.io or a web map. Each feature carries every column above.
  Numbers are numeric and missing values are `null`. Coordinates are rounded to 6 decimals.

The TSV has no boundaries. The GeoJSON is built from it and the D4 file with the Census geometry
column (`d4_zcta.csv`, the same file `stage_inputs.sh` uses), using the standard library only:

```bash
python3 integration/scripts/build_geojson.py integration/output/pawprint_combined_by_zip.tsv \
    d4_zcta.csv integration/output/pawprint_combined_by_zip.geojson
```

The script stops if any area in the table has no outline.

To recreate the combined file on the cluster:

```bash
hdfs dfs -cat /user/$USER/pawprint/final/combined_by_zip/* > body.tsv
```

Then put the column list above, tab-separated, as the first line.
