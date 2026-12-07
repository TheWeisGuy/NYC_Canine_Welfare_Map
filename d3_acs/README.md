# D3 - ACS Census data (Member 2, kc6369)

MapReduce profiling and cleaning for the Census data in our project. I used Python with Hadoop Streaming.

## Data

ACS 2020-2024 5-year estimates from the US Census Bureau (table-based summary file):

- `acsdt5y2024-b01003.dat` - total population (18,313,708 bytes)
- `acsdt5y2024-b19013.dat` - median household income (17,917,916 bytes)

Download from: https://www2.census.gov/programs-surveys/acs/summary_file/2024/table-based-SF/data/5YRData/

The data files are not in the repo because of their size.

## Files

- `mapreduce/profile_mapper.py`, `mapreduce/profile_reducer.py` - profiling job
- `mapreduce/clean_mapper.py` - cleaning job (map-only, run with MODE=clean and MODE=rejected)
- `mapreduce/join_mapper.py`, `mapreduce/join_reducer.py` - joins population and income on ZCTA
- `scripts/commands.sh` - all the commands I ran on Dataproc (ingestion, profiling, cleaning, join)

## Output in HDFS

Everything is under `/user/kc6369_nyu_edu/acs/`:

- `raw/` - original files
- `profile/b01003`, `profile/b19013` - profiling results
- `clean/b01003`, `clean/b19013` - cleaned ZCTA rows
- `rejected/b01003`, `rejected/b19013` - rejected rows (both empty)
- `joined/` - final table, one row per ZCTA

Joined table columns (tab-separated, `\N` = NULL):
`zcta, pop_est, pop_moe, pop_cv, pop_flags, inc_est, inc_moe, inc_cv, inc_flags, match_status`

It has 33,772 rows (all US ZCTAs). We still need to filter it to the 221 NYC codes from the D4 reference in Hive.

## Flags

- `est_code_...` / `moe_code_...` - Census special value, replaced with NULL
- `top_coded` / `bottom_coded` - income at 250,001 or 2,499
- `high_cv` - CV = (MOE / 1.645) / estimate above 0.30
- `zero_estimate` - estimate is 0
- `ok` - no issues
