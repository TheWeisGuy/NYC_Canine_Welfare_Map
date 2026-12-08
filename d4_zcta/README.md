# D4 - NYC ZIP Code Tabulation Areas (Member 3, akp7948)

MapReduce profiling and cleaning of geographic reference data for the NYC Canine Welfare Map project.

## Data

- Source: NYC Open Data - ZIP Code Tabulation Areas
- Dataset ID: 35j5-n34v
- Original records: 221
- Original columns: 8

## Processing

Java MapReduce was used for data profiling and cleaning on the NYU Dataproc cluster using Hadoop 3.3.6.

Profiling included ZCTA code validation and geometry type distribution. ZCTA codes were preserved as strings to retain leading zeros.

## Cleaning Results

- Accepted records: 221
- Rejected records: 0
- MULTIPOLYGON records: 221

## Files

- results/d4_profile.txt - Profiling results.
- results/d4_sample.txt - Sample cleaned records.

The MapReduce code and shell commands are shared with D2 and are available in:

- ../d2_dog_runs/mapreduce/PawprintMapReduce.java
- ../d2_dog_runs/scripts/commands.sh

## HDFS Output

/user/akp7948_nyu_edu/nyc_pawprint/output/clean_d4

## Project Integration

The ZCTA dataset provides a geographic reference for integrating dog licensing, dog runs, Census data, and 311 complaints.

The original polygon boundaries support geographic matching and map visualization of dog-run availability across NYC.