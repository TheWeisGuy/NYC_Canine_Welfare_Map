# D2 - NYC Dog Runs (Member 3, akp7948)

MapReduce profiling and cleaning of NYC dog-run data for the NYC Canine Welfare Map project.

## Data

- Source: NYC Open Data - NYC Dog Runs
- Dataset ID: hxx3-bwgv
- Original records: 95
- Original columns: 16

## Processing

Java MapReduce was used for data profiling and cleaning on the NYU Dataproc cluster using Hadoop 3.3.6.

Profiling included borough distribution, operational status, ZIP code completeness, geometry type, and missing attributes.

Records with missing system IDs were rejected. Records with missing or nonstandard ZIP codes were retained and flagged for geographic review.

## Cleaning Results

- Accepted records: 92
- Rejected records: 3
- ZIP_NEEDS_REVIEW flags: 11

## Files

- mapreduce/PawprintMapReduce.java - Profiling and cleaning code for D2 and D4.
- scripts/commands.sh - Data ingestion and MapReduce execution commands.
- results/d2_profile.txt - Profiling results.
- results/d2_rejection_reasons.txt - Rejection summary.
- results/d2_sample.txt - Sample cleaned records.

## HDFS Output

/user/akp7948_nyu_edu/nyc_pawprint/output/clean_d2

## Project Integration

The cleaned dog-run data is used to calculate facility availability by ZCTA and support the geographic analysis of dog-run availability across NYC.