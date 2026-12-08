#!/bin/bash
# NYC Pawprint - Member 3
# D2 Dog Runs and D4 ZCTA
# Run from ~/nyc_pawprint

set -e

# Download source datasets
mkdir -p raw code

# Copy Java source into the working directory
cp "$(dirname "$0")/../mapreduce/PawprintMapReduce.java" code/

curl -fL --retry 3 'https://data.cityofnewyork.us/resource/hxx3-bwgv.csv?$limit=50000' -o raw/d2_dogruns.csv
curl -fL --retry 3 'https://data.cityofnewyork.us/resource/35j5-n34v.csv?$limit=50000' -o raw/d4_zcta.csv

# Create HDFS directories
hdfs dfs -mkdir -p /user/$USER/nyc_pawprint/raw/d2
hdfs dfs -mkdir -p /user/$USER/nyc_pawprint/raw/d4

# Upload raw datasets
hdfs dfs -put -f raw/d2_dogruns.csv /user/$USER/nyc_pawprint/raw/d2/
hdfs dfs -put -f raw/d4_zcta.csv /user/$USER/nyc_pawprint/raw/d4/

# Compile Java MapReduce source
hadoop classpath --glob > code/hadoop_classpath.txt
javac -cp "$(cat code/hadoop_classpath.txt)" -d code/ code/PawprintMapReduce.java

# Build executable JAR
jar -cf code/pawprint.jar -C code/ PawprintMapReduce.class
for f in code/PawprintMapReduce\$*.class; do
  jar -uf code/pawprint.jar -C code/ "$(basename "$f")"
done

# Profile both datasets
hadoop jar code/pawprint.jar PawprintMapReduce profile d2 /user/$USER/nyc_pawprint/raw/d2 /user/$USER/nyc_pawprint/output/profile_d2
hadoop jar code/pawprint.jar PawprintMapReduce profile d4 /user/$USER/nyc_pawprint/raw/d4 /user/$USER/nyc_pawprint/output/profile_d4

# Clean both datasets
hadoop jar code/pawprint.jar PawprintMapReduce clean d2 /user/$USER/nyc_pawprint/raw/d2 /user/$USER/nyc_pawprint/output/clean_d2
hadoop jar code/pawprint.jar PawprintMapReduce clean d4 /user/$USER/nyc_pawprint/raw/d4 /user/$USER/nyc_pawprint/output/clean_d4

# Display profiling results
hdfs dfs -cat /user/$USER/nyc_pawprint/output/profile_d2/part-r-*
hdfs dfs -cat /user/$USER/nyc_pawprint/output/profile_d4/part-r-*

# Verify cleaned outputs
hdfs dfs -ls /user/$USER/nyc_pawprint/output/clean_d2/
hdfs dfs -ls /user/$USER/nyc_pawprint/output/clean_d4/
