STREAM_JAR=$(find /usr/lib -name "hadoop-streaming*.jar" 2>/dev/null | head -1)
echo $STREAM_JAR

ls -l acsdt5y2024-b01003.dat acsdt5y2024-b19013.dat
wc -l acsdt5y2024-b01003.dat acsdt5y2024-b19013.dat
sha256sum acsdt5y2024-b01003.dat acsdt5y2024-b19013.dat
head -5 acsdt5y2024-b01003.dat
head -5 acsdt5y2024-b19013.dat

hdfs dfs -mkdir -p acs/raw
hdfs dfs -put -f acsdt5y2024-b01003.dat acsdt5y2024-b19013.dat acs/raw/
hdfs dfs -ls acs/raw

hdfs dfs -rm -r -f acs/profile/b01003
hadoop jar $STREAM_JAR -files profile_mapper.py,profile_reducer.py -input acs/raw/acsdt5y2024-b01003.dat -output acs/profile/b01003 -mapper "python3 profile_mapper.py" -reducer "python3 profile_reducer.py" -numReduceTasks 1
hdfs dfs -cat acs/profile/b01003/part-*

hdfs dfs -rm -r -f acs/profile/b19013
hadoop jar $STREAM_JAR -files profile_mapper.py,profile_reducer.py -input acs/raw/acsdt5y2024-b19013.dat -output acs/profile/b19013 -mapper "python3 profile_mapper.py" -reducer "python3 profile_reducer.py" -numReduceTasks 1
hdfs dfs -cat acs/profile/b19013/part-*

hdfs dfs -rm -r -f acs/clean/b01003
hadoop jar $STREAM_JAR -files clean_mapper.py -cmdenv TABLE=B01003 -cmdenv MODE=clean -input acs/raw/acsdt5y2024-b01003.dat -output acs/clean/b01003 -mapper "python3 clean_mapper.py" -numReduceTasks 0

hdfs dfs -rm -r -f acs/clean/b19013
hadoop jar $STREAM_JAR -files clean_mapper.py -cmdenv TABLE=B19013 -cmdenv MODE=clean -input acs/raw/acsdt5y2024-b19013.dat -output acs/clean/b19013 -mapper "python3 clean_mapper.py" -numReduceTasks 0

hdfs dfs -rm -r -f acs/rejected/b01003
hadoop jar $STREAM_JAR -files clean_mapper.py -cmdenv TABLE=B01003 -cmdenv MODE=rejected -input acs/raw/acsdt5y2024-b01003.dat -output acs/rejected/b01003 -mapper "python3 clean_mapper.py" -numReduceTasks 0

hdfs dfs -rm -r -f acs/rejected/b19013
hadoop jar $STREAM_JAR -files clean_mapper.py -cmdenv TABLE=B19013 -cmdenv MODE=rejected -input acs/raw/acsdt5y2024-b19013.dat -output acs/rejected/b19013 -mapper "python3 clean_mapper.py" -numReduceTasks 0

hdfs dfs -rm -r -f acs/joined
hadoop jar $STREAM_JAR -files join_mapper.py,join_reducer.py -input acs/clean/b01003 -input acs/clean/b19013 -output acs/joined -mapper "python3 join_mapper.py" -reducer "python3 join_reducer.py" -numReduceTasks 1

hdfs dfs -cat acs/clean/b01003/part-* | wc -l
hdfs dfs -cat acs/clean/b19013/part-* | wc -l
hdfs dfs -cat acs/rejected/b01003/part-* | wc -l
hdfs dfs -cat acs/rejected/b19013/part-* | wc -l
hdfs dfs -cat acs/joined/part-* | wc -l
hdfs dfs -cat acs/joined/part-* | cut -f10 | sort | uniq -c
hdfs dfs -cat acs/clean/b19013/part-* | cut -f6 | tr ',' '\n' | sort | uniq -c

head -11 acsdt5y2024-b01003.dat > snippet_raw_b01003.txt
head -11 acsdt5y2024-b19013.dat > snippet_raw_b19013.txt
hdfs dfs -cat acs/clean/b01003/part-* | head -10 > snippet_clean_b01003.txt
hdfs dfs -cat acs/clean/b19013/part-* | head -10 > snippet_clean_b19013.txt
hdfs dfs -cat acs/joined/part-* | head -10 > snippet_joined.txt
hdfs dfs -cat acs/profile/b01003/part-* > profile_b01003.txt
hdfs dfs -cat acs/profile/b19013/part-* > profile_b19013.txt
hdfs dfs -cat acs/clean/b01003/part-* | cut -f6 | tr ',' '\n' | sort | uniq -c > flags_b01003.txt
hdfs dfs -cat acs/clean/b19013/part-* | cut -f6 | tr ',' '\n' | sort | uniq -c > flags_b19013.txt

tar -czf acs_outputs.tar.gz snippet_raw_b01003.txt snippet_raw_b19013.txt snippet_clean_b01003.txt snippet_clean_b19013.txt snippet_joined.txt profile_b01003.txt profile_b19013.txt flags_b01003.txt flags_b19013.txt
