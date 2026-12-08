set hive.execution.engine=mr;
set hive.fetch.task.conversion=minimal;
use kc6369_nyu_edu;

create external table acs_zcta (zcta string, pop_est int, pop_moe int, pop_cv double, pop_flags string, inc_est int, inc_moe int, inc_cv double, inc_flags string, match_status string) row format delimited fields terminated by '\t' location '/user/kc6369_nyu_edu/acs/joined/';

select * from acs_zcta limit 5;
select count(*) from acs_zcta;
select count(*) from acs_zcta where inc_est is null;

create external table nyc_zcta (zcta string, arealand string, areawater string) row format serde 'org.apache.hadoop.hive.serde2.OpenCSVSerde' location '/user/kc6369_nyu_edu/acs/nyc_zcta/' tblproperties ("skip.header.line.count"="1");

select count(*) from nyc_zcta;

create table acs_nyc as select a.* from acs_zcta a join nyc_zcta z on a.zcta = z.zcta;

select count(*) from acs_nyc;
select count(*) from acs_nyc where inc_est is null;
select zcta, pop_est, inc_flags from acs_nyc where inc_est is null;

create table acs_nyc_quartile as select zcta, pop_est, inc_est, inc_flags, ntile(4) over (order by inc_est) as inc_quartile from acs_nyc where inc_est is not null;

select inc_quartile, count(*) as areas, min(inc_est) as min_income, max(inc_est) as max_income, sum(case when inc_flags like '%high_cv%' then 1 else 0 end) as high_cv from acs_nyc_quartile group by inc_quartile order by inc_quartile;

insert overwrite directory '/user/kc6369_nyu_edu/acs/nyc_income' row format delimited fields terminated by '\t' select * from acs_nyc;
insert overwrite directory '/user/kc6369_nyu_edu/acs/nyc_quartile' row format delimited fields terminated by '\t' select * from acs_nyc_quartile;
