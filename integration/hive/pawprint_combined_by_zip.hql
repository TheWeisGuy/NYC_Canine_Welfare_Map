-- NYC Pawprint final integration (Member 4, hpw2708).
--
-- Builds one row per NYC area code (221 D4 codes) combining
--   D1 dog licenses (Member 1), D2 dog runs (Member 3),
--   D3 ACS population + median household income (Member 2),
--   D5 311 Dog Off Leash reports (Member 4),
-- then the income-quartile comparison from proposal section 7.
--
-- Every input is read from a copy in our own HDFS area (see
-- integration/scripts/stage_inputs.sh), so no access to teammates'
-- Hive databases is needed.
--
-- Run:  hive -f integration/hive/pawprint_combined_by_zip.hql

set hive.execution.engine=mr;
set hive.fetch.task.conversion=minimal;
-- Map joins make Hive tar the hash tables, which fails on the NYU cluster:
-- "group id '...' is too big ( > 2097151 )". Use regular shuffle joins instead.
set hive.auto.convert.join=false;

-- ============================== CONFIG ==============================
set hivevar:out_db=hpw2708_nyu_edu;
set hivevar:base=/user/hpw2708_nyu_edu/pawprint;
-- D1: copy of Member 1's d1_dogs/aggregate/by_zip/part-* files (2026 extract)
set hivevar:d1_dir=${hivevar:base}/inputs/d1_licenses;
-- D2: copy of Member 3's clean_d2/part-m-* files (16 tab-separated columns)
set hivevar:d2_dir=${hivevar:base}/inputs/d2_dog_runs;
-- D2 boundary matches from integration/scripts/assign_runs_by_polygon.py
set hivevar:d2_polygon_dir=${hivevar:base}/inputs/d2_polygon_zcta;
-- Where a run is counted: polygon = the ZCTA containing its outline, falling back
-- to the Parks zipcode field. listed = the zipcode field, falling back to polygon.
set hivevar:d2_location=polygon;
-- D3: copy of Member 2's acs/joined/part-* files
set hivevar:acs_dir=${hivevar:base}/inputs/acs_joined;
-- D5: our own 311 aggregate, one row per D4 code (also used as the 221-code spine)
set hivevar:d5_dir=${hivevar:base}/d5_311/aggregate/by_zip;
-- Tab-separated export used by the map
set hivevar:export_dir=${hivevar:base}/final/combined_by_zip;
-- ====================================================================

use ${hivevar:out_db};

-- 0. Input tables over the staged files

drop table if exists pawprint_d1_licenses_by_zip;
-- Member 1's AggregateJob output (d1_dog_licensing/hive/d1_dog_licensing_tables.hql)
create external table pawprint_d1_licenses_by_zip (
  zip string,
  license_periods bigint,
  distinct_license_rows bigint,
  identical_repeat_rows bigint
)
row format delimited fields terminated by '\t'
location '${hivevar:d1_dir}';

-- Member 3's cleaned D2 output (PawprintMapReduce clean d2). Columns follow the
-- NYC Parks dog-run CSV (hxx3-bwgv) header.
drop table if exists pawprint_d2_dog_runs;
create external table pawprint_d2_dog_runs (
  objectid string, system string, the_geom string,
  gispropnum string, department string, parentid string, communityboard string,
  councildistrict string, precinct string,
  zipcode string, borough string, dogareatype string, name string,
  seating string, surface string, status string
)
row format delimited fields terminated by '\t'
location '${hivevar:d2_dir}';

-- ZCTA containing each active run's outline (empty when none does)
drop table if exists pawprint_d2_polygon_zcta;
create external table pawprint_d2_polygon_zcta (
  objectid string, zcta string, note string, listed_zip string, name string
)
row format delimited fields terminated by '\t'
location '${hivevar:d2_polygon_dir}';

-- Member 2's joined ACS output (all US ZCTAs, filtered to NYC below)
drop table if exists pawprint_acs_zcta;
create external table pawprint_acs_zcta (
  zcta string, pop_est int, pop_moe int, pop_cv double, pop_flags string,
  inc_est int, inc_moe int, inc_cv double, inc_flags string, match_status string
)
row format delimited fields terminated by '\t'
location '${hivevar:acs_dir}';

drop table if exists pawprint_d5_by_zip;
create external table pawprint_d5_by_zip (
  zip string, dog_off_leash_reports bigint, closed_reports bigint,
  other_status_reports bigint, first_report_date date, last_report_date date,
  boroughs string
)
row format delimited fields terminated by '\t'
location '${hivevar:d5_dir}';

-- 1. Per-source ZIP summaries. Codes become 5-character strings.

drop table if exists pp_d1_by_zip;
create table pp_d1_by_zip as
select lpad(trim(zip), 5, '0') as zcta,
       sum(license_periods) as license_periods
from pawprint_d1_licenses_by_zip
where zip is not null and trim(zip) <> ''
group by lpad(trim(zip), 5, '0');

-- Area(s) each active run is counted in (see d2_location in CONFIG).
-- A listed zipcode naming several ZIPs ("10459, 10472") counts in each of them.
-- Runs with neither a boundary match nor a valid zipcode are listed below, not assigned.
drop table if exists pp_d2_run_zcta;
create table pp_d2_run_zcta as
select distinct j.objectid, trim(tok) as zcta, j.source
from (
  select d.objectid,
         case when '${hivevar:d2_location}' = 'polygon' and coalesce(p.zcta, '') <> '' then p.zcta
              when d.zipcode rlike '[0-9]{5}' then d.zipcode
              else p.zcta end as zips,
         case when '${hivevar:d2_location}' = 'polygon' and coalesce(p.zcta, '') <> '' then 'POLYGON'
              when d.zipcode rlike '[0-9]{5}' then 'LISTED_ZIP'
              else 'POLYGON' end as source
  from pawprint_d2_dog_runs d
  left join pawprint_d2_polygon_zcta p on p.objectid = d.objectid
  where upper(trim(d.status)) = 'ACTIVE'
) j
lateral view explode(split(j.zips, ',')) t as tok
where trim(tok) rlike '^[0-9]{5}$';

-- Distinct active run objects per area (proposal section 7, "Facility supply").
drop table if exists pp_d2_by_zip;
create table pp_d2_by_zip as
select zcta, count(distinct objectid) as active_dog_runs
from pp_d2_run_zcta
group by zcta;

-- 2. Combined table: one row per spine code.
--    Licenses, runs and reports are 0 when a code has no matched records.
--    ACS columns stay NULL when the estimate is missing (see acs_status).
--    inc_quartile: ntile(4) over NYC median household income (1 = lowest),
--    as in d3_acs/hive/acs_tables.hql, with zcta as tie-breaker.
--    Review rule (proposal section 7): top licensing quartile AND
--    (no listed run OR bottom quartile of runs per 1,000 license periods).
--    Quartiles are computed over areas with license_periods > 0. Ties are
--    broken by zcta so the result is deterministic.

drop table if exists pawprint_combined_by_zip;
create table pawprint_combined_by_zip stored as orc as
with spine as (
  select distinct lpad(trim(zip), 5, '0') as zcta from pawprint_d5_by_zip
),
d5 as (
  select lpad(trim(zip), 5, '0') as zcta, dog_off_leash_reports from pawprint_d5_by_zip
),
acs as (
  select a.* from pawprint_acs_zcta a join spine s on s.zcta = a.zcta
),
acs_q as (
  select zcta, ntile(4) over (order by inc_est, zcta) as inc_quartile
  from acs
  where inc_est is not null
),
base as (
  select s.zcta,
         coalesce(l.license_periods, 0) as license_periods,
         coalesce(r.active_dog_runs, 0) as active_dog_runs,
         coalesce(c.dog_off_leash_reports, 0) as dog_off_leash_reports,
         a.pop_est, a.pop_moe, a.pop_flags,
         a.inc_est, a.inc_moe, a.inc_cv, a.inc_flags,
         q.inc_quartile,
         case when a.zcta is null then 'NO_ACS_ROW'
              when a.pop_est is null or a.pop_est = 0 then 'NO_POPULATION'
              when a.inc_est is null then 'NO_INCOME'
              else 'OK' end as acs_status
  from spine s
  left join pp_d1_by_zip l on l.zcta = s.zcta
  left join pp_d2_by_zip r on r.zcta = s.zcta
  left join d5 c on c.zcta = s.zcta
  left join acs a on a.zcta = s.zcta
  left join acs_q q on q.zcta = s.zcta
),
ranked as (
  select zcta,
         ntile(4) over (order by license_periods, zcta) as license_quartile,
         ntile(4) over (order by 1000.0 * active_dog_runs / license_periods, zcta) as runs_per_1k_quartile
  from base
  where license_periods > 0
)
select b.zcta,
       b.license_periods,
       b.active_dog_runs,
       case when b.license_periods > 0
            then round(1000.0 * b.active_dog_runs / b.license_periods, 3) end as runs_per_1k_licenses,
       b.dog_off_leash_reports,
       b.pop_est, b.pop_moe, b.pop_flags,
       b.inc_est, b.inc_moe, b.inc_cv, b.inc_flags,
       b.inc_quartile,
       case when b.pop_est > 0
            then round(1000.0 * b.license_periods / b.pop_est, 2) end as licenses_per_1k_pop,
       case when b.pop_est > 0
            then round(1000.0 * b.dog_off_leash_reports / b.pop_est, 3) end as reports_per_1k_pop,
       k.license_quartile,
       k.runs_per_1k_quartile,
       case when k.license_quartile = 4
             and (b.active_dog_runs = 0 or k.runs_per_1k_quartile = 1)
            then 1 else 0 end as review_flag,
       b.acs_status
from base b
left join ranked k on k.zcta = b.zcta;

-- 3. Income comparison: one row per ACS income quartile (1 = lowest),
--    plus 'NONE' for areas without an income estimate.
--    Ratios are pooled (sum / sum). mean_area_runs_per_1k averages area ratios.

drop table if exists pawprint_income_comparison;
create table pawprint_income_comparison as
select coalesce(cast(inc_quartile as string), 'NONE') as inc_quartile,
       count(*) as areas,
       min(inc_est) as min_income,
       max(inc_est) as max_income,
       sum(pop_est) as population,
       sum(license_periods) as license_periods,
       sum(active_dog_runs) as active_dog_runs,
       sum(case when active_dog_runs = 0 then 1 else 0 end) as zero_run_areas,
       round(1000.0 * sum(active_dog_runs) / sum(license_periods), 3) as runs_per_1k_licenses,
       round(avg(runs_per_1k_licenses), 3) as mean_area_runs_per_1k,
       round(1000.0 * sum(license_periods) / sum(pop_est), 2) as licenses_per_1k_pop,
       sum(dog_off_leash_reports) as dog_off_leash_reports,
       round(1000.0 * sum(dog_off_leash_reports) / sum(pop_est), 3) as reports_per_1k_pop,
       sum(review_flag) as review_flag_areas,
       sum(case when inc_flags like '%high_cv%' then 1 else 0 end) as high_cv_areas,
       sum(case when inc_flags like '%top_coded%' then 1 else 0 end) as top_coded_areas
from pawprint_combined_by_zip
group by coalesce(cast(inc_quartile as string), 'NONE');

select * from pawprint_income_comparison order by inc_quartile;

-- 4. Coverage and reconciliation checks.
--    Expect combined_rows = 221, d5_reports_matched = 3004, acs_nyc_rows = 221,
--    d1_license_periods_matched = 96019 (Member 1's README),
--    d2_active_runs = 92 (Member 3's valid records), d2_runs_unplaced = 0 when the
--    boundary matches are staged.
--    *_total minus *_matched = records whose code is not in the spine.
--    d2 runs listing two ZIPs count once in d2_active_runs but in both areas.
--    d2_polygon_differs_from_listed = runs whose listed zipcode does not name the
--    ZCTA that contains them.

select 'combined_rows' as check_name, count(*) as n from pawprint_combined_by_zip
union all select 'acs_nyc_rows', count(*) from pawprint_combined_by_zip where acs_status <> 'NO_ACS_ROW'
union all select 'd1_license_periods_total', sum(license_periods) from pp_d1_by_zip
union all select 'd1_license_periods_matched', sum(license_periods) from pawprint_combined_by_zip
union all select 'd2_active_runs', count(distinct objectid) from pawprint_d2_dog_runs
          where upper(trim(status)) = 'ACTIVE'
union all select 'd2_active_runs_no_valid_zip', count(distinct objectid) from pawprint_d2_dog_runs
          where upper(trim(status)) = 'ACTIVE' and not (coalesce(zipcode, '') rlike '[0-9]{5}')
union all select 'd2_runs_placed_by_polygon', count(distinct objectid) from pp_d2_run_zcta where source = 'POLYGON'
union all select 'd2_runs_placed_by_listed_zip', count(distinct objectid) from pp_d2_run_zcta where source = 'LISTED_ZIP'
union all select 'd2_runs_unplaced', count(distinct d.objectid) from pawprint_d2_dog_runs d
          left join pp_d2_run_zcta r on r.objectid = d.objectid
          where upper(trim(d.status)) = 'ACTIVE' and r.objectid is null
union all select 'd2_polygon_differs_from_listed', count(*) from pawprint_d2_polygon_zcta
          where coalesce(zcta, '') <> '' and listed_zip rlike '[0-9]{5}' and not (listed_zip like concat('%', zcta, '%'))
union all select 'd2_run_area_pairs_total', sum(active_dog_runs) from pp_d2_by_zip
union all select 'd2_run_area_pairs_matched', sum(active_dog_runs) from pawprint_combined_by_zip
union all select 'd5_reports_matched', sum(dog_off_leash_reports) from pawprint_combined_by_zip
union all select 'areas_no_income', count(*) from pawprint_combined_by_zip where inc_quartile is null
union all select 'review_flag_areas', sum(review_flag) from pawprint_combined_by_zip;

-- Codes in D1/D2 that are not in the spine (unmatched, excluded from the combined table).
select 'D1' as source, l.zcta, l.license_periods as n
from pp_d1_by_zip l left join (select distinct lpad(trim(zip), 5, '0') as zcta from pawprint_d5_by_zip) s
  on s.zcta = l.zcta
where s.zcta is null
union all
select 'D2' as source, r.zcta, r.active_dog_runs as n
from pp_d2_by_zip r left join (select distinct lpad(trim(zip), 5, '0') as zcta from pawprint_d5_by_zip) s
  on s.zcta = r.zcta
where s.zcta is null;

-- Active runs not counted in any area (no boundary match and no valid zipcode).
select d.objectid, d.system, d.name, d.borough, d.zipcode
from pawprint_d2_dog_runs d
left join pp_d2_run_zcta r on r.objectid = d.objectid
where upper(trim(d.status)) = 'ACTIVE' and r.objectid is null;

-- Runs whose listed zipcode is not the ZCTA that contains them.
select objectid, name, listed_zip, zcta as polygon_zcta, note
from pawprint_d2_polygon_zcta
where coalesce(zcta, '') <> '' and listed_zip rlike '[0-9]{5}' and not (listed_zip like concat('%', zcta, '%'))
order by objectid;

-- Areas flagged for facility review.
select zcta, license_periods, active_dog_runs, runs_per_1k_licenses, inc_est, inc_quartile,
       dog_off_leash_reports, acs_status
from pawprint_combined_by_zip
where review_flag = 1
order by license_periods desc;

-- 5. Export for the map (tab-separated because the ACS flag columns contain commas. NULL = \N).
insert overwrite directory '${hivevar:export_dir}'
row format delimited fields terminated by '\t'
select * from pawprint_combined_by_zip order by zcta;
