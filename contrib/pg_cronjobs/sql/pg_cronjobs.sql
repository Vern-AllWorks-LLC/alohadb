CREATE EXTENSION pg_cronjobs;
-- day of week: 0 and 7 are Sunday; every day gets a next run on that weekday
SELECT cron_schedule_named('dow' || d, '0 9 * * ' || d, 'SELECT 1') > 0 AS ok
  FROM generate_series(0, 7) d;
SELECT jobname, next_run IS NOT NULL AS has_next,
       extract(dow FROM next_run) AS dow, extract(hour FROM next_run) AS hour
  FROM cron_job_status() ORDER BY jobname;
SELECT cron_schedule_named('weekdays', '30 8 * * 1-5', 'SELECT 1') > 0 AS ok;
SELECT extract(dow FROM next_run) BETWEEN 1 AND 5 AS weekday
  FROM cron_job_status() WHERE jobname = 'weekdays';
SELECT cron_schedule_named('bad', '0 9 * * 8', 'SELECT 1');
DROP EXTENSION pg_cronjobs;
