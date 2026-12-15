/* contrib/pg_cronjobs/pg_cronjobs--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_cronjobs UPDATE TO '1.1'" to load this file. \quit

-- Since 1.1 every job runs as its "username" role in its "database".
-- Jobs without them used to run as the bootstrap superuser in the
-- scheduler's database; keep that for existing rows.
UPDATE pg_cronjobs_jobs
   SET username = (SELECT rolname FROM pg_catalog.pg_roles WHERE oid = 10)
 WHERE username IS NULL OR username = '';
UPDATE pg_cronjobs_jobs
   SET database = current_database()
 WHERE database IS NULL OR database = '';
ALTER TABLE pg_cronjobs_jobs ALTER COLUMN username SET NOT NULL;
ALTER TABLE pg_cronjobs_jobs ALTER COLUMN database SET NOT NULL;

COMMENT ON COLUMN pg_cronjobs_jobs.username IS
'Role the command runs as (needs LOGIN and CONNECT on the database); only superusers can schedule jobs for other roles';

-- A role that has been granted privileges on pg_cronjobs_jobs may only
-- create, change or remove its own jobs; superusers may manage any job.
CREATE FUNCTION pg_cronjobs_check_owner()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
DECLARE
    is_super boolean;
BEGIN
    SELECT rolsuper INTO is_super FROM pg_roles WHERE rolname = current_user;
    IF coalesce(is_super, false) THEN
        IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
        RETURN NEW;
    END IF;
    IF TG_OP IN ('UPDATE', 'DELETE') AND OLD.username IS DISTINCT FROM current_user THEN
        RAISE EXCEPTION 'permission denied for cron job %', OLD.jobid
            USING HINT = 'Only superusers can change or remove jobs of other roles.',
                  ERRCODE = 'insufficient_privilege';
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    IF NEW.username IS DISTINCT FROM current_user THEN
        RAISE EXCEPTION 'only superusers can schedule jobs that run as another role'
            USING DETAIL = format('The job would run as role "%s".', NEW.username),
                  ERRCODE = 'insufficient_privilege';
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER pg_cronjobs_check_owner
BEFORE INSERT OR UPDATE OR DELETE ON pg_cronjobs_jobs
FOR EACH ROW EXECUTE FUNCTION pg_cronjobs_check_owner();
