-- pg_pipeline regression test.  The background worker is not loaded here:
-- the test claims and finishes tasks itself, as the worker would.

-- A fixed owner name, so the output does not depend on the test user
CREATE ROLE pipe_admin SUPERUSER;
SET ROLE pipe_admin;

CREATE EXTENSION pg_pipeline;
SELECT extversion FROM pg_extension WHERE extname = 'pg_pipeline';

-- Definitions: extract -> transform -> load, plus a failure handler
SELECT pipeline_create('etl', 'Daily ETL') > 0 AS created;
SELECT pipeline_task_add('etl', 'extract',   'sql', 'SELECT 1') > 0 AS added;
SELECT pipeline_task_add('etl', 'transform', 'sql', 'SELECT 2', p_max_retries => 1, p_retry_delay_s => 0) > 0 AS added;
SELECT pipeline_task_add('etl', 'load',      'function', p_task_function => 'now()') > 0 AS added;
SELECT pipeline_task_add('etl', 'alert',     'sql', 'SELECT 3') > 0 AS added;
SELECT pipeline_task_depend('etl', 'transform', 'extract');
SELECT pipeline_task_depend('etl', 'load', 'transform');
SELECT pipeline_task_depend('etl', 'alert', 'transform', 'failure');

-- Checks
\set VERBOSITY terse
SELECT pipeline_task_add('etl', 'bad', 'shell', 'rm -rf /');
SELECT pipeline_task_add('etl', 'bad', 'sql');
SELECT pipeline_task_depend('etl', 'extract', 'load');
SELECT pipeline_task_depend('etl', 'extract', 'extract');
SELECT pipeline_task_depend('etl', 'extract', 'nosuch');
SELECT pipeline_task_depend('etl', 'load', 'extract', 'sometimes');
\set VERBOSITY default

SELECT pipeline_name, task_count FROM pipeline_list();

-- Run 1: everything succeeds
SELECT pipeline_run('etl') AS run1 \gset
SELECT task_name, task_status FROM pipeline_status(:run1);
SELECT run_as, command FROM pipeline_claim_tasks(10);
SELECT pipeline_task_finished(task_run_id, true, '1 row(s)')
FROM pg_pipeline_task_runs WHERE run_id = :run1 AND status = 'running';
SELECT command FROM pipeline_claim_tasks(10);
SELECT pipeline_task_finished(task_run_id, true, 'ok')
FROM pg_pipeline_task_runs WHERE run_id = :run1 AND status = 'running';
SELECT command FROM pipeline_claim_tasks(10);
SELECT pipeline_task_finished(task_run_id, true, 'ok')
FROM pg_pipeline_task_runs WHERE run_id = :run1 AND status = 'running';
SELECT task_name, task_status, attempt, error_message FROM pipeline_status(:run1);
SELECT status, error_message FROM pg_pipeline_runs WHERE run_id = :run1;

-- Run 2: transform fails twice (one retry) -> alert runs, load is skipped
SELECT pipeline_run('etl') AS run2 \gset
SELECT pipeline_task_finished(task_run_id, true, 'ok')
FROM pipeline_claim_tasks(10);
SELECT pipeline_task_finished(task_run_id, false, 'boom 1')
FROM pipeline_claim_tasks(10);
SELECT task_name, task_status, attempt, error_message FROM pipeline_status(:run2)
WHERE task_name = 'transform';
SELECT pipeline_task_finished(task_run_id, false, 'boom 2')
FROM pipeline_claim_tasks(10);
SELECT task_name, task_status FROM pipeline_status(:run2);
SELECT pipeline_task_finished(task_run_id, true, 'alerted')
FROM pipeline_claim_tasks(10);
SELECT task_name, task_status, attempt, error_message FROM pipeline_status(:run2);
SELECT status, error_message FROM pg_pipeline_runs WHERE run_id = :run2;

-- Run 3: cancelled while extract runs
SELECT pipeline_run('etl') AS run3 \gset
SELECT count(*) FROM pipeline_claim_tasks(10);
SELECT pipeline_cancel(:run3);
SELECT pipeline_cancel(:run3);
SELECT pipeline_task_finished(task_run_id, false, NULL)
FROM pg_pipeline_task_runs WHERE run_id = :run3 AND status = 'running';
SELECT task_name, task_status FROM pipeline_status(:run3);
SELECT status FROM pg_pipeline_runs WHERE run_id = :run3;
SELECT count(*) AS claimable FROM pipeline_claim_tasks(10);

-- Crash recovery: a running task is retried or failed
SELECT pipeline_run('etl') AS run4 \gset
SELECT count(*) FROM pipeline_claim_tasks(10);
SELECT pipeline_recover();
SELECT task_name, task_status, error_message FROM pipeline_status(:run4) WHERE task_name = 'extract';

SELECT run_id = :run4 AS latest, status FROM pipeline_history('etl', 1);

-- An empty pipeline completes at once
SELECT pipeline_create('empty') > 0 AS created;
SELECT pipeline_run('empty') AS run5 \gset
SELECT status FROM pg_pipeline_runs WHERE run_id = :run5;

-- Ownership: tasks run as the pipeline's owner; other roles cannot
-- touch it or create pipelines that run as someone else
CREATE ROLE pipe_a;
CREATE ROLE pipe_b;
GRANT ALL ON ALL TABLES IN SCHEMA public TO pipe_a, pipe_b;
GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO pipe_a, pipe_b;
SET ROLE pipe_a;
SELECT pipeline_create('mine') > 0 AS created;
SELECT pipeline_task_add('mine', 't', 'sql', 'SELECT 1') > 0 AS added;
\set VERBOSITY terse
INSERT INTO pg_pipeline_defs (pipeline_name, created_by) VALUES ('sneaky', 'postgres');
SELECT pipeline_task_add('etl', 'sneaky', 'sql', 'SELECT 1');
SELECT pipeline_run('etl');
SELECT pipeline_claim_tasks(10);
SET ROLE pipe_b;
SELECT pipeline_run('mine');
SELECT pipeline_drop('mine');
\set VERBOSITY default
SET ROLE pipe_a;
SELECT pipeline_run('mine') > 0 AS started;
SET ROLE pipe_admin;
SELECT run_as, command FROM pipeline_claim_tasks(10);

-- Drop: refused while a run is active
SELECT pipeline_drop('mine');
UPDATE pg_pipeline_runs SET status = 'failed' WHERE status IN ('pending', 'running');
SELECT pipeline_drop('mine');
SELECT pipeline_drop('etl');
SELECT count(*) FROM pg_pipeline_task_runs;

REVOKE ALL ON ALL TABLES IN SCHEMA public FROM pipe_a, pipe_b;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM pipe_a, pipe_b;
DROP ROLE pipe_a;
DROP ROLE pipe_b;
DROP EXTENSION pg_pipeline;

-- Upgrade from 1.0 keeps definitions
CREATE EXTENSION pg_pipeline VERSION '1.0';
SELECT pipeline_create('old') > 0 AS created;
ALTER EXTENSION pg_pipeline UPDATE;
SELECT pipeline_name, task_count FROM pipeline_list();
DROP EXTENSION pg_pipeline;
RESET ROLE;
DROP ROLE pipe_admin;
