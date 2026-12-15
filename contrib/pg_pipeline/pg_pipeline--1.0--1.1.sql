/* contrib/pg_pipeline/pg_pipeline--1.0--1.1.sql */

\echo Use "ALTER EXTENSION pg_pipeline UPDATE TO '1.1'" to load this file. \quit

-- ---------------------------------------------------------------------
-- Checks
-- ---------------------------------------------------------------------
ALTER TABLE pg_pipeline_tasks
    ADD CONSTRAINT pg_pipeline_tasks_type_check
        CHECK (task_type IN ('sql', 'function', 'python')),
    ADD CONSTRAINT pg_pipeline_tasks_body_check
        CHECK ((task_type = 'sql' AND task_sql IS NOT NULL)
            OR (task_type = 'function' AND task_function IS NOT NULL)
            OR (task_type = 'python' AND task_script IS NOT NULL)),
    ADD CONSTRAINT pg_pipeline_tasks_retry_check
        CHECK (max_retries >= 0 AND retry_delay_s >= 0),
    ADD CONSTRAINT pg_pipeline_tasks_timeout_check
        CHECK (timeout_s IS NULL OR timeout_s > 0);

ALTER TABLE pg_pipeline_task_deps
    ADD CONSTRAINT pg_pipeline_task_deps_type_check
        CHECK (dep_type IN ('success', 'failure', 'any')),
    ADD CONSTRAINT pg_pipeline_task_deps_self_check
        CHECK (task_id <> depends_on_task_id);

-- When a failed task may be retried, and which process runs it
ALTER TABLE pg_pipeline_task_runs
    ADD COLUMN next_attempt_at timestamptz,
    ADD COLUMN worker_pid      int;

-- Deleting a pipeline removes its runs too
ALTER TABLE pg_pipeline_runs
    DROP CONSTRAINT pg_pipeline_runs_pipeline_id_fkey,
    ADD CONSTRAINT pg_pipeline_runs_pipeline_id_fkey
        FOREIGN KEY (pipeline_id) REFERENCES pg_pipeline_defs ON DELETE CASCADE;
ALTER TABLE pg_pipeline_task_runs
    DROP CONSTRAINT pg_pipeline_task_runs_task_id_fkey,
    ADD CONSTRAINT pg_pipeline_task_runs_task_id_fkey
        FOREIGN KEY (task_id) REFERENCES pg_pipeline_tasks ON DELETE CASCADE;

CREATE INDEX pg_pipeline_task_runs_ready_idx
    ON pg_pipeline_task_runs (status, next_attempt_at)
    WHERE status IN ('ready', 'running');

-- ---------------------------------------------------------------------
-- Ownership: tasks run as the role that created the pipeline
-- (pg_pipeline_defs.created_by).  Roles other than superusers may only
-- create, change, run or remove their own pipelines.
-- ---------------------------------------------------------------------
CREATE FUNCTION pg_pipeline_check_owner()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
DECLARE
    is_super boolean;
    old_owner text;
    new_owner text;
BEGIN
    SELECT rolsuper INTO is_super FROM pg_roles WHERE rolname = current_user;
    IF coalesce(is_super, false) THEN
        IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
        RETURN NEW;
    END IF;

    IF TG_TABLE_NAME = 'pg_pipeline_defs' THEN
        IF TG_OP <> 'INSERT' THEN old_owner := OLD.created_by; END IF;
        IF TG_OP <> 'DELETE' THEN new_owner := NEW.created_by; END IF;
    ELSIF TG_TABLE_NAME IN ('pg_pipeline_tasks', 'pg_pipeline_runs') THEN
        IF TG_OP <> 'INSERT' THEN
            SELECT created_by INTO old_owner FROM public.pg_pipeline_defs
            WHERE pipeline_id = OLD.pipeline_id;
        END IF;
        IF TG_OP <> 'DELETE' THEN
            SELECT created_by INTO new_owner FROM public.pg_pipeline_defs
            WHERE pipeline_id = NEW.pipeline_id;
        END IF;
    ELSIF TG_TABLE_NAME = 'pg_pipeline_task_deps' THEN
        IF TG_OP <> 'INSERT' THEN
            SELECT d.created_by INTO old_owner
            FROM public.pg_pipeline_tasks t JOIN public.pg_pipeline_defs d USING (pipeline_id)
            WHERE t.task_id = OLD.task_id;
        END IF;
        IF TG_OP <> 'DELETE' THEN
            SELECT d.created_by INTO new_owner
            FROM public.pg_pipeline_tasks t JOIN public.pg_pipeline_defs d USING (pipeline_id)
            WHERE t.task_id = NEW.task_id;
        END IF;
    ELSE                                    -- pg_pipeline_task_runs
        IF TG_OP <> 'INSERT' THEN
            SELECT d.created_by INTO old_owner
            FROM public.pg_pipeline_runs r JOIN public.pg_pipeline_defs d USING (pipeline_id)
            WHERE r.run_id = OLD.run_id;
        END IF;
        IF TG_OP <> 'DELETE' THEN
            SELECT d.created_by INTO new_owner
            FROM public.pg_pipeline_runs r JOIN public.pg_pipeline_defs d USING (pipeline_id)
            WHERE r.run_id = NEW.run_id;
        END IF;
    END IF;

    IF TG_OP <> 'INSERT' AND old_owner IS DISTINCT FROM current_user THEN
        RAISE EXCEPTION 'permission denied for a pipeline of role "%"', old_owner
            USING HINT = 'Only superusers can change or run pipelines of other roles.',
                  ERRCODE = 'insufficient_privilege';
    END IF;
    IF TG_OP <> 'DELETE' AND new_owner IS DISTINCT FROM current_user THEN
        IF TG_TABLE_NAME = 'pg_pipeline_defs' THEN
            RAISE EXCEPTION 'only superusers can create pipelines that run as another role'
                USING DETAIL = format('The pipeline would run as role "%s".', new_owner),
                      ERRCODE = 'insufficient_privilege';
        END IF;
        RAISE EXCEPTION 'permission denied for a pipeline of role "%"', new_owner
            USING HINT = 'Only superusers can change or run pipelines of other roles.',
                  ERRCODE = 'insufficient_privilege';
    END IF;
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER pg_pipeline_check_owner
BEFORE INSERT OR UPDATE OR DELETE ON pg_pipeline_defs
FOR EACH ROW EXECUTE FUNCTION pg_pipeline_check_owner();
CREATE TRIGGER pg_pipeline_check_owner
BEFORE INSERT OR UPDATE OR DELETE ON pg_pipeline_tasks
FOR EACH ROW EXECUTE FUNCTION pg_pipeline_check_owner();
CREATE TRIGGER pg_pipeline_check_owner
BEFORE INSERT OR UPDATE OR DELETE ON pg_pipeline_task_deps
FOR EACH ROW EXECUTE FUNCTION pg_pipeline_check_owner();
CREATE TRIGGER pg_pipeline_check_owner
BEFORE INSERT OR UPDATE OR DELETE ON pg_pipeline_runs
FOR EACH ROW EXECUTE FUNCTION pg_pipeline_check_owner();
CREATE TRIGGER pg_pipeline_check_owner
BEFORE INSERT OR UPDATE OR DELETE ON pg_pipeline_task_runs
FOR EACH ROW EXECUTE FUNCTION pg_pipeline_check_owner();

-- ---------------------------------------------------------------------
-- Definitions
-- ---------------------------------------------------------------------

-- Dependencies must not form a cycle (a cycle would never run)
CREATE OR REPLACE FUNCTION pipeline_task_depend(
    p_pipeline_name     text,
    p_task_name         text,
    p_depends_on_name   text,
    p_dep_type          text DEFAULT 'success'
)
RETURNS void
LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    v_pipeline_id        bigint;
    v_task_id            bigint;
    v_depends_on_task_id bigint;
BEGIN
    SELECT pipeline_id INTO v_pipeline_id
    FROM   pg_pipeline_defs WHERE pipeline_name = p_pipeline_name;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'pipeline_task_depend: pipeline "%" not found', p_pipeline_name;
    END IF;
    SELECT task_id INTO v_task_id
    FROM   pg_pipeline_tasks
    WHERE  pipeline_id = v_pipeline_id AND task_name = p_task_name;
    SELECT task_id INTO v_depends_on_task_id
    FROM   pg_pipeline_tasks
    WHERE  pipeline_id = v_pipeline_id AND task_name = p_depends_on_name;
    IF v_task_id IS NULL OR v_depends_on_task_id IS NULL THEN
        RAISE EXCEPTION 'pipeline_task_depend: task not found in pipeline "%"',
                        p_pipeline_name;
    END IF;

    -- Would v_depends_on_task_id (transitively) depend on v_task_id?
    IF v_task_id = v_depends_on_task_id OR EXISTS (
        WITH RECURSIVE up(task_id) AS (
            SELECT depends_on_task_id FROM pg_pipeline_task_deps
            WHERE  task_id = v_depends_on_task_id
            UNION
            SELECT d.depends_on_task_id FROM pg_pipeline_task_deps d
            JOIN   up ON d.task_id = up.task_id
        )
        SELECT 1 FROM up WHERE task_id = v_task_id)
    THEN
        RAISE EXCEPTION 'pipeline_task_depend: "%" depending on "%" would create a cycle',
                        p_task_name, p_depends_on_name;
    END IF;

    INSERT INTO pg_pipeline_task_deps (task_id, depends_on_task_id, dep_type)
    VALUES (v_task_id, v_depends_on_task_id, p_dep_type)
    ON CONFLICT (task_id, depends_on_task_id)
    DO UPDATE SET dep_type = EXCLUDED.dep_type;
END;
$$;

CREATE FUNCTION pipeline_drop(p_pipeline_name text)
RETURNS void
LANGUAGE plpgsql VOLATILE STRICT
AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_pipeline_runs r JOIN pg_pipeline_defs d USING (pipeline_id)
               WHERE d.pipeline_name = p_pipeline_name AND r.status IN ('pending', 'running')) THEN
        RAISE EXCEPTION 'pipeline_drop: pipeline "%" has an active run', p_pipeline_name
            USING HINT = 'Cancel it first with pipeline_cancel().';
    END IF;
    DELETE FROM pg_pipeline_defs WHERE pipeline_name = p_pipeline_name;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'pipeline_drop: pipeline "%" not found', p_pipeline_name;
    END IF;
END;
$$;

-- ---------------------------------------------------------------------
-- Execution state.  The background worker claims ready tasks with
-- pipeline_claim_tasks(), runs each as the pipeline's owner and reports
-- with pipeline_task_finished().  pipeline_settle() moves a run forward:
-- it makes tasks ready, skips tasks whose dependencies can no longer be
-- met, and completes the run.
-- ---------------------------------------------------------------------
CREATE FUNCTION pipeline_settle(p_run_id bigint)
RETURNS void
LANGUAGE plpgsql VOLATILE STRICT
AS $$
DECLARE
    changed  int;
    skipped  int;
    v_status text;
BEGIN
    SELECT status INTO v_status FROM pg_pipeline_runs WHERE run_id = p_run_id FOR UPDATE;
    IF v_status IS NULL OR v_status IN ('succeeded', 'failed', 'cancelled') THEN
        RETURN;
    END IF;

    LOOP
        changed := pipeline_advance_ready(p_run_id);

        -- A dependency that finished the wrong way can never be met
        UPDATE pg_pipeline_task_runs tr
        SET    status = 'skipped', completed_at = now(),
               error_message = 'a dependency did not finish as required'
        WHERE  tr.run_id = p_run_id
          AND  tr.status = 'pending'
          AND  EXISTS (
                   SELECT 1
                   FROM   pg_pipeline_task_deps d
                   JOIN   pg_pipeline_task_runs dep
                          ON dep.run_id = p_run_id AND dep.task_id = d.depends_on_task_id
                   WHERE  d.task_id = tr.task_id
                     AND  dep.status IN ('succeeded', 'failed', 'skipped', 'cancelled')
                     AND  NOT ((d.dep_type = 'success' AND dep.status = 'succeeded')
                            OR (d.dep_type = 'failure' AND dep.status = 'failed')
                            OR (d.dep_type = 'any' AND dep.status IN ('succeeded', 'failed'))));
        GET DIAGNOSTICS skipped = ROW_COUNT;
        changed := changed + skipped;
        EXIT WHEN changed = 0;
    END LOOP;

    IF NOT EXISTS (SELECT 1 FROM pg_pipeline_task_runs
                   WHERE run_id = p_run_id AND status IN ('pending', 'ready', 'running')) THEN
        UPDATE pg_pipeline_runs
        SET    status = CASE WHEN EXISTS (SELECT 1 FROM pg_pipeline_task_runs
                                          WHERE run_id = p_run_id AND status = 'failed')
                             THEN 'failed' ELSE 'succeeded' END,
               started_at = coalesce(started_at, now()),
               completed_at = now(),
               error_message = (SELECT string_agg(t.task_name || ': ' || tr.error_message, '; '
                                                  ORDER BY tr.task_run_id)
                                FROM pg_pipeline_task_runs tr
                                JOIN pg_pipeline_tasks t USING (task_id)
                                WHERE tr.run_id = p_run_id AND tr.status = 'failed')
        WHERE  run_id = p_run_id;
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION pipeline_run(p_pipeline_name text)
RETURNS bigint
LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    v_pipeline_id bigint;
    v_run_id      bigint;
BEGIN
    SELECT pipeline_id INTO v_pipeline_id
    FROM   pg_pipeline_defs
    WHERE  pipeline_name = p_pipeline_name AND enabled = true;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'pipeline_run: pipeline "%" not found or disabled',
                        p_pipeline_name;
    END IF;

    INSERT INTO pg_pipeline_runs (pipeline_id, status)
    VALUES (v_pipeline_id, 'pending')
    RETURNING run_id INTO v_run_id;

    INSERT INTO pg_pipeline_task_runs (run_id, task_id, status)
    SELECT v_run_id, task_id, 'pending'
    FROM   pg_pipeline_tasks
    WHERE  pipeline_id = v_pipeline_id;

    PERFORM pipeline_settle(v_run_id);
    RETURN v_run_id;
END;
$$;

-- Cancelling stops running tasks (the worker terminates them)
CREATE OR REPLACE FUNCTION pipeline_cancel(p_run_id bigint)
RETURNS void
LANGUAGE plpgsql VOLATILE STRICT
AS $$
BEGIN
    UPDATE pg_pipeline_runs
    SET    status = 'cancelled', completed_at = now()
    WHERE  run_id = p_run_id AND status IN ('pending', 'running');
    IF NOT FOUND THEN
        RAISE EXCEPTION 'pipeline_cancel: run % is not active', p_run_id;
    END IF;
    UPDATE pg_pipeline_task_runs
    SET    status = 'skipped', completed_at = now()
    WHERE  run_id = p_run_id AND status IN ('pending', 'ready');
END;
$$;

-- Worker: claim up to p_limit ready tasks and mark them running
CREATE FUNCTION pipeline_claim_tasks(p_limit int)
RETURNS TABLE(task_run_id bigint, run_id bigint, run_as text,
              command text, timeout_s int)
LANGUAGE plpgsql VOLATILE STRICT
AS $$
#variable_conflict use_column
BEGIN
    RETURN QUERY
    WITH c AS (
        SELECT tr.task_run_id
        FROM   pg_pipeline_task_runs tr
        JOIN   pg_pipeline_runs r ON r.run_id = tr.run_id
        WHERE  tr.status = 'ready'
          AND  r.status IN ('pending', 'running')
          AND  (tr.next_attempt_at IS NULL OR tr.next_attempt_at <= now())
        ORDER BY tr.next_attempt_at NULLS FIRST, tr.task_run_id
        LIMIT  p_limit
        FOR UPDATE OF tr SKIP LOCKED
    ),
    u AS (
        UPDATE pg_pipeline_task_runs tr
        SET    status = 'running', attempt = tr.attempt + 1,
               started_at = now(), completed_at = NULL, next_attempt_at = NULL
        FROM   c
        WHERE  tr.task_run_id = c.task_run_id
        RETURNING tr.task_run_id, tr.run_id, tr.task_id
    )
    SELECT u.task_run_id, u.run_id, d.created_by,
           CASE t.task_type
               WHEN 'sql'      THEN t.task_sql
               WHEN 'function' THEN 'SELECT ' || t.task_function
               WHEN 'python'   THEN format('SELECT python_exec(%L)', t.task_script)
           END,
           t.timeout_s
    FROM   u
    JOIN   pg_pipeline_tasks t ON t.task_id = u.task_id
    JOIN   pg_pipeline_defs d ON d.pipeline_id = t.pipeline_id
    ORDER BY u.task_run_id;

    UPDATE pg_pipeline_runs r
    SET    status = 'running', started_at = coalesce(r.started_at, now())
    WHERE  r.status = 'pending'
      AND  EXISTS (SELECT 1 FROM pg_pipeline_task_runs tr
                   WHERE tr.run_id = r.run_id AND tr.status = 'running');
END;
$$;

-- Worker: record a task's outcome (retrying it if it may be retried)
CREATE FUNCTION pipeline_task_finished(
    p_task_run_id bigint,
    p_succeeded   boolean,
    p_message     text
)
RETURNS void
LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    tr  record;
BEGIN
    SELECT x.run_id, x.attempt, t.max_retries, t.retry_delay_s, r.status AS run_status
    INTO   tr
    FROM   pg_pipeline_task_runs x
    JOIN   pg_pipeline_tasks t ON t.task_id = x.task_id
    JOIN   pg_pipeline_runs r ON r.run_id = x.run_id
    WHERE  x.task_run_id = p_task_run_id
    FOR UPDATE OF x;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    IF tr.run_status = 'cancelled' THEN
        UPDATE pg_pipeline_task_runs
        SET    status = 'cancelled', completed_at = now(), worker_pid = NULL,
               error_message = coalesce(p_message, 'cancelled')
        WHERE  task_run_id = p_task_run_id;
        RETURN;
    END IF;

    IF p_succeeded THEN
        UPDATE pg_pipeline_task_runs
        SET    status = 'succeeded', completed_at = now(), worker_pid = NULL,
               error_message = NULL
        WHERE  task_run_id = p_task_run_id;
    ELSIF tr.attempt <= tr.max_retries THEN
        UPDATE pg_pipeline_task_runs
        SET    status = 'ready', worker_pid = NULL, error_message = p_message,
               next_attempt_at = now() + make_interval(secs => tr.retry_delay_s)
        WHERE  task_run_id = p_task_run_id;
    ELSE
        UPDATE pg_pipeline_task_runs
        SET    status = 'failed', completed_at = now(), worker_pid = NULL,
               error_message = p_message
        WHERE  task_run_id = p_task_run_id;
    END IF;

    PERFORM pipeline_settle(tr.run_id);
END;
$$;

-- Worker start: tasks left running by a crash or restart failed
CREATE FUNCTION pipeline_recover()
RETURNS int
LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    n int := 0;
    id bigint;
BEGIN
    FOR id IN SELECT task_run_id FROM pg_pipeline_task_runs
              WHERE status = 'running' ORDER BY task_run_id
    LOOP
        PERFORM pipeline_task_finished(id, false, 'interrupted by a server restart');
        n := n + 1;
    END LOOP;
    RETURN n;
END;
$$;

REVOKE ALL ON FUNCTION pipeline_claim_tasks(int) FROM PUBLIC;
REVOKE ALL ON FUNCTION pipeline_task_finished(bigint, boolean, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION pipeline_recover() FROM PUBLIC;
