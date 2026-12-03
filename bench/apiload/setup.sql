-- Schema and roles for the pg_restapi load test (database = pg_restapi.database).
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS pg_auth CASCADE;     -- also pgcrypto, pg_restapi; roles anon/authenticated/service_role

-- sign-up without e-mail confirmation; rate limits out of the way of the test
SELECT auth.configure('mailer_autoconfirm', 'true');
SELECT auth.configure('rate_limit_sign_in', '100000000');
SELECT auth.configure('rate_limit_token_refresh', '100000000');

-- read-mostly catalogue: 100k items in 100 categories
DROP TABLE IF EXISTS public.items, public.events CASCADE;
CREATE TABLE public.items (
    id         int PRIMARY KEY,
    name       text NOT NULL,
    price      numeric(10,2) NOT NULL,
    category   text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now());
INSERT INTO public.items (id, name, price, category)
SELECT g, 'item ' || g, (g * 7919 % 100000) / 100.0, 'c' || (g % 100) FROM generate_series(1, 100000) g;
CREATE INDEX ON public.items (category, price DESC);
GRANT SELECT ON public.items TO anon, authenticated;

-- append-only writes by signed-in users, guarded by row-level security
CREATE TABLE public.events (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id    uuid NOT NULL DEFAULT auth.uid(),
    kind       text NOT NULL,
    payload    jsonb,
    created_at timestamptz NOT NULL DEFAULT now());
ALTER TABLE public.events ENABLE ROW LEVEL SECURITY;
CREATE POLICY own_events ON public.events FOR ALL TO authenticated
    USING (user_id = auth.uid()) WITH CHECK (user_id = auth.uid());
GRANT SELECT, INSERT ON public.events TO authenticated;

-- a small function, called through /rpc (API key) and /rest/v1/rpc (anon key)
CREATE OR REPLACE FUNCTION public.bench_lookup(item_id int) RETURNS jsonb
LANGUAGE sql STABLE AS $$
  SELECT jsonb_build_object('id', i.id, 'name', i.name, 'price', i.price,
                            'same_category', (SELECT count(*) FROM public.items j
                                               WHERE j.category = i.category AND j.price > i.price))
    FROM public.items i WHERE i.id = item_id $$;
DO $$BEGIN CREATE ROLE bench_rpc; EXCEPTION WHEN duplicate_object THEN NULL; END$$;
GRANT SELECT ON public.items TO bench_rpc;
REVOKE EXECUTE ON FUNCTION public.bench_lookup(int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.bench_lookup(int) TO anon, authenticated, bench_rpc;
ANALYZE public.items;
