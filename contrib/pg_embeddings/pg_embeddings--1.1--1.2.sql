/* contrib/pg_embeddings/pg_embeddings--1.1--1.2.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_embeddings UPDATE TO '1.2'" to load this file. \quit

-- l1 (Manhattan) models now get an HNSW index (vector_l1_ops); ivfflat has
-- no l1 operator class, so l1 on ivfflat is still searched without one.
CREATE OR REPLACE FUNCTION embedding__create_index(s embedding_source, m embedding_model)
RETURNS name
LANGUAGE plpgsql
AS $$
DECLARE
    opc  text := CASE WHEN m.metric = 'l1' AND s.index_method = 'hnsw'
                      THEN 'vector_l1_ops'
                      ELSE @extschema@.embedding__opclass(m.metric) END;
    nsp  name;
    rel  name;
    idx  name;
BEGIN
    IF s.index_method = 'none' THEN
        RETURN NULL;
    END IF;
    IF opc IS NULL THEN
        RAISE NOTICE 'no % operator class for metric "%"; model %@% is searched without an ANN index',
            s.index_method, m.metric, m.name, m.version;
        RETURN NULL;
    END IF;
    SELECT n.nspname, c.relname INTO nsp, rel
      FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
     WHERE c.oid = s.store;
    idx := left(rel, 40) || '_m' || m.model_id || '_' || s.index_method || '_idx';
    EXECUTE format('CREATE INDEX %I ON %s USING %s ((embedding::vector(%s)) %s) WHERE model_id = %s',
                   idx, s.store, s.index_method, m.dims, opc, m.model_id);
    RETURN idx;
END;
$$;

-- Create the indexes that l1 models tracked on hnsw sources did not get.
UPDATE embedding_source_model sm
   SET index_name = embedding__create_index(s, m)
  FROM embedding_source s, embedding_model m
 WHERE sm.source_id = s.source_id AND sm.model_id = m.model_id
   AND sm.index_name IS NULL AND m.metric = 'l1' AND s.index_method = 'hnsw';
