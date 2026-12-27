\echo Use "CREATE EXTENSION pg_serenedb" to load this file. \quit

CREATE FUNCTION pg_serenedb_follow() RETURNS event_trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname = 'serenedb') THEN
    RETURN;
  END IF;
  IF tg_event = 'table_rewrite' THEN
    PERFORM pg_logical_emit_message(true, 'serenedb', pg_event_trigger_table_rewrite_oid()::text);
  ELSIF tg_tag = 'DROP INDEX' THEN
    PERFORM pg_logical_emit_message(true, 'serenedb', '');
  ELSIF tg_event = 'sql_drop' THEN
    PERFORM pg_logical_emit_message(true, 'serenedb', t.relid::oid::text)
    FROM pg_event_trigger_dropped_objects() d
    CROSS JOIN to_regclass(format('%I.%I', d.address_names[1], d.address_names[2])) c
    JOIN pg_get_publication_tables('serenedb') t
      ON t.relid = c OR t.relid IN (SELECT relid FROM pg_partition_tree(c))
    WHERE d.object_type = 'publication excluded relation' AND d.address_args = '{serenedb}';
  ELSIF tg_tag IN ('CREATE PUBLICATION', 'ALTER PUBLICATION', 'ALTER SCHEMA', 'ALTER TYPE')
    OR EXISTS (
      SELECT FROM pg_event_trigger_ddl_commands() d
      JOIN pg_class c ON d.classid = 'pg_class'::regclass AND c.oid = d.objid
      WHERE c.relkind = 'p' OR c.oid IN (SELECT relid FROM pg_get_publication_tables('serenedb'))
        OR c.relam = (SELECT oid FROM pg_am WHERE amname = 'inverted'))
  THEN
    PERFORM pg_logical_emit_message(true, 'serenedb', '');
  END IF;
END
$$;

CREATE EVENT TRIGGER pg_serenedb_follow_ddl ON ddl_command_end
WHEN tag IN ('CREATE PUBLICATION', 'ALTER PUBLICATION', 'ALTER SCHEMA', 'ALTER TYPE',
  'CREATE SCHEMA', 'CREATE TABLE', 'CREATE TABLE AS', 'SELECT INTO', 'ALTER TABLE',
  'CREATE INDEX', 'ALTER INDEX')
EXECUTE FUNCTION pg_serenedb_follow();

CREATE EVENT TRIGGER pg_serenedb_follow_drop ON sql_drop
WHEN tag IN ('ALTER PUBLICATION', 'DROP INDEX')
EXECUTE FUNCTION pg_serenedb_follow();

CREATE EVENT TRIGGER pg_serenedb_follow_rewrite ON table_rewrite
EXECUTE FUNCTION pg_serenedb_follow();

CREATE FUNCTION pg_serenedb_start() RETURNS event_trigger
LANGUAGE c AS '$libdir/pg_serenedb';

CREATE EVENT TRIGGER pg_serenedb_start_server ON ddl_command_end
WHEN tag IN ('CREATE SERVER')
EXECUTE FUNCTION pg_serenedb_start();

CREATE FUNCTION pg_serenedb_inverted(internal) RETURNS index_am_handler
LANGUAGE c AS '$libdir/pg_serenedb';

CREATE FUNCTION pg_serenedb_vector_options(internal) RETURNS void
LANGUAGE c AS '$libdir/pg_serenedb';

CREATE ACCESS METHOD inverted TYPE INDEX HANDLER pg_serenedb_inverted;

CREATE OPERATOR CLASS verbatim DEFAULT FOR TYPE anyelement USING inverted AS STORAGE anyelement;
CREATE OPERATOR CLASS trigrams FOR TYPE text USING inverted AS STORAGE text;
CREATE OPERATOR CLASS hnsw FOR TYPE anyelement USING inverted
AS FUNCTION 1 pg_serenedb_vector_options(internal);
CREATE OPERATOR CLASS ivf FOR TYPE anyelement USING inverted
AS FUNCTION 1 pg_serenedb_vector_options(internal);

DO $$
DECLARE
  language name;
BEGIN
  FOR language IN SELECT cfgname FROM pg_ts_config WHERE cfgnamespace = 'pg_catalog'::regnamespace LOOP
    EXECUTE format('CREATE OPERATOR CLASS %I FOR TYPE text USING inverted AS STORAGE text', language);
  END LOOP;
END
$$;

CREATE FUNCTION pg_serenedb_search(text) RETURNS text
LANGUAGE c IMMUTABLE STRICT AS '$libdir/pg_serenedb';

CREATE FUNCTION bm25(oid, k1 real DEFAULT 1.2, b real DEFAULT 0.75) RETURNS real
LANGUAGE plpgsql STABLE AS $$
BEGIN
  RAISE feature_not_supported USING MESSAGE = 'bm25() ranks what a search in SereneDB finds';
END
$$;
