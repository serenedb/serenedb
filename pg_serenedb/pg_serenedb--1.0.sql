\echo Use "CREATE EXTENSION pg_serenedb" to load this file. \quit

CREATE FUNCTION pg_serenedb_always_fits(type oid) RETURNS boolean
LANGUAGE c STRICT AS '$libdir/pg_serenedb';

CREATE FUNCTION pg_serenedb_type(type oid, modifier int, any_value boolean) RETURNS text
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT CASE
    WHEN t.typtype = 'd' THEN pg_serenedb_type(t.typbasetype, CASE WHEN modifier < 0 THEN t.typtypmod ELSE modifier END, any_value)
    WHEN t.typname IN ('vector', 'halfvec') AND modifier > 0 THEN format('real[%s]', modifier)
    WHEN any_value AND NOT pg_serenedb_always_fits(type) THEN 'text'
    WHEN t.typelem <> 0 AND t.typcategory = 'A' THEN pg_serenedb_type(t.typelem, modifier, any_value) || '[]'
    WHEN t.typtype = 'e' OR t.typnamespace <> 'pg_catalog'::regnamespace OR t.typname = 'numeric' AND modifier < 0 THEN 'text'
    ELSE format_type(type, modifier)
  END
  FROM pg_type t WHERE t.oid = type
$$;

CREATE FUNCTION pg_serenedb_dictionaries(script text) RETURNS SETOF jsonb
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
  SELECT jsonb_array_elements(substring(script FROM '\n-- [0-9]+(?: as text)? (\[[^\n]*\])$')::jsonb)
$$;

CREATE FUNCTION pg_serenedb_tokenizer(internal) RETURNS internal
LANGUAGE c STRICT AS '$libdir/pg_serenedb';

CREATE FUNCTION pg_serenedb_lexize(internal, internal, internal, internal) RETURNS internal
LANGUAGE c STRICT AS '$libdir/pg_serenedb';

CREATE TEXT SEARCH TEMPLATE serenedb (INIT = pg_serenedb_tokenizer, LEXIZE = pg_serenedb_lexize);

CREATE FUNCTION pg_serenedb_definition(index oid) RETURNS text
LANGUAGE c STRICT AS '$libdir/pg_serenedb';

CREATE FUNCTION pg_serenedb_include(columns anyelement) RETURNS boolean
LANGUAGE sql IMMUTABLE AS 'SELECT true';

CREATE FUNCTION pg_serenedb_wanted() RETURNS TABLE (publication text, nspname name, published text, script text)
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp SET quote_all_identifiers = off AS $$
  WITH x AS MATERIALIZED (
    SELECT i.*, regexp_replace(pg_serenedb_definition(i.indexrelid),
      ', pg_serenedb_include\(ROW\(((?:"(?:[^"]|"")*"|[^")])*)\)\)\)', ') INCLUDE (\1)') AS definition, d.columns, s.oid AS server, 'serenedb_' || i.indrelid || '_' AS publication, format('%I.%I', n.nspname, c.relname) AS name, n.nspname
    FROM pg_index i
    JOIN pg_foreign_server s ON s.srvname = 'serenedb'
    JOIN pg_class c ON c.oid = i.indrelid AND c.relkind = 'r' JOIN pg_namespace n ON n.oid = c.relnamespace
    CROSS JOIN LATERAL (
      SELECT array_agg(refobjsubid) AS columns FROM pg_depend
      WHERE classid = 'pg_class'::regclass AND objid = i.indexrelid
        AND refclassid = 'pg_class'::regclass AND refobjid = i.indrelid AND refobjsubid > 0) d
    WHERE i.indexrelid IN (SELECT o.objid FROM pg_am m JOIN pg_opclass c ON c.opcmethod = m.oid
      JOIN pg_depend o ON o.refclassid = 'pg_opclass'::regclass AND o.refobjid = c.oid AND o.classid = 'pg_class'::regclass WHERE m.amname = 'inverted')
  ), t AS (
    SELECT x.publication, x.name, x.nspname, x.indrelid, x.server, bool_and(x.definition IS NOT NULL) AS is_known, string_agg(x.definition, E';\n' ORDER BY x.indexrelid) AS indexes,
      (SELECT string_agg(quote_ident(a.attname), ', ' ORDER BY k.n) FROM pg_index p
        CROSS JOIN unnest(p.indkey) WITH ORDINALITY k(attnum, n)
        JOIN pg_attribute a ON a.attrelid = p.indrelid AND a.attnum = k.attnum
        JOIN pg_class c ON c.oid = p.indrelid AND (c.relreplident = 'd' OR p.indisreplident)
        WHERE p.indrelid = x.indrelid AND p.indisprimary) AS key,
      EXISTS (SELECT FROM pg_publication p WHERE starts_with(p.pubname, x.publication) AND p.pubowner = 10
        AND obj_description(p.oid, 'pg_publication') ~ '\n-- [0-9]+ as text[^\n]*$') AS any_value
    FROM x GROUP BY x.publication, x.name, x.nspname, x.indrelid, x.server
  )
  SELECT t.publication, t.nspname, CASE WHEN t.is_known THEN format('TABLE ONLY %s (%s)', t.name, c.names) END,
    CASE WHEN t.is_known THEN format(E'DROP TABLE IF EXISTS %s;\nCREATE SCHEMA IF NOT EXISTS %I;\nCREATE TABLE %s (%s, PRIMARY KEY (%s));\n', t.name, t.nspname, t.name, c.typed, t.key)
      || t.indexes || E'\n-- ' || t.server || CASE WHEN t.any_value THEN ' as text' ELSE '' END || COALESCE(' ' || w.dictionaries::text, '') || left(t.key, 0) END
  FROM t CROSS JOIN LATERAL (
    SELECT string_agg(quote_ident(a.attname), ', ' ORDER BY a.attnum) AS names,
      string_agg(quote_ident(a.attname) || ' ' || pg_serenedb_type(a.atttypid, a.atttypmod, t.any_value), ', ' ORDER BY a.attnum) AS typed
    FROM pg_attribute a WHERE a.attrelid = t.indrelid AND (
      EXISTS (SELECT FROM x WHERE x.indrelid = t.indrelid AND a.attnum = ANY (x.columns))
      OR EXISTS (SELECT FROM pg_index p WHERE p.indrelid = t.indrelid AND p.indisprimary AND a.attnum = ANY (p.indkey)))
  ) c CROSS JOIN LATERAL (
    SELECT jsonb_agg(DISTINCT jsonb_build_array(d.dictname,
      replace(replace(substring(d.dictinitoption FROM '''(.*)''$'), '''''', ''''), '\\', '\'),
      pg_has_role(d.dictowner, 'pg_read_server_files', 'USAGE'))) AS dictionaries
    FROM x CROSS JOIN unnest(x.indclass) k(opclass) JOIN pg_opclass o ON o.oid = k.opclass
    JOIN pg_ts_dict d ON d.dictname = o.opcname
    JOIN pg_ts_template m ON m.oid = d.dicttemplate AND m.tmplname = 'serenedb' AND m.tmplnamespace = 'pg_catalog'::regnamespace
    WHERE x.indrelid = t.indrelid
  ) w
$$;

CREATE FUNCTION pg_serenedb_steps(renamed oid, copies text[]) RETURNS TABLE (step "char", argument text)
LANGUAGE sql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
  WITH wanted AS MATERIALIZED (
    SELECT * FROM pg_serenedb_wanted()
  ), known AS (
    SELECT p.pubname, COALESCE(w.script = p.script, w.publication IS NOT NULL AND w.published IS NULL) AS is_current, p.script,
      (SELECT string_agg(quote_ident(part), '.') FROM unnest(parse_ident(substring(p.script FROM '^DROP TABLE IF EXISTS ([^\n]*);\n'))) part) AS copy,
      CASE WHEN row_number() OVER (PARTITION BY p.prefix ORDER BY w.script = p.script DESC NULLS LAST) = 1 THEN p.prefix END AS prefix
    FROM (
      SELECT pubname, substring(pubname FROM '^serenedb_[0-9]+_') AS prefix, obj_description(oid, 'pg_publication') AS script
      FROM pg_publication WHERE pubname ~ '^serenedb_[0-9]+_[0-9]+$' AND pubowner = 10
    ) p LEFT JOIN wanted w ON w.publication = p.prefix
  ), changed AS (
    SELECT k.pubname, w.publication || pg_current_xact_id() AS publication, w.published, w.script, w.nspname, COALESCE(k.prefix, w.publication) AS name,
      CASE WHEN NOT EXISTS (SELECT FROM known o WHERE o.is_current AND o.copy = k.copy AND o.pubname <> k.pubname) THEN k.copy END AS copy
    FROM known k FULL JOIN wanted w ON w.publication = k.prefix
    WHERE (w.publication IS NULL OR w.published IS NOT NULL) AND (k.pubname <> ALL (copies) OR k.is_current IS NOT TRUE OR EXISTS (
      SELECT FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
      WHERE a.attrelid = split_part(k.prefix, '_', 2)::oid AND NULLIF(renamed, 0) IN (t.oid, t.typelem, t.typbasetype)))
  )
  SELECT s.step, s.argument FROM (
  SELECT s.n, s.step, s.argument, c.name FROM changed c CROSS JOIN LATERAL (VALUES
    (1, 'e'::"char", CASE WHEN c.published IS NOT NULL AND c.script IS NULL THEN split_part(c.published, ' ', 3) END),
    (2, 'h', 'DROP PUBLICATION ' || quote_ident(c.pubname)),
    (3, 't', 'DROP TABLE IF EXISTS ' || c.copy),
    (4, 't', 'DROP SCHEMA IF EXISTS ' || quote_ident(c.pubname) || ' CASCADE'),
    (5, 'd', c.pubname::text),
    (11, 'h', 'CREATE PUBLICATION ' || quote_ident(c.publication) || ' FOR ' || c.published),
    (12, 'h', 'COMMENT ON PUBLICATION ' || quote_ident(c.publication) || ' IS ' || quote_literal(c.script)),
    (13, 't', 'SET LOCAL search_path = ' || quote_ident(c.publication) || ', public'),
    (14, 's', (SELECT quote_ident(c.publication) FROM pg_serenedb_dictionaries(c.script) LIMIT 1)),
    (16, 't', substr(c.script, strpos(c.script, E';\n') + 2)),
    (17, 't', 'COMMENT ON TABLE ' || substring(c.script FROM '^DROP TABLE IF EXISTS ([^\n]*);\n') || ' IS ' || quote_literal(c.publication)),
    (18, 'a', CASE WHEN c.script IS NOT NULL THEN c.publication END)
  ) s(n, step, argument)
  WHERE s.argument IS NOT NULL
  UNION ALL
  SELECT s.n, s.step, s.argument, c.name FROM changed c CROSS JOIN pg_serenedb_dictionaries(c.script) d CROSS JOIN LATERAL (VALUES
    (15, CASE WHEN (d->>2)::boolean THEN 'q' ELSE 'r' END::"char", format('CREATE TEXT SEARCH DICTIONARY %I.%I AS %s', c.publication, d->>0, d->>1)),
    (15, 't', format('SELECT error(%L) FROM pg_ts_dict WHERE dictname = %L AND dictnamespace = to_regnamespace(%L)',
      format('schema %s has another text search dictionary %s', c.nspname, d->>0), d->>0, quote_ident(c.nspname)))
  ) s(n, step, argument)
  UNION ALL
  SELECT 19, 'a', pubname, pubname FROM known WHERE is_current AND pubname = ANY (copies)
  ) s ORDER BY s.n / 10, s.name, s.n
$$;

CREATE FUNCTION pg_serenedb_sync() RETURNS event_trigger
LANGUAGE c AS '$libdir/pg_serenedb';

CREATE EVENT TRIGGER pg_serenedb_sync ON ddl_command_end
WHEN tag IN ('CREATE INDEX', 'DROP INDEX', 'ALTER INDEX', 'CREATE TABLE', 'ALTER TABLE', 'DROP TABLE', 'ALTER SCHEMA', 'DROP SCHEMA', 'ALTER TYPE',
  'DROP OWNED', 'CREATE TEXT SEARCH DICTIONARY', 'ALTER TEXT SEARCH DICTIONARY', 'DROP TEXT SEARCH DICTIONARY')
EXECUTE FUNCTION pg_serenedb_sync();

CREATE FUNCTION pg_serenedb_add_dictionaries() RETURNS event_trigger
LANGUAGE c AS '$libdir/pg_serenedb';

CREATE EVENT TRIGGER pg_serenedb_add_dictionaries ON ddl_command_start
WHEN tag IN ('CREATE INDEX', 'CREATE TEXT SEARCH DICTIONARY')
EXECUTE FUNCTION pg_serenedb_add_dictionaries();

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
CREATE OPERATOR CLASS hnsw FOR TYPE anyelement USING inverted
AS FUNCTION 1 pg_serenedb_vector_options(internal);
CREATE OPERATOR CLASS ivf FOR TYPE anyelement USING inverted
AS FUNCTION 1 pg_serenedb_vector_options(internal);

CREATE FUNCTION pg_serenedb_search(text) RETURNS text
LANGUAGE c IMMUTABLE STRICT AS '$libdir/pg_serenedb';

CREATE FUNCTION bm25(oid, k1 real DEFAULT 1.2, b real DEFAULT 0.75) RETURNS real
LANGUAGE plpgsql STABLE AS $$
BEGIN
  RAISE feature_not_supported USING MESSAGE = 'bm25() ranks what a search in SereneDB finds';
END
$$;
