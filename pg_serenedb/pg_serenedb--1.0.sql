\echo Use "CREATE EXTENSION pg_serenedb" to load this file. \quit

CREATE FUNCTION pg_serenedb_type(type oid, modifier int) RETURNS text
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT CASE
    WHEN t.typtype = 'd' THEN pg_serenedb_type(t.typbasetype, CASE WHEN modifier < 0 THEN t.typtypmod ELSE modifier END)
    WHEN t.typname IN ('vector', 'halfvec') AND modifier > 0 THEN format('real[%s]', modifier)
    WHEN t.typelem <> 0 AND t.typcategory = 'A' THEN pg_serenedb_type(t.typelem, modifier) || '[]'
    WHEN t.typtype = 'e' OR t.typnamespace <> 'pg_catalog'::regnamespace OR t.typname = 'numeric' AND modifier < 0 THEN 'text'
    ELSE format_type(type, modifier)
  END
  FROM pg_type t WHERE t.oid = type
$$;

CREATE FUNCTION pg_serenedb_dictionaries() RETURNS TABLE (name name, stages text)
LANGUAGE sql IMMUTABLE AS $$
  SELECT 'trigrams', 'generate_wildcard_ngrams(keyword(), 3)'
  UNION ALL
  SELECT l.name, 'split_text(case := ''lower'')' || l.stages || ' WITH (frequency, position, norm)'
  FROM (
    SELECT 'simple' AS name, '' AS stages
    UNION ALL
    SELECT split_part(l, ' ', 1), CASE WHEN l = 'english en' THEN $words$ | remove_stopwords(['i', 'me', 'my', 'myself', 'we', 'our', 'ours', 'ourselves', 'you', 'your', 'yours', 'yourself', 'yourselves', 'he', 'him', 'his', 'himself', 'she', 'her', 'hers', 'herself', 'it', 'its', 'itself', 'they', 'them', 'their', 'theirs', 'themselves', 'what', 'which', 'who', 'whom', 'this', 'that', 'these', 'those', 'am', 'is', 'are', 'was', 'were', 'be', 'been', 'being', 'have', 'has', 'had', 'having', 'do', 'does', 'did', 'doing', 'a', 'an', 'the', 'and', 'but', 'if', 'or', 'because', 'as', 'until', 'while', 'of', 'at', 'by', 'for', 'with', 'about', 'against', 'between', 'into', 'through', 'during', 'before', 'after', 'above', 'below', 'to', 'from', 'up', 'down', 'in', 'out', 'on', 'off', 'over', 'under', 'again', 'further', 'then', 'once', 'here', 'there', 'when', 'where', 'why', 'how', 'all', 'any', 'both', 'each', 'few', 'more', 'most', 'other', 'some', 'such', 'no', 'nor', 'not', 'only', 'own', 'same', 'so', 'than', 'too', 'very', 's', 't', 'can', 'will', 'just', 'don', 'should', 'now'])$words$ ELSE '' END
      || format(' | stem_words(%L)', split_part(l, ' ', 2))
    FROM unnest('{arabic ar,armenian hy,basque eu,catalan ca,czech cs,danish da,dutch nl,english en,esperanto eo,estonian et,finnish fi,french fr,german de,greek el,hindi hi,hungarian hu,indonesian id,irish ga,italian it,lithuanian lt,nepali ne,norwegian no,persian fa,polish pl,portuguese pt,romanian ro,russian ru,serbian sr,spanish es,swedish sv,tamil ta,turkish tr,ukrainian uk,yiddish yi}'::text[]) l
  ) l
$$;

CREATE FUNCTION pg_serenedb_definition(index oid) RETURNS text
LANGUAGE c STRICT AS '$libdir/pg_serenedb';

CREATE FUNCTION pg_serenedb_wanted() RETURNS TABLE (publication text, published text, script text)
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp SET quote_all_identifiers = off AS $$
  WITH x AS MATERIALIZED (
    SELECT i.*, pg_serenedb_definition(i.indexrelid) AS definition, d.columns, s.oid AS server, 'serenedb_' || i.indrelid || '_' AS publication, format('%I.%I', n.nspname, c.relname) AS name, n.nspname
    FROM pg_index i JOIN pg_class o ON o.oid = i.indexrelid JOIN pg_am m ON m.oid = o.relam AND m.amname = 'inverted'
    JOIN pg_foreign_server s ON s.srvname = 'serenedb'
    JOIN pg_class c ON c.oid = i.indrelid AND c.relkind = 'r' JOIN pg_namespace n ON n.oid = c.relnamespace
    CROSS JOIN LATERAL (
      SELECT array_agg(refobjsubid) AS columns FROM pg_depend
      WHERE classid = 'pg_class'::regclass AND objid = i.indexrelid
        AND refclassid = 'pg_class'::regclass AND refobjid = i.indrelid AND refobjsubid > 0) d
  ), t AS (
    SELECT x.publication, x.name, x.nspname, x.indrelid, x.server, bool_and(x.definition IS NOT NULL) AS is_known, string_agg(x.definition, E';\n' ORDER BY x.indexrelid) AS indexes,
      (SELECT string_agg(quote_ident(a.attname), ', ' ORDER BY k.n) FROM pg_index p
        CROSS JOIN unnest(p.indkey) WITH ORDINALITY k(attnum, n)
        JOIN pg_attribute a ON a.attrelid = p.indrelid AND a.attnum = k.attnum
        WHERE p.indrelid = x.indrelid AND p.indisprimary) AS key
    FROM x GROUP BY x.publication, x.name, x.nspname, x.indrelid, x.server
  )
  SELECT t.publication, CASE WHEN t.is_known THEN format('TABLE ONLY %s (%s)', t.name, c.names) END,
    CASE WHEN t.is_known THEN format(E'DROP TABLE IF EXISTS %s;\nCREATE SCHEMA IF NOT EXISTS %I;\nCREATE TABLE %s (%s, PRIMARY KEY (%s));\n', t.name, t.nspname, t.name, c.typed, t.key)
      || COALESCE(w.dictionaries, '') || t.indexes || E'\n-- ' || t.server || left(t.key, 0) END
  FROM t CROSS JOIN LATERAL (
    SELECT string_agg(quote_ident(a.attname), ', ' ORDER BY a.attnum) AS names,
      string_agg(quote_ident(a.attname) || ' ' || pg_serenedb_type(a.atttypid, a.atttypmod), ', ' ORDER BY a.attnum) AS typed
    FROM pg_attribute a WHERE a.attrelid = t.indrelid AND (
      EXISTS (SELECT FROM x WHERE x.indrelid = t.indrelid AND a.attnum = ANY (x.columns))
      OR EXISTS (SELECT FROM pg_index p WHERE p.indrelid = t.indrelid AND p.indisprimary AND a.attnum = ANY (p.indkey)))
  ) c CROSS JOIN LATERAL (
    SELECT string_agg(DISTINCT format(E'CREATE TEXT SEARCH DICTIONARY IF NOT EXISTS %I AS %s;\n', l.name, l.stages), '') AS dictionaries
    FROM x CROSS JOIN unnest(x.indclass) k(opclass) JOIN pg_opclass o ON o.oid = k.opclass
    JOIN pg_serenedb_dictionaries() l ON l.name = o.opcname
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
    SELECT k.pubname, w.publication || pg_current_xact_id() AS publication, w.published, w.script, COALESCE(k.prefix, w.publication) AS name,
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
    (4, 'd', c.pubname::text),
    (5, 'h', 'CREATE PUBLICATION ' || quote_ident(c.publication) || ' FOR ' || c.published),
    (6, 'h', 'COMMENT ON PUBLICATION ' || quote_ident(c.publication) || ' IS ' || quote_literal(c.script)),
    (7, 't', substr(c.script, strpos(c.script, E';\n') + 2)),
    (8, 't', 'COMMENT ON TABLE ' || substring(c.script FROM '^DROP TABLE IF EXISTS ([^\n]*);\n') || ' IS ' || quote_literal(c.publication)),
    (9, 'a', CASE WHEN c.script IS NOT NULL THEN c.publication END)
  ) s(n, step, argument)
  WHERE s.argument IS NOT NULL
  UNION ALL
  SELECT 10, 'a', pubname, pubname FROM known WHERE is_current AND pubname = ANY (copies)
  ) s ORDER BY s.n > 4, s.name, s.n
$$;

CREATE FUNCTION pg_serenedb_sync() RETURNS event_trigger
LANGUAGE c AS '$libdir/pg_serenedb';

CREATE EVENT TRIGGER pg_serenedb_sync ON ddl_command_end
WHEN tag IN ('CREATE INDEX', 'DROP INDEX', 'ALTER INDEX', 'CREATE TABLE', 'ALTER TABLE', 'DROP TABLE', 'ALTER SCHEMA', 'DROP SCHEMA', 'ALTER TYPE',
  'DROP OWNED')
EXECUTE FUNCTION pg_serenedb_sync();

CREATE FUNCTION pg_serenedb_add_dictionaries() RETURNS event_trigger
LANGUAGE c AS '$libdir/pg_serenedb';

CREATE EVENT TRIGGER pg_serenedb_add_dictionaries ON ddl_command_start
WHEN tag IN ('CREATE INDEX')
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
CREATE OPERATOR CLASS trigrams FOR TYPE text USING inverted AS STORAGE text;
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
