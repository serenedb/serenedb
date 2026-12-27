from sqllogic_gen import Test

t = Test("What the server prints for a view, a trigger, a macro or a constraint is read back with the same "
         "meaning: the same session runs what pg_get_viewdef prints, and EXPORT and IMPORT make the same "
         "definitions with the same answers. The same after columns, tables and functions got names that an alias, "
         "another column, the parameter of a lambda, a variable of a graph pattern or a property that an argument of a "
         "graph function reads in a definition has already, and "
         "after tables got more columns or were replaced by ones that have the columns in another order. A whole row "
         "has the columns of now, so only the views with one are compared with each other.")
t.control("substitution on")

DATABASE = "drb_{}_${{__DATABASE__}}"
HOME = "${__DATABASE__}"

TABLES = [
    "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
    "CREATE DOMAIN pos AS int CHECK (VALUE > 0)",
    "CREATE SEQUENCE sq",
    "CREATE SCHEMA s",
    'CREATE SCHEMA "My S"',
    "CREATE TABLE t (a int, b int, c text, d date, e numeric(10, 2), j jsonb, l int[], s struct(x int, y text), "
    'm map(text, int), ts timestamptz, f bool, "My Col" int)',
    "INSERT INTO t VALUES (1, 10, 'abc', '2020-01-01', 1.5, '{\"k\":{\"a\":\"deep\"},\"n\":1}', [1, 2, 3], "
    "{'x': 1, 'y': 'one'}, map {'p': 1}, '2020-01-01 10:00+00', true, 5), "
    "(2, 20, 'Xbz_%', '2021-02-03', 2.25, '{\"k\":{\"a\":\"q\"},\"n\":2}', [4, 5], "
    "{'x': 2, 'y': 'two'}, map {'q': 2}, '2021-02-03 11:00+00', false, 6), "
    "(3, 10, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    "CREATE TABLE u (a int, b int, x text, y int)",
    "INSERT INTO u VALUES (1, 100, 'ux', 7), (2, 200, 'uy', 8), (2, 300, 'uz', 9)",
    "CREATE TABLE t1 (k int PRIMARY KEY, v int, w text)",
    "INSERT INTO t1 VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')",
    "CREATE TABLE t2 (k int, v int, w text)",
    "INSERT INTO t2 VALUES (1, 5, 'q'), (4, 6, 'r')",
    "CREATE TABLE s.t (a int, z int)",
    "INSERT INTO s.t VALUES (1, 11), (9, 99)",
    'CREATE TABLE "My S"."My T" ("My A" int, "from" int)',
    'INSERT INTO "My S"."My T" VALUES (1, 2)',
    "CREATE FUNCTION add1(x int) RETURNS int LANGUAGE sql AS 'SELECT x + 1'",
    "CREATE MACRO twice(x) AS x * 2",
    "CREATE MACRO s.tm(n) AS TABLE SELECT i, i * 2 AS j FROM range(n) r(i)",
    "CREATE MACRO s.half(x) AS x / 2",
    'CREATE MACRO "My F"(x, y := 3) AS x + y',
    'CREATE MACRO "<+>"(x, y) AS x * 100 + y',
    'CREATE MACRO s."<+>"(x, y) AS x * 1000 + y',
    'CREATE MACRO s."-"(x) AS x * 7',
]

OPERATORS = """
SELECT a, c ~ 'b' AS r1, c !~ 'b' AS r2, c ~* 'x' AS r3, c !~* 'x' AS r4 FROM t
SELECT c ~ 'b', c LIKE 'a%', c NOT LIKE 'a%', c ILIKE 'x%', c NOT ILIKE 'x%' FROM t
SELECT a FROM t WHERE c ~ 'b' OR c !~* 'q'
SELECT c OPERATOR(pg_catalog.~) 'b' AS r1, c OPERATOR(pg_catalog.!~) 'b' AS r2, c OPERATOR(pg_catalog.~*) 'B' AS r3 FROM t
SELECT c OPERATOR(pg_catalog.~~) 'a%' AS r1, c OPERATOR(pg_catalog.!~~) 'a%' AS r2, c OPERATOR(pg_catalog.~~*) 'A%' AS r3 FROM t
SELECT a OPERATOR(pg_catalog.+) b AS r, OPERATOR(pg_catalog.-) a AS n FROM t
SELECT c LIKE 'Xbz!_!%' ESCAPE '!' AS r1, c NOT LIKE 'Xbz!_!%' ESCAPE '!' AS r2, c ILIKE 'xBZ!_!%' ESCAPE '!' AS r3 FROM t
SELECT c GLOB 'a*' AS r1, c SIMILAR TO '(a|b)%' AS r2, c NOT SIMILAR TO '(a|b)%' AS r3, c SIMILAR TO 'X#_%' ESCAPE '#' AS r4 FROM t
SELECT c ~~ ANY (ARRAY['a%', 'z%']) AS r1, c ~~ ALL (ARRAY['a%', '%c']) AS r2, c !~~ ANY (ARRAY['a%']) AS r3 FROM t
SELECT c ~ ANY (ARRAY['^a', 'z']) AS r1, c ~ ALL (ARRAY['a', 'c']) AS r2, c !~ ANY (ARRAY['a']) AS r3, c ~* ANY (ARRAY['A']) AS r4 FROM t
SELECT j -> 'k' AS r1, j ->> 'n' AS r2, j #> '{k,a}' AS r3, j #>> '{k,a}' AS r4, j -> 'k' ->> 'a' AS r5, (j ->> 'n')::int + 1 AS r6 FROM t
SELECT a = ANY (l) AS r1, a <> ALL (l) AS r2, a < ANY (SELECT b FROM u) AS r3, a >= ALL (SELECT a FROM u) AS r4 FROM t
SELECT a IN (1, 2) AS r1, a NOT IN (1, 2) AS r2, a IN (SELECT a FROM u) AS r3 FROM t
SELECT a BETWEEN 1 AND 2 AS r1, a NOT BETWEEN 1 AND 2 AS r2 FROM t
SELECT f IS TRUE AS r1, f IS NOT TRUE AS r2, f IS UNKNOWN AS r3, a IS DISTINCT FROM b AS r4, a IS NOT DISTINCT FROM b AS r5, c IS NULL AS r6 FROM t
SELECT -a AS r1, +a AS r2, ~a AS r3, @(-a) AS r4, - -a AS r5, a! AS r6 FROM t
SELECT a + b * 2 - 3 AS r1, (a + b) * 2 AS r2, a / 2 AS r3, a // 2 AS r4, a % 2 AS r5, a ^ 2 AS r6, -a ^ 2 AS r7, "/"(a, 2) AS r8 FROM t
SELECT a & 3 AS r1, a | 4 AS r2, a << 2 AS r3, a >> 1 AS r4, a # 3 AS r5 FROM t
SELECT c || 'x' || a AS r1, l || [9] AS r2, l @> [1] AS r3, l <@ [1, 2, 3, 4] AS r4, l && [1] AS r5 FROM t
SELECT ts AT TIME ZONE 'UTC' AS r1, timezone('UTC', ts) AS r2 FROM t
SELECT c COLLATE "C" AS r1, (c || 'x') COLLATE "C" AS r2, c COLLATE "C" < 'b' AS r3 FROM t ORDER BY c COLLATE "C" DESC NULLS LAST
SELECT a::text || 'x' AS r1, (-a)::text AS r2, -a::int AS r3, CAST(a AS numeric(10, 2)) AS r4, TRY_CAST(c AS int) AS r5, l::text[] AS r6 FROM t
SELECT '1 day'::interval AS r1, INTERVAL '1' DAY AS r2, DATE '2020-01-01' AS r3, 'x'::"char" AS r4, 'sad'::mood AS r5, 5::pos AS r6 FROM t
SELECT E'a\\nb' AS r1, 'it''s' AS r2, 'a\\b' AS r3, X'1F' AS r4, B'101' AS r5, 1.5e3 AS r6, .5 AS r7, 123456789012345678901234567890 AS r8, -5 AS r9
SELECT l[1] AS r1, l[1:2] AS r2, l[2:] AS r3, l[:2] AS r4, l[-1] AS r5, s.x AS r6, (s).y AS r7, m['p'] AS r8, (l || l)[2] AS r9, (-l[1]) AS r10 FROM t
SELECT (s).*, (ROW(1, 2)).* FROM t
SELECT [a, b] AS r1, ARRAY[a, b] AS r2, {'p': a, 'q': c} AS r3, map {'z': a} AS r4, ROW(a, b) AS r5, (a, c) AS r6, {"My F": 1}."My F" AS r7 FROM t
SELECT [x + 1 for x in l] AS r1, [x for x in l if x > 1] AS r2, [x + i for x, i in l] AS r3 FROM t
SELECT list_transform(l, lambda x: x + a) AS r1, list_filter(l, lambda "My X": "My X" > b / 10) AS r2, list_reduce(l, lambda x, y: x + y) AS r3 FROM t
SELECT list_transform(l, lambda x: list_transform(l, lambda y: x + y + a)) AS r FROM t
SELECT CASE WHEN a = 1 THEN 'one' WHEN a = 2 THEN 'two' ELSE 'many' END AS r1, CASE a WHEN 1 THEN b END AS r2 FROM t
SELECT coalesce(c, 'n') AS r1, nullif(a, 1) AS r2, greatest(a, b) AS r3, least(a, b, 0) AS r4, TRY(c::int) AS r5 FROM t
SELECT EXTRACT(year FROM d) AS r1, position('b' IN c) AS r2, substring(c FROM 1 FOR 2) AS r3, overlay(c PLACING 'ZZ' FROM 1 FOR 1) AS r4 FROM t
SELECT trim(BOTH 'a' FROM c) AS r1, trim(LEADING 'a' FROM c) AS r2, trim(TRAILING FROM c) AS r3, substring(c SIMILAR 'a#"b#"c' ESCAPE '#') AS r4 FROM t
SELECT current_user = session_user AS r1, current_date IS NOT NULL AS r2, localtime IS NOT NULL AS r3, current_timestamp IS NOT NULL AS r4
SELECT twice(a) AS r1, s.half(b) AS r2, "My F"(a) AS r3, "My F"(a, y := 7) AS r4, add1(a) AS r5 FROM t
SELECT a <+> b AS r1, a OPERATOR(public.<+>) b AS r2, a OPERATOR(s.<+>) b AS r3, OPERATOR(s.-) a AS r4 FROM t
SELECT nextval('sq') IS NOT NULL AS r1, 'sq'::regclass IS NOT NULL AS r2, 't1'::regclass::oid = 't1'::regclass AS r3
SELECT k, w FROM t1 WHERE (k, w) IN ((1, 'a'), (2, 'z')) OR ROW(k, w) = ROW(3, 'c')
"""

CLAUSES = """
SELECT count(*), sum(a), count(DISTINCT b), sum(a) FILTER (WHERE b > 10), string_agg(c, ',' ORDER BY a DESC) FROM t
SELECT array_agg(a ORDER BY b DESC NULLS FIRST, a) AS r1, array_agg(c ORDER BY c NULLS LAST) AS r2 FROM t
SELECT mode() WITHIN GROUP (ORDER BY b) AS r1, percentile_cont(0.5) WITHIN GROUP (ORDER BY a) AS r2, percentile_disc(0.5) WITHIN GROUP (ORDER BY a DESC) AS r3 FROM t
SELECT a, row_number() OVER (ORDER BY a DESC) AS r1, sum(b) OVER (PARTITION BY b ORDER BY a) AS r2, lag(a) OVER w AS r3 FROM t WINDOW w AS (ORDER BY a)
SELECT sum(a) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) AS r1, count(*) OVER () AS r2 FROM t
SELECT first_value(c IGNORE NULLS) OVER (ORDER BY a DESC) AS r1, sum(a) FILTER (WHERE a > 1) OVER (ORDER BY a) AS r2 FROM t
SELECT DISTINCT b FROM t ORDER BY b
SELECT DISTINCT ON (b) b, a FROM t ORDER BY b, a DESC
SELECT b, count(*) AS n FROM t GROUP BY b HAVING count(*) > 1 ORDER BY n
SELECT b, count(*) AS n FROM t GROUP BY ALL ORDER BY ALL DESC
SELECT a, b, count(*) AS n, GROUPING(a, b) AS g FROM t GROUP BY CUBE (a, b) ORDER BY ALL
SELECT a, b, count(*) AS n FROM t GROUP BY GROUPING SETS ((a), (b), ()) ORDER BY ALL
SELECT a, b, count(*) AS n FROM t GROUP BY ROLLUP (a, b) ORDER BY a NULLS FIRST, b NULLS LAST
SELECT a, b FROM t ORDER BY a DESC LIMIT 2 OFFSET 1
SELECT a FROM t ORDER BY a LIMIT 50%
SELECT a, row_number() OVER (ORDER BY a) AS r FROM t QUALIFY r = 2
SELECT a FROM t UNION SELECT a FROM u ORDER BY a DESC
SELECT a FROM t UNION ALL SELECT a FROM u ORDER BY 1 LIMIT 4
SELECT a FROM t EXCEPT SELECT a FROM u
SELECT a, b FROM t INTERSECT SELECT a, 10 FROM u
SELECT a AS p, b AS q FROM t UNION BY NAME SELECT b AS q, a AS p FROM u ORDER BY ALL
(SELECT a FROM t ORDER BY a DESC LIMIT 1) UNION ALL (SELECT b FROM u ORDER BY b LIMIT 1) ORDER BY 1
WITH c AS (SELECT a AS x FROM t) SELECT x, (SELECT count(*) FROM c) AS n FROM c ORDER BY x
WITH c (x, y) AS MATERIALIZED (SELECT a, b FROM t), e AS NOT MATERIALIZED (SELECT x FROM c) SELECT c.y, e.x FROM c JOIN e ON e.x = c.x
WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 4) SELECT n FROM r
SELECT * FROM t1 JOIN t2 USING (k)
SELECT * FROM t1 LEFT JOIN t2 USING (k) ORDER BY k
SELECT t1.k, t2.k AS k2 FROM t1 FULL JOIN t2 USING (k) ORDER BY ALL
SELECT t1.w, t2.w AS w2 FROM t1 CROSS JOIN t2 ORDER BY ALL
SELECT t1.k, t2.v FROM t1, t2 WHERE t1.k = t2.k
SELECT t1.k FROM t1 SEMI JOIN t2 ON t1.k = t2.k
SELECT t1.k FROM t1 ANTI JOIN t2 USING (k) ORDER BY k
SELECT t.a, u.b FROM t ASOF JOIN u ON t.a >= u.a ORDER BY ALL
SELECT t1.k, t2.w FROM t1 POSITIONAL JOIN t2
SELECT x.k AS xk, y.v AS yv FROM (t1 JOIN t2 ON t1.k = t2.k) AS x (k, vv, ww, kk, v, w), t2 AS y ORDER BY ALL
SELECT t1.k, l.z FROM t1, LATERAL (SELECT t1.v + 1 AS z) AS l ORDER BY k
SELECT t1.k, x.e FROM t1, unnest([t1.k, t1.v]) AS x (e) ORDER BY ALL
SELECT * FROM generate_series(1, 2) WITH ORDINALITY AS g (i, o)
SELECT q.i FROM s.tm(3) AS q (i, jj)
SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS v (p, q)
VALUES (3), (1), (2) ORDER BY 1 DESC LIMIT 2
SELECT * FROM (VALUES (3), (1), (2) ORDER BY 1 LIMIT 1) AS v (x)
SELECT * EXCLUDE (w) REPLACE (k + 1 AS k) FROM t1
SELECT * RENAME (k AS kk, w AS ww) FROM t1
SELECT COLUMNS('^[kv]$') FROM t1
SELECT COLUMNS(lambda c: c LIKE '%k%') + 1 FROM t1
SELECT k AS "from", v AS "My V", w AS "select" FROM t1 ORDER BY "My V" DESC
SELECT x."from", "My A" FROM "My S"."My T" AS x
SELECT t.a, z FROM t JOIN s.t AS st ON t.a = st.a
SELECT (SELECT max(b) FROM u WHERE u.a = t.a) AS r1, EXISTS (SELECT 1 FROM u WHERE u.a = t.a) AS r2, ARRAY(SELECT b FROM u WHERE u.a = t.a ORDER BY b DESC) AS r3 FROM t
SELECT t1.k AS k, t1.k + 1 AS v FROM t1 WHERE v > 1 ORDER BY v
SELECT k + 1 AS n, n * 2 AS n2 FROM t1 WHERE n > 2
SELECT a AS b, b AS a FROM t ORDER BY a, b
SELECT * FROM t1 TABLESAMPLE BERNOULLI (100)
SELECT * FROM t2 PIVOT (sum(v) AS s, count(*) AS n FOR w IN ('q' AS one, 'r' AS two) GROUP BY k) AS p ORDER BY ALL
SELECT * FROM t2 UNPIVOT INCLUDE NULLS (val FOR name IN (k AS 'kk', v)) AS p (q, r, z) ORDER BY ALL
SELECT * FROM t1 MATCH_RECOGNIZE (ORDER BY k MEASURES FIRST(up.k) AS f, LAST(up.k) AS l ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW PATTERN (up+) DEFINE up AS up.k > 0)
SELECT t1 FROM t1
SELECT t1.k FROM public.t1 WHERE public.t1.v > 1
(p, q) SELECT k, v FROM t1 ORDER BY v DESC
(b) SELECT a FROM t ORDER BY b DESC, a LIMIT 1
(p) SELECT k AS v FROM t1 ORDER BY v DESC LIMIT 2
(kind, n) SELECT (k % 2) AS odd, count(*) FROM t1 GROUP BY odd ORDER BY odd
(w) SELECT k AS n FROM t1 WHERE alias.n > 1
(n) SELECT k FROM t1 UNION ALL SELECT v FROM t2 ORDER BY k DESC LIMIT 2
(x, y) SELECT * FROM t1 ORDER BY k DESC LIMIT 2
(x, y) SELECT k AS p, sum(v) AS q FROM t1 GROUP BY p HAVING q > 1 ORDER BY q DESC
(x) WITH c AS (SELECT k AS z FROM t1) SELECT z FROM c ORDER BY z DESC
(x) VALUES (1), (2)
(v, y) SELECT k AS a, k + 1 AS b FROM t1 WHERE b > 2 QUALIFY row_number() OVER (ORDER BY b) = 1
(x) SELECT DISTINCT ON (z) k % 2 AS z, k FROM t1 ORDER BY z, k DESC
(a, b, c) SELECT k AS c, v AS b, w AS a FROM t1 ORDER BY a DESC, b, c
(v) SELECT w AS k FROM t1 ORDER BY k DESC
(k) SELECT v AS x FROM t1 WHERE k > 1 AND x < 3
(p) SELECT k AS x FROM t1 UNION BY NAME SELECT v AS x FROM t2 ORDER BY x
"""

CAUGHT = """
SELECT a + 1 AS n FROM t ORDER BY b
SELECT a + 1 AS n, b FROM t WHERE b > 10
SELECT a + 1 AS n FROM t GROUP BY a, b ORDER BY b
SELECT a + 1 AS n, count(*) AS c FROM t GROUP BY a HAVING max(b) > 10 ORDER BY max(b)
SELECT list_transform(l, lambda n: n + b) AS r FROM t
SELECT list_transform(l, lambda n: list_transform(l, lambda m: n + m + b)) AS r FROM t
SELECT list_transform(l, lambda x: x + p) AS r FROM t, t2, (SELECT 10 AS p) AS x
SELECT a, (SELECT max(w) FROM u WHERE k = a) AS r FROM t
SELECT a, (SELECT max(w) FROM u WHERE k = t.a AND w < b) AS r FROM t
SELECT t.a, x.q FROM t, (SELECT k AS n, w AS q FROM u) AS x WHERE t.b > x.q
SELECT a, q FROM t, (SELECT k AS n, w AS q FROM u) AS x WHERE b > q
SELECT n.a FROM t AS n WHERE n.b > 10
SELECT n.l FROM t AS n WHERE b > 10
SELECT (s).x AS r, s.y AS r2 FROM t WHERE b > 10
WITH n AS (SELECT 1 AS one) SELECT a, one FROM t, n WHERE b > 10
SELECT a FROM t WHERE b IN (SELECT k AS n FROM u)
SELECT DISTINCT ON (b) a AS n FROM t ORDER BY b
SELECT a AS n, b + 1 AS p FROM t WHERE b > 10 ORDER BY b DESC
SELECT a AS n FROM t UNION ALL SELECT w FROM u ORDER BY n
SELECT sum(b) AS n FROM t
SELECT b, w FROM t JOIN u ON t.a = u.k AND b > w ORDER BY b, w
SELECT [n + b for n in l] AS r FROM t
SELECT unnest(l) AS n, b FROM t
SELECT t.* FROM t WHERE b > 10
SELECT b FROM t ORDER BY b LIMIT 2
SELECT a FROM t, generate_series(1, 2) AS g (n) WHERE n < b
SELECT a FROM t, LATERAL (SELECT 1 AS n, b AS q) AS y WHERE q > 10 AND b > 10
SELECT t.s.x, s.y, (s).x AS q FROM t
SELECT count(t) FROM t
SELECT public.t.a, s2.t.z FROM t JOIN s2.t ON public.t.a = s2.t.a
SELECT public.t.a FROM t WHERE public.t.b > 20
SELECT * FROM t1 JOIN t2 USING (k)
SELECT k, t1.v, t2.v AS v2 FROM t1 FULL JOIN t2 USING (k) ORDER BY k
SELECT k FROM t1 JOIN t2 USING (k) WHERE k > 1
SELECT * EXCLUDE (v) REPLACE (k + 1 AS k) FROM t1
SELECT t1.* EXCLUDE (v), t2.v FROM t1 JOIN t2 ON t1.k = t2.k
SELECT * EXCLUDE (t1.v) FROM t1 JOIN t2 ON t1.k = t2.k
SELECT k, q FROM (SELECT * FROM t1) AS x, (SELECT v AS q FROM t2) AS y WHERE v > 10
SELECT v FROM (SELECT k, v FROM t1 UNION ALL SELECT * FROM t2) AS x ORDER BY v
WITH c (p, q) AS (SELECT * FROM t1) SELECT q FROM c
SELECT row_number() OVER (ORDER BY v) AS v2, k FROM t1 ORDER BY k
SELECT sum(v) AS v FROM t1 GROUP BY k ORDER BY v
SELECT v FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.k = t1.k AND v > 0)
SELECT one FROM t1, (SELECT 1 AS one) AS x
SELECT k + 1 AS one, one * 2 AS two FROM t1
SELECT k, one FROM t1, LATERAL (SELECT t1.v AS one) x WHERE one > 5
SELECT x.p, x.q FROM t1 AS x (p, q) WHERE x.q > 10
SELECT p FROM t2 AS x (p) WHERE v > 0
(p) SELECT a + 1 FROM t ORDER BY b
(p, n) SELECT a + 1, a FROM t ORDER BY b
(one) SELECT k FROM t1 ORDER BY v DESC
SELECT pair.x, pair.y FROM pair(2)
SELECT pair.*, t1.k FROM t1, pair(t1.v)
SELECT * EXCLUDE (pair.x) FROM pair(2), t2
SELECT upto, upto.upto + 1 AS n FROM upto(2)
SELECT * FROM upto(2)
SELECT t1.k, (SELECT max(upto.upto) FROM upto(t1.k)) AS n FROM t1
SELECT s2.t.z, pair.y, twice.i FROM s2.t, pair(3), twice(2)
SELECT x, i FROM pair(3), twice(2) WHERE i < x
SELECT COLUMNS(*) FROM t1
SELECT COLUMNS('^[kv]$') + 1 FROM t1
SELECT max(COLUMNS(*)) FROM t1
SELECT greatest(*COLUMNS(*)) AS g FROM t1
SELECT * RENAME (k AS kk) FROM t1
SELECT * FROM t1 NATURAL JOIN u
SELECT * FROM t1 NATURAL LEFT JOIN u ORDER BY k
SELECT * FROM t1 UNION ALL BY NAME SELECT * FROM u
SELECT * FROM t1 UNION ALL SELECT * FROM t2
SELECT a, s.* FROM t
SELECT a, (s).* FROM t
SELECT s.* EXCLUDE (x) FROM t
SELECT unnest(s) FROM t
SELECT * FROM t1 WHERE k IN (SELECT k FROM (SELECT * FROM u))
SELECT column_name, column_type FROM (DESCRIBE t1)
SELECT column_name, min, max FROM (SUMMARIZE t1)
SELECT * FROM t1 PIVOT (max(v) FOR k IN (1, 2))
SELECT * FROM t1 UNPIVOT (val FOR name IN (COLUMNS(*)))
SELECT * FROM t1 MATCH_RECOGNIZE (ORDER BY k MEASURES count(*) AS c ALL ROWS PER MATCH PATTERN (up+) DEFINE up AS up.k > 0)
SELECT * FROM twice(3) WHERE i > 0
SELECT * FROM twice(3) AS x (p, q) ORDER BY p
SELECT * FROM t1, twice(t1.k)
SELECT * FROM pair(2) WITH ORDINALITY
SELECT * EXCLUDE (ordinality) FROM pair(2) WITH ORDINALITY AS x (p, q)
SELECT * FROM query('SELECT * FROM t1')
SELECT * FROM query_table('t1')
SELECT q.id FROM t AS x, u, GRAPH_TABLE (g MATCH (x IS p) WHERE x.id < b COLUMNS (x.id)) AS q
SELECT x.n, q.id FROM t, (SELECT k AS n FROM u) AS x, GRAPH_TABLE (g MATCH (n IS p WHERE n.id > 1) COLUMNS (n.id)) AS q
(p, n) SELECT a AS x, (SELECT max(q.i) FROM GRAPH_TABLE (g MATCH (x IS p) COLUMNS (x.id AS i)) AS q) FROM t
SELECT w, y.id, y.distance FROM u, t, GRAPH_TABLE (shortest_paths(g, sources := id < b) MATCH (k) COLUMNS (k.id, k.distance)) AS y
SELECT q.c, u.w FROM u, GRAPH_TABLE (connected_components(g, vertex_labels := p, result := k) MATCH (w IS p WHERE w.k < u.k) COLUMNS (w.k AS c)) AS q
SELECT w, density FROM u, density(g, directed := false)
SELECT modularity, a FROM t, modularity(connected_components(g), community := p.id % 2 + component)
"""

WHOLE_ROWS = """
SELECT struct_extract_at(t, 1) AS r1, struct_extract_at(t, 2) AS r2 FROM t WHERE b > 10
SELECT t1 FROM t1
SELECT to_json(t1)::text AS r FROM t1
SELECT *, to_json(t2)::text AS r FROM t2
SELECT x.k, count(x) AS n, x.* EXCLUDE (k), max(x::text) AS m FROM t2 AS x GROUP BY ALL
"""

CAUGHT_TABLES = [
    "CREATE TABLE t (a int, b int, l int[], s struct(x int, y int))",
    "INSERT INTO t VALUES (1, 30, [1, 2], {'x': 1, 'y': 2}), (2, 20, [3], {'x': 3, 'y': 4}), (3, 10, NULL, NULL)",
    "CREATE TABLE u (k int, a int, w int)",
    "INSERT INTO u VALUES (1, 100, 5), (2, 200, 4), (2, 300, 3), (20, 1, 1)",
    "CREATE TABLE t1 (k int PRIMARY KEY, v int)",
    "INSERT INTO t1 VALUES (1, 10), (2, 20)",
    "CREATE TABLE t2 (k int, v int)",
    "INSERT INTO t2 VALUES (1, 100), (2, 200)",
    "CREATE SCHEMA s2",
    "CREATE TABLE s2.t (a int, z int)",
    "INSERT INTO s2.t VALUES (1, 7)",
    "CREATE TABLE p (id int PRIMARY KEY)",
    "INSERT INTO p VALUES (1), (15), (25)",
    "CREATE PROPERTY GRAPH g VERTEX TABLES (p PROPERTIES (id, id + 1 AS n, id + 2 AS q, id + 3 AS a))",
    "CREATE FUNCTION pair(n int) RETURNS TABLE (x int, y int) LANGUAGE sql AS 'SELECT n, n + 1'",
    "CREATE FUNCTION upto(n int) RETURNS SETOF int LANGUAGE sql AS 'SELECT generate_series(1, n)'",
    "CREATE MACRO twice(n) AS TABLE SELECT i, i * 2 AS j FROM range(n) r(i)",
]

RENAMES = [
    [
        "ALTER TABLE t RENAME COLUMN b TO n",
        "ALTER TABLE t1 RENAME COLUMN v TO one",
        "ALTER TABLE t2 RENAME COLUMN k TO v9",
        "ALTER TABLE t2 RENAME COLUMN v TO k",
        "ALTER FUNCTION pair(int) RENAME TO t1",
        "ALTER FUNCTION upto(int) RENAME TO pair",
    ],
    [
        "ALTER TABLE t RENAME COLUMN a TO m",
        "ALTER TABLE t RENAME COLUMN b TO q",
        "ALTER TABLE t RENAME TO tt",
        "ALTER TABLE tt RENAME COLUMN s TO tt",
        "ALTER TABLE u ADD COLUMN b int",
        "ALTER TABLE u ADD COLUMN one int",
        "ALTER TABLE t1 RENAME TO t9",
        "ALTER TABLE t2 RENAME TO t1",
        "ALTER SCHEMA s2 RENAME TO s3",
        "ALTER FUNCTION upto(int) RENAME TO upto9",
        "ALTER TABLE s3.t RENAME TO pair",
    ],
    [
        "ALTER TABLE t1 RENAME COLUMN k TO x",
        "ALTER TABLE t1 RENAME COLUMN v TO k",
        "ALTER TABLE t1 RENAME COLUMN x TO v",
        "ALTER TABLE t RENAME COLUMN a TO x",
        "ALTER TABLE t RENAME COLUMN b TO a",
        "ALTER TABLE t RENAME COLUMN l TO u",
        "ALTER TABLE u RENAME COLUMN w TO q",
        "ALTER TABLE u RENAME COLUMN k TO w",
        "ALTER TABLE s2.t RENAME COLUMN z TO b",
        "ALTER FUNCTION twice RENAME TO pair9",
        "ALTER FUNCTION pair(int) RENAME TO density",
        "ALTER FUNCTION upto(int) SET SCHEMA s2",
    ],
]

NEW_COLUMNS = [
    [f"ALTER TABLE {table} ADD COLUMN {column} int DEFAULT {value}"
     for table, columns in (("t", {"n": 9, "k": 1, "w": 1, "q": 9, "one": 9}), ("u", {"b": 1, "v": 10, "i": 9}),
                            ("t1", {"a": 100, "one": 9, "w": 9, "x": 9}), ("t2", {"one": 9, "p": 9, "w": 9}),
                            ("s2.t", {"b": 9, "k": 9}))
     for column, value in columns.items()],
    [
        "CREATE OR REPLACE TABLE t AS SELECT s, 9 AS n, l, b, a FROM t",
        "CREATE OR REPLACE TABLE u AS SELECT w, 9 AS b, a, k FROM u",
        "CREATE OR REPLACE TABLE t1 AS SELECT v, k FROM t1",
        "CREATE OR REPLACE TABLE t2 AS SELECT v, 9 AS one, k FROM t2",
        "CREATE OR REPLACE TABLE s2.t AS SELECT z, 9 AS b, a FROM s2.t",
    ],
]

TRIGGER_TABLES = [
    "CREATE TABLE p (k int PRIMARY KEY, v int, w text)",
    "INSERT INTO p VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')",
    "CREATE TABLE q (k int, v int)",
    "INSERT INTO q VALUES (1, 5), (4, 6)",
    "CREATE TABLE log (n int, m text DEFAULT 'none')",
]

ROW_TRIGGERS = """
INSERT INTO log VALUES (new.x, new.y)
INSERT INTO log VALUES (new.x / 2, new.y || '!'), (new.x % 2, DEFAULT)
INSERT INTO log SELECT v, w FROM p WHERE k < new.x ORDER BY v DESC LIMIT 1
INSERT INTO log WITH c AS (SELECT k + new.x AS n FROM q) SELECT n, 'c' FROM c
INSERT INTO p VALUES (new.x, 9, 'new'), (1, 8, 'old') ON CONFLICT DO NOTHING
DELETE FROM p WHERE k = new.x - 6
DELETE FROM p USING q WHERE p.k = q.k AND q.v < new.x
"""

STATEMENT_TRIGGERS = """
INSERT INTO log VALUES (1, 'a'), (2, 'b'), (3, 'c') ORDER BY 1 DESC LIMIT 1
INSERT INTO log (n) VALUES (1), (2), (3) LIMIT 1 OFFSET 2
INSERT INTO log (m, n) (VALUES ('z', 1), ('y', 2)) ORDER BY 1 LIMIT 1
INSERT INTO log (n) SELECT k FROM p ORDER BY k DESC LIMIT 2
INSERT INTO log (n) SELECT k FROM p UNION ALL SELECT v FROM q ORDER BY 1 DESC LIMIT 2
INSERT INTO log (n) (SELECT k FROM p) UNION (SELECT v FROM q)
INSERT INTO log (n) VALUES (7) UNION ALL VALUES (8)
INSERT INTO log DEFAULT VALUES
INSERT INTO log VALUES (DEFAULT, DEFAULT), (5, DEFAULT)
INSERT INTO log SELECT count(*), string_agg(y, ',' ORDER BY x DESC) FROM fresh
INSERT INTO p AS o SELECT x - 6, x, y FROM fresh ON CONFLICT (k) DO UPDATE SET v = o.v + excluded.v, w = excluded.w WHERE o.k < 2
INSERT OR REPLACE INTO p VALUES (2, 9, 'replaced')
UPDATE p SET v = fresh.x, w = fresh.y FROM fresh WHERE fresh.x = p.k + 6
UPDATE p AS o SET (v, w) = (o.k * 10, 'multi') FROM q WHERE o.k = q.k
UPDATE p SET v = (SELECT max(v) FROM q) / 2 WHERE EXISTS (SELECT 1 FROM q WHERE q.k = p.k)
UPDATE p SET w = DEFAULT WHERE k IN (SELECT k FROM q) OR w ~ '^c'
DELETE FROM p AS o WHERE o.w LIKE 'b!_%' ESCAPE '!' OR o.v % 3 = 0
MERGE INTO p USING q ON p.k = q.k WHEN MATCHED THEN UPDATE SET v = q.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (q.k, q.v)
MERGE INTO p AS o USING (SELECT 1 AS k, 'm' AS w) AS i ON o.k = i.k WHEN MATCHED AND o.v > 0 THEN DELETE WHEN NOT MATCHED BY SOURCE AND o.k = 3 THEN UPDATE SET w = 'left' WHEN NOT MATCHED THEN DO NOTHING
MERGE INTO p USING q USING (k) WHEN MATCHED THEN UPDATE SET v = q.v + 1
MERGE INTO p USING q ON p.k = q.k WHEN MATCHED THEN UPDATE BY NAME WHEN NOT MATCHED THEN INSERT BY NAME
MERGE INTO p AS o USING (SELECT k + 2 AS k, 'n' AS w FROM q) AS s ON o.k = s.k WHEN MATCHED THEN UPDATE BY NAME WHEN NOT MATCHED THEN INSERT BY NAME
"""

TRIGGER_RENAMES = [
    "ALTER TABLE p RENAME COLUMN v TO n",
    "ALTER TABLE p RENAME COLUMN w TO v",
    "ALTER TABLE q RENAME COLUMN v TO w",
    "ALTER TABLE log RENAME COLUMN n TO v",
    "ALTER TABLE log RENAME COLUMN m TO n",
    "ALTER TABLE q RENAME TO q9",
]

OTHERS = [
    "CREATE TABLE o1 (a int DEFAULT 10 / 3, b text COLLATE \"C\" CHECK (b ~ '^[a-z]+$'), c text CHECK (c NOT LIKE '#%' ESCAPE '!'), "
    "h int GENERATED ALWAYS AS (a / 2) STORED, x double precision DEFAULT \"/\"(7, 2), CHECK (a // 2 >= 0 OR a IS NULL))",
    "CREATE DOMAIN dcode AS text COLLATE \"C\" CHECK (VALUE SIMILAR TO '[a-z]+')",
    "CREATE DOMAIN dshort AS dcode CHECK (length(VALUE) < 5)",
    "CREATE TABLE o2 (a dcode, b dshort, c dcode COLLATE nocase, j jsonb DEFAULT ('{\"a\":{\"b\":1}}'::jsonb #> '{a}'))",
    "CREATE INDEX o2_path ON o2 ((j #>> '{b}'))",
    "CREATE MACRO m1(x, y := 2) AS CASE WHEN x ~* '^A' THEN lower(x) WHEN x LIKE 'b!_%' ESCAPE '!' THEN 'b' ELSE y::text END",
    "CREATE MACRO m2(x) AS list_transform(x, lambda e: e / 2 + 1)",
    "CREATE MACRO m3(n) AS TABLE SELECT k, v / n AS part FROM q ORDER BY v DESC LIMIT 1",
    "CREATE FUNCTION f1(x int, y int DEFAULT 7 / 2) RETURNS int LANGUAGE sql AS 'SELECT x / y'",
    "CREATE FUNCTION f2(x text) RETURNS boolean LANGUAGE sql RETURN x SIMILAR TO '(a|b)%' ESCAPE '#'",
    "CREATE VIEW o3 AS SELECT m1('Abc') AS r1, m1('b_c') AS r2, m1('z') AS r3, m2([5, 9]) AS r4, f1(9) AS r5, f1(9, 2) AS r6, f2('bcd') AS r7",
    "CREATE VIEW o4 AS SELECT * FROM m3(2)",
]


def lines(text):
    return [line for line in text.strip().split("\n") if line]


def differ(one, other):
    t.expect(f"SELECT count(*) AS differ FROM ((SELECT * FROM {one} EXCEPT ALL SELECT * FROM {other}) UNION ALL "
             f"(SELECT * FROM {other} EXCEPT ALL SELECT * FROM {one})) AS d", ["differ"], [[0]])


def begin(statements):
    a, b = DATABASE.format("a"), DATABASE.format("b")
    t.statement(f"CREATE DATABASE {a}")
    t.statement(f"USE {a}")
    for statement in statements:
        t.statement(statement)
    return a, b


def end(*databases):
    t.statement(f"USE {HOME}")
    for database in databases:
        t.statement(f"DROP DATABASE {database}")


def views(queries, first=0):
    names = []
    for i, query in enumerate(queries, first):
        columns = ""
        if query.startswith("(") and not query.startswith("(SELECT"):
            columns, query = query[:query.index(")") + 1] + " ", query[query.index(")") + 2:]
        t.statement(f"CREATE VIEW v{i} {columns}AS {query}")
        names.append(f"v{i}")
    return names


def read_back(name):
    return f"query(pg_get_viewdef('{name}'::regclass))"


def copy(a, b):
    t.statement(f"EXPORT DATABASE '${{__TEST_DIR__}}/{b}'")
    t.statement(f"CREATE DATABASE {b}")
    t.statement(f"USE {b}")
    t.statement(f"IMPORT DATABASE '${{__TEST_DIR__}}/{b}'")
    for table, name, text in (("pg_views", "schemaname || '.' || viewname", "definition"),
                              ("pg_indexes", "indexname", "indexdef")):
        t.expect(f"SELECT * FROM (SELECT {name} AS name, {text} AS written FROM {a}.pg_catalog.{table}) x FULL JOIN "
                 f"(SELECT {name} AS name, {text} AS read FROM {b}.pg_catalog.{table}) y USING (name) "
                 "WHERE written IS DISTINCT FROM read", ["name", "written", "read"], [])
    columns = ("SELECT table_schema, table_name, column_name, ordinal_position, data_type, column_default, "
               "generation_expression FROM {}.information_schema.columns "
               "WHERE table_schema NOT IN ('pg_catalog', 'information_schema')")
    t.expect(f"({columns.format(a)} EXCEPT {columns.format(b)}) UNION ALL ({columns.format(b)} EXCEPT {columns.format(a)})",
             ["table_schema", "table_name", "column_name", "ordinal_position", "data_type", "column_default",
              "generation_expression"], [])
    t.statement(f"EXPORT DATABASE '${{__TEST_DIR__}}/{b}_again'")
    script = "SELECT unnest(string_split(content, E'\\n')) AS line FROM read_text('${{__TEST_DIR__}}/{}/schema.sql')"
    t.expect(f"({script.format(b)} EXCEPT {script.format(b + '_again')}) UNION ALL "
             f"({script.format(b + '_again')} EXCEPT {script.format(b)})", ["line"], [])


for title, queries in (("Operators and expressions.", OPERATORS), ("Clauses and relations.", CLAUSES)):
    for batch in t.parts(lines(queries), 40):
        t.section(title)
        a, b = begin(TABLES)
        names = views(batch)
        for name in names:
            differ(name, read_back(name))
        copy(a, b)
        for name in names:
            differ(f"{a}.public.{name}", f"{b}.public.{name}")
        end(a, b)

for title, changes in ([("Names that were taken already.", renames) for renames in RENAMES] +
                       [("Columns that came later.", columns) for columns in NEW_COLUMNS]):
    t.part()
    t.section(title)
    a, b = begin(CAUGHT_TABLES)
    names = views(lines(CAUGHT))
    rows = views(lines(WHOLE_ROWS), len(names))
    for name in names:
        t.statement(f"CREATE TABLE {name}_before AS SELECT * FROM {name}")
    for change in changes:
        t.statement(change)
    for name in names:
        differ(name, f"{name}_before")
        differ(read_back(name), f"{name}_before")
    for name in rows:
        differ(name, read_back(name))
    copy(a, b)
    for name in names + rows:
        differ(f"{a}.public.{name}", f"{b}.public.{name}")
    end(a, b)

for renames in ([], TRIGGER_RENAMES):
    t.part()
    t.section("Triggers.")
    a, b = begin(TRIGGER_TABLES)
    c = DATABASE.format("c")
    triggers = [("FOR EACH ROW", body) for body in lines(ROW_TRIGGERS)] + [
        ("REFERENCING NEW TABLE AS fresh FOR EACH STATEMENT", body) for body in lines(STATEMENT_TRIGGERS)]
    for i, (level, body) in enumerate(triggers):
        t.statement(f"CREATE TABLE e{i} (x int, y text)")
        t.statement(f"CREATE TRIGGER g{i} AFTER INSERT ON e{i} {level} {body}")
    copy(a, b)
    if renames:
        t.statement(f"USE {a}")
        for rename in renames:
            t.statement(rename)
        copy(a, c)
    databases = [a, b, c] if renames else [a, b]
    for i in range(len(triggers)):
        for database in databases:
            t.statement(f"USE {database}")
            t.statement(f"INSERT INTO e{i} VALUES (7, 'two'), (8, 'three')")
        for database in databases[1:]:
            q = "q9" if renames else "q"
            for one, other in (("p", "p"), (q, q if database == c else "q"), ("log", "log")):
                differ(f"{a}.public.{one}", f"{database}.public.{other}")
        for database in databases:
            t.statement(f"USE {database}")
            t.statement("DELETE FROM p")
            t.statement("INSERT INTO p VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')")
            t.statement("DELETE FROM log")
    end(*databases)

t.part()
t.section("Defaults, checks, generated columns, domains, macros and functions.")
a, b = begin(TRIGGER_TABLES + OTHERS)
copy(a, b)
for database in (a, b):
    t.statement(f"USE {database}")
    t.statement("INSERT INTO o1 (b, c) VALUES ('abc', 'd')")
    t.expect("SELECT a, h, x FROM o1", ["a", "h", "x"], [[3, 1, 3.5]])
    for table, column, value in (("o1", "b", "ABC"), ("o1", "c", "#abc"), ("o2", "b", "toolong")):
        t.error(f"INSERT INTO {table} ({column}) VALUES ('{value}')", "violates check constraint")
    t.expect("SELECT * FROM o3", ["r1", "r2", "r3", "r4", "r5", "r6", "r7"], [["abc", "b", 2, "{3,5}", 3, 4, "t"]])
    t.expect("SELECT * FROM o4", ["k", "part"], [[4, 3]])
    t.expect("SELECT attname, attcollation::regcollation AS collation FROM pg_attribute WHERE attrelid = 'o2'::regclass "
             "AND attnum BETWEEN 1 AND 3 ORDER BY attnum", ["attname", "collation"],
             [["a", '"C"'], ["b", '"C"'], ["c", "nocase"]])
end(a, b)

t.write()
