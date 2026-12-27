"""Indexes of the PostgreSQL extension pg_serenedb on text and vectors: SereneDB holds them, and the
searches on them find what PostgreSQL finds without an index, or fail with the reason."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path
from typing import Iterator

import psycopg
import pytest
from pg_serenedb_harness import Servers, Session

WORDS = ["backup", "restore", "restored", "databases", "query", "index", "vector", "failover", "snapshot", "the", "how"]
TABLES = f"""
    CREATE FUNCTION words(seed int, n int, kinds int) RETURNS text LANGUAGE sql IMMUTABLE AS $$
      SELECT string_agg((ARRAY{WORDS})[1 + (hashint4(seed * 100 + i) & 1023) % kinds], ' ' ORDER BY i)
      FROM generate_series(1, n) i $$;
    CREATE TABLE articles (id int PRIMARY KEY, gone int, lang text, title text, body text);
    INSERT INTO articles SELECT i, i, (ARRAY['en', 'de'])[i % 2 + 1], words(i, 6, 9), words(-i, 8, 11) FROM generate_series(1, 600) i;
    INSERT INTO articles VALUES (601, 1, NULL, NULL, NULL), (602, 1, 'en', '', ''), (603, 1, 'de', 'Größe 1-2', 'don''t (x) 100% a:b');
    CREATE VIEW pages AS SELECT id AS page, body AS words, lang FROM articles WHERE id > 100;
    CREATE TABLE posts (id int, gone int, body text) PARTITION BY RANGE (id);
    CREATE TABLE posts_1 PARTITION OF posts FOR VALUES FROM (0) TO (300);
    CREATE TABLE posts_2 (body text, gone int, id int NOT NULL);
    ALTER TABLE posts ATTACH PARTITION posts_2 FOR VALUES FROM (300) TO (1000);
    INSERT INTO posts SELECT id, gone, body FROM articles;
    ALTER TABLE posts DROP COLUMN gone;
    CREATE TABLE secrets (id int PRIMARY KEY, body text);
    CREATE TABLE found (id int, body text);
    CREATE INDEX ON articles USING inverted (id, lang, title english, body english);
    CREATE INDEX ON articles USING inverted (lower(title) simple);
    CREATE INDEX ON posts USING inverted (id, body english)"""

TO_TSQUERY = ("backup & restore", "back:*", "restor:*", "backup | restore & query", "(backup | restore) & query",
              "!backup", "backup & !restore", "backup | !restore", "!backup & !restore", "!(backup | restore)", "!!backup",
              "the & backup", "the", "backup | the", "backup & (restore | !query)", "Größe", "100 & x", "''1-2'' | don")
PHRASES = ("backup <-> restore", "backup <2> restore", "query <-> index <-> vector", "''backup restored''", "backup <-> rest:*",
           "query <-> index | !(vector <2> restore)")
SEARCHES = (
    "body @@ websearch_to_tsquery('backup restore')",
    "body @@ websearch_to_tsquery('english', 'how to restore the backup')",
    "title @@ websearch_to_tsquery('\"backup restore\"')",
    "body @@ websearch_to_tsquery('backup -restore')",
    "body @@ websearch_to_tsquery('failover OR snapshot')",
    "body @@ websearch_to_tsquery('the')",
    "body @@ websearch_to_tsquery('')",
    "body @@ websearch_to_tsquery('backup & restore')",
    "body @@ plainto_tsquery('english', 'restoring the database')",
    "title @@ phraseto_tsquery('query index')",
    "title @@ phraseto_tsquery('english', 'restored databases')",
    "body @@ (websearch_to_tsquery('backup') || websearch_to_tsquery('vector'))",
    "body @@ (websearch_to_tsquery('backup') && !!to_tsquery('vector'))",
    "NOT body @@ websearch_to_tsquery('backup')",
    "title @@ websearch_to_tsquery('backup') OR body @@ websearch_to_tsquery('vector index')",
    "lang = 'en' AND id < 300 AND body @@ websearch_to_tsquery('backup')",
    *(f"body @@ to_tsquery('{words}')" for words in TO_TSQUERY),
    *(f"title @@ to_tsquery('{words}')" for words in PHRASES),
)
STATEMENTS = (
    "SELECT lang, count(*) FROM articles WHERE body @@ {} GROUP BY lang",
    "SELECT a.id, b.id FROM articles a JOIN articles b ON b.id = a.id + 1 WHERE a.body @@ {} AND b.title @@ {}",
    "WITH a AS (SELECT id, body AS b FROM articles) SELECT id FROM a WHERE b @@ {}",
    "SELECT id FROM (SELECT * FROM articles WHERE id < 400) a WHERE body @@ {}",
    "SELECT page FROM pages WHERE words @@ {}",
    "SELECT id FROM articles WHERE body @@ {} UNION ALL SELECT id FROM posts WHERE body @@ {}",
    "SELECT count(*) FROM articles WHERE id IN (SELECT id FROM posts WHERE body @@ {})",
    "SELECT x, y FROM posts AS p(x, y) WHERE y @@ {}",
    "SELECT id, ts_headline('english', body, {}) FROM articles WHERE body @@ {}",
    "INSERT INTO found SELECT id, body FROM posts WHERE body @@ {} RETURNING id",
)

SEARCH = "body @@ websearch_to_tsquery('backup')"
CANNOT_RUN = (
    (f"UPDATE articles SET title = 'x' WHERE {SEARCH}", "it changes or locks rows"),
    (f"SELECT id FROM articles WHERE {SEARCH} FOR UPDATE", "it changes or locks rows"),
    (f"SELECT id FROM articles JOIN secrets USING (id) WHERE articles.{SEARCH}", "table secrets isn't copied"),
    ("SELECT id FROM articles WHERE body @@ 'backup & restore'::tsquery", "a search takes the words from"),
    ("SELECT id FROM articles WHERE body @@ to_tsquery('backup:A')", "SereneDB searches for words without weights"),
    ("SELECT id FROM articles WHERE body @@ to_tsquery('(backup | restore) <-> query')", "<-> joins only words"),
    (f"SELECT id FROM articles WHERE {SEARCH} AND ctid IS NOT NULL", "it reads whole rows or system columns"),
    (f"SELECT id, bm25(posts.tableoid, 2, 0.5) FROM posts WHERE {SEARCH}", "partitioned table has other parameters"),
    ("SELECT bm25(articles.tableoid) FROM articles WHERE upper(body) @@ 'x'", "an expression has no inverted index"),
    ("SELECT bm25(articles.tableoid) FROM articles WHERE lang @@ 'en'", "column lang has no inverted index with an operator class"),
)

INDEXES = (
    ("articles USING inverted (body english) WITH (fillfactor = 70)", "an inverted index has no storage parameters"),
    ("articles USING inverted (body english) INCLUDE (id)", "does not support included columns"),
    ("articles USING inverted (id english)", "does not accept data type integer"),
    ("articles USING inverted (body hnsw (metric = 'l2'))", "a vector index needs a column of type vector(n)"),
    ("articles USING inverted (body hnsw (lists = 5))", 'unrecognized parameter "lists"'),
)


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    servers = Servers(tmp_path_factory.mktemp("servers"))
    try:
        servers.start()
        yield servers
    finally:
        servers.close()


def _database(servers: Servers, name: str, tables: str = TABLES, publication: str = "FOR TABLE articles, posts") -> Session:
    servers.create(name, tables, publication)
    return servers.session(name)


def _in_postgres(search: str) -> str:
    return re.sub(r"(\w+_tsquery)\('(?!english)", r"\1('english', '", re.sub(r"([\w.]+) @@", r"to_tsvector('english', \1) @@", search))


def _finds_the_same(session: Session, query: str) -> None:
    if not query.startswith("INSERT"):
        assert session.where(query) == "SereneDB", query
    assert sorted(session.run(query), key=repr) == sorted(session.run(_in_postgres(query)), key=repr), query


def _indexes(servers: Servers, database: str, table: str) -> list[str]:
    return [definition.decode().split(" USING ")[1] for (definition,) in servers.on_serenedb(
        database, f"SELECT indexdef FROM pg_indexes WHERE tablename = '{table}' AND indexname NOT LIKE '%pkey' ORDER BY indexname")]


def test_text_search(servers: Servers) -> None:
    session = _database(servers, "words")
    for search in SEARCHES:
        for table in ("articles", "posts") if "title" not in search and "lang" not in search else ("articles",):
            _finds_the_same(session, f"SELECT id FROM {table} WHERE {search}")
    for statement in STATEMENTS:
        _finds_the_same(session, statement.replace("{}", "websearch_to_tsquery('english', 'backup restore')"))
    same = "SELECT id FROM articles WHERE {} ORDER BY id"
    assert session.run(same.format("body @@ 'backup restore'")) == session.run(same.format(SEARCHES[0]))
    assert session.run(same.format("lower(title) @@ 'the'")) == session.run(same.format("'the' = ANY (string_to_array(title, ' '))"))


def test_ranking(servers: Servers) -> None:
    session = _database(servers, "ranked")
    session.run("ALTER TABLE articles DROP COLUMN gone")
    ranked = f"SELECT id, bm25(articles.tableoid{{}}) FROM articles WHERE {SEARCH} ORDER BY 2 DESC, id LIMIT 20"
    for parameters in ("", ", 2, 0.5"):
        query = ranked.format(parameters)
        assert session.where(query) == "SereneDB"
        assert session.run(query) == servers.on_serenedb("ranked", query)
    assert session.run(ranked.format("")) != session.run(ranked.format(", 2, 0.5"))
    best = [row for row, in session.run(f"SELECT id FROM posts WHERE {SEARCH} ORDER BY bm25(posts.tableoid) DESC LIMIT 50")]
    in_order = session.run(f"SELECT bm25(p.tableoid) > 0 FROM posts p WHERE {SEARCH} ORDER BY bm25(p.tableoid) DESC LIMIT 50")
    assert len(set(best)) == 50 and set(in_order) == {(b"t",)}
    for mode in ("force_custom_plan", "force_generic_plan"):
        session.run(f"DEALLOCATE ALL; SET plan_cache_mode = {mode}")
        session.run("""PREPARE find(text, int) AS SELECT id FROM articles WHERE body @@ to_tsquery($1)
                       ORDER BY bm25(articles.tableoid) DESC, id LIMIT $2""")
        assert session.where("EXECUTE find('backup & rest:*', 7)") == "SereneDB"
        assert session.run("EXECUTE find('backup & rest:*', 7)") == servers.on_serenedb("ranked", """
            SELECT id FROM articles WHERE body @@ to_tsquery('backup AND rest*') ORDER BY bm25(tableoid) DESC, id LIMIT 7""")
        assert session.run("EXECUTE find('', 7)") == session.run("EXECUTE find(NULL, 7)") == []


def test_searches_that_cannot_run(servers: Servers) -> None:
    session = _database(servers, "never")
    query = f"SELECT count(*) FROM articles WHERE {SEARCH}"
    assert session.where(query) == "SereneDB"
    for statement, why in CANNOT_RUN:
        with pytest.raises(psycopg.errors.FeatureNotSupported, match=f"the search can't run in SereneDB: .*{re.escape(why)}"):
            session.run(statement)
    for outside in ("SELECT id, body @@ 'backup' FROM articles", "SELECT count(*) FILTER (WHERE body @@ 'backup') FROM articles",
                    "SELECT id FROM (SELECT * FROM articles LIMIT 400) a WHERE body @@ 'backup'"):
        with pytest.raises(psycopg.errors.FeatureNotSupported, match="can't run in SereneDB: TSQUERY expression evaluated outside"):
            session.run(outside)
    for begin in ("BEGIN; DELETE FROM articles WHERE id = 1", "BEGIN ISOLATION LEVEL REPEATABLE READ"):
        session.run(begin)
        with pytest.raises(psycopg.Error, match="the query can't run in SereneDB: th"):
            session.run(query)
        session.run("ROLLBACK")
    session.run(f"CREATE TEMP TABLE matching AS SELECT id FROM articles WHERE {SEARCH}")
    changed = session.run("UPDATE articles SET title = 'found' WHERE id IN (SELECT id FROM matching) RETURNING 1")
    assert [(str(len(changed)).encode(),)] == session.run(query) == session.run(
        "SELECT count(*) FROM articles WHERE title @@ 'found'")
    assert session.in_postgres(query) == session.run("SELECT count(*) FROM articles WHERE to_tsvector(body) @@ 'backup'::tsquery")
    session.run("CREATE INDEX extra ON articles USING inverted (body trigrams)")
    with pytest.raises(psycopg.errors.FeatureNotSupported, match="column body is in another inverted index, which doesn't"):
        session.run(query)
    session.run("DROP INDEX extra")
    assert session.where(query) == "SereneDB"
    with pytest.raises(psycopg.errors.FeatureNotSupported, match="ranks what a search in SereneDB finds"):
        session.in_postgres("SELECT bm25(articles.tableoid) FROM articles")
    session.run("SET pg_serenedb.max_wait = '200ms'; SET statement_timeout = '3s'")
    servers.on_serenedb("never", "DROP SUBSCRIPTION serenedb")
    with pytest.raises(psycopg.Error, match="the query can't run in SereneDB|statement timeout"):
        session.run(query)


def test_definitions(servers: Servers) -> None:
    session = _database(servers, "kept")
    catch_up = f"SELECT id FROM articles WHERE {SEARCH} LIMIT 1"
    for definition, why in INDEXES:
        with pytest.raises(psycopg.Error, match=re.escape(why)):
            session.run(f"CREATE INDEX ON {definition}")
    session.notes.clear()
    session.run("CREATE INDEX ON secrets USING inverted (body english)")
    assert [note for note in session.notes if "doesn't copy" in note] == [
        'SereneDB doesn\'t copy table "secrets", so queries don\'t use this index']
    session.run("ANALYZE articles")
    before = session.run("SELECT reltuples FROM pg_class WHERE relname = 'articles'")
    session.run("CREATE INDEX CONCURRENTLY patterns ON articles USING inverted (title trigrams) WHERE id > 10")
    assert session.run("SELECT reltuples FROM pg_class WHERE relname = 'articles'") == before
    session.run(catch_up)
    kept = ["inverted (id, lang, title english, body english)", "inverted (lower(title) simple)"]
    assert _indexes(servers, "kept", "articles") == [*kept, "inverted (title trigrams) WHERE (id > 10)"]
    assert _indexes(servers, "kept", "posts_1") == _indexes(servers, "kept", "posts_2") == ["inverted (id, body english)"]
    like = "SELECT id FROM articles WHERE title LIKE '%fail%'"
    assert session.same(like) == "SereneDB"
    session.run("ALTER INDEX patterns RENAME TO shapes; ALTER TABLE articles RENAME body TO text")
    session.run("BEGIN; DROP INDEX shapes; CREATE INDEX shapes ON articles USING inverted (lang); COMMIT")
    session.run(catch_up.replace("body", "text"))
    assert _indexes(servers, "kept", "articles") == [kept[0].replace("body", "text"), kept[1], "inverted (lang)"]
    session.run("""ALTER TABLE articles ADD COLUMN code text;
                   UPDATE articles SET code = 'ab-' || lang;
                   CREATE OPERATOR CLASS public.codes FOR TYPE text USING inverted AS STORAGE text;
                   CREATE INDEX coded ON articles USING inverted (code public.codes)""")
    session.run(catch_up.replace("body", "text"))
    assert _indexes(servers, "kept", "articles")[2:] == ["inverted (lang)"]
    servers.on_serenedb("kept", "CREATE TEXT SEARCH DICTIONARY codes AS split_text(case := 'upper') WITH (frequency)")
    session.run("DROP INDEX shapes")
    assert session.run("SELECT count(*) FROM articles WHERE code @@ 'EN'") == [(b"301",)]
    dump = subprocess.run([servers.bin / "pg_dump", "-h", "127.0.0.1", "-p", str(servers.port), "-U", "postgres", "kept"],
                          check=True, capture_output=True).stdout
    servers.session("postgres").run("CREATE DATABASE restored")
    subprocess.run([servers.bin / "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", str(servers.port), "-U",
                    "postgres", "restored"], input=dump, check=True, stdout=subprocess.DEVNULL)
    definitions = "SELECT pg_get_indexdef(indexrelid) FROM pg_index WHERE indrelid = 'articles'::regclass ORDER BY 1"
    assert servers.session("restored").run(definitions) == session.run(definitions)


def test_updates_stay_cheap(servers: Servers) -> None:
    session = _database(servers, "cheap")
    if int(session.run("SHOW server_version_num")[0][0]) < 160000:
        pytest.skip("PostgreSQL 15 has no index that lets it update a row in place")
    session.run("CREATE TABLE roomy (id int PRIMARY KEY, body text) WITH (fillfactor = 10); INSERT INTO roomy VALUES (1, 'a')")
    session.run("CREATE INDEX ON roomy USING inverted (body english)")
    session.run("BEGIN; UPDATE roomy SET body = 'b'")
    assert session.run("SELECT n_tup_hot_upd FROM pg_stat_xact_user_tables WHERE relname = 'roomy'") == [(b"1",)]
    session.run("ROLLBACK")
    for command in ("VACUUM FULL roomy", "REINDEX TABLE roomy", "CLUSTER roomy USING roomy_pkey", "VACUUM ANALYZE roomy"):
        session.run(command)


def test_vectors(servers: Servers) -> None:
    if not servers.session("postgres").run("SELECT FROM pg_available_extensions WHERE name = 'vector'"):
        pytest.skip("PostgreSQL has no pgvector")
    session = _database(servers, "near", """
        CREATE EXTENSION vector;
        CREATE TABLE points (id int PRIMARY KEY, lang text, body text, place vector(3), small halfvec(2), other vector(2),
                             free vector, thin sparsevec(3));
        INSERT INTO points SELECT i, (ARRAY['en', 'de'])[i % 2 + 1], (ARRAY['a backup', 'nothing'])[i % 3 / 2 + 1],
          ARRAY[sin(i), cos(i * 3), i / 400.0]::vector, ARRAY[i, sin(i)]::halfvec, ARRAY[i, 1]::vector,
          ARRAY[i]::vector, ('{1:' || i || '}/3')::sparsevec FROM generate_series(1, 300) i;
        CREATE INDEX ON points USING inverted (id, lang, body english, place hnsw (metric = 'cosine', m = 16),
                                               small ivf (metric = 'l2'))""", "FOR TABLE points")
    near = "SELECT id FROM points {} ORDER BY {} LIMIT 5"
    for order in ("place <=> '[1, 0.5, 0.25]'", "small <-> '[7, 0.1]'", "place <-> '[0.1, 0.2, 0.3]'",
                  "place <+> '[0.1, 0.2, 0.3]'", "place <#> '[0.1, 0.2, 0.3]'", "'[1, 0.5, 0.25]' <=> place",
                  "place <=> (SELECT place FROM points WHERE id = 42)"):
        for where in ("", "WHERE lang = 'en'", "WHERE id % 2 = 0 AND lang <> 'xx'"):
            assert session.same(near.format(where, order)) == "SereneDB", order
    exact = session.in_postgres(near.format("WHERE body LIKE '%backup%'", "place <=> '[1, 0.5, 0.25]'"))
    assert session.run(near.format("WHERE body @@ 'backups'", "place <=> '[1, 0.5, 0.25]'")) == exact
    assert session.where("SELECT id FROM points WHERE body @@ 'backups' ORDER BY other <-> '[1, 2]' LIMIT 5") == "SereneDB"
    distances = "SELECT place <=> '[1, 0.5, 0.25]' FROM points ORDER BY 1 LIMIT 5"
    assert session.where(distances) == "SereneDB"
    for (got,), (want,) in zip(session.run(distances), session.in_postgres(distances)):
        assert float(got or b"") == pytest.approx(float(want or b""), rel=1e-4)
    values = "SELECT id, place, small, other, free, place::text, sum(id) OVER (ORDER BY id) FROM points ORDER BY id"
    assert session.same(values) == "SereneDB"
    session.run("CREATE TABLE unindexed AS SELECT id, other FROM points; ALTER PUBLICATION serenedb ADD TABLE unindexed")
    for query, why in (("SELECT id FROM points ORDER BY other <-> '[1, 2]' LIMIT 5", "column other has no inverted index with hnsw or ivf"),
                       ("SELECT id, other <-> '[1, 2]' FROM unindexed", "column other has no inverted index with hnsw or ivf"),
                       ("SELECT id, thin FROM points", "sparsevec"),
                       ("SELECT array_agg(place ORDER BY id) FROM points", "array_agg"),
                       ("SELECT count(DISTINCT place) FROM points", "vector"),
                       ("SELECT place, count(*) FROM points GROUP BY place", "vector"),
                       ("SELECT id FROM points WHERE place = '[1, 2, 3]'", "vector_eq")):
        where = session.same(query)
        assert why in where, f"{query}\n{where}"
    session.run("DEALLOCATE ALL; SET plan_cache_mode = force_generic_plan")
    session.run("PREPARE near(vector) AS SELECT id FROM points ORDER BY place <=> $1 LIMIT 5")
    assert session.same("EXECUTE near('[1, 0.5, 0.25]')") == "SereneDB"
    session.run("INSERT INTO points (id, place) VALUES (1000, '[1, 0.5, 0.25]'), (1001, NULL)")
    assert session.run("EXECUTE near('[1, 0.5, 0.25]')")[0] == (b"1000",)
    for definition, why in (("place hnsw", "has no metric"), ("place hnsw (metric = 'far')", 'unknown metric "far"'),
                            ("free hnsw (metric = 'l2')", "a vector index needs"), ("thin hnsw (metric = 'l2')", "sparsevec")):
        with pytest.raises(psycopg.Error, match=why):
            session.run(f"CREATE INDEX ON points USING inverted ({definition})")
    session.run("SET pg_serenedb.max_wait = '200ms'")
    servers.on_serenedb("near", "DROP SUBSCRIPTION serenedb")
    assert session.same(near.format("", "place <=> '[1, 0.5, 0.25]'")).startswith("Postgres (")


def test_an_index_that_serenedb_refuses(servers: Servers, tmp_path: Path) -> None:
    session = _database(servers, "refused")
    session.run("CREATE FUNCTION half(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1 / 2'")
    session.run("CREATE INDEX halves ON articles USING inverted (half(id)); INSERT INTO articles VALUES (700, 1, 'en', 'a', 'backup')")
    assert session.same("SELECT count(*), max(id) FROM articles") == "SereneDB"
    assert _indexes(servers, "refused", "articles")[2:] == []
    log = (Path(servers.serenedb.log_path)).read_text(errors="replace")
    assert re.search(r"index \W*public\.halves\W*: .*half", log)
