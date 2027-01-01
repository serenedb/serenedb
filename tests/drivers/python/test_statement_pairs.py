"""Two sessions change the catalog at the same time, and the result is one that a
single session could have made.

A pair of the statements below runs twice in a row, in both orders, and then in
two sessions, one of them in an open transaction. The pairs are those that have
to do with each other and every statement with one that is a stranger to all,
with SDB_DRV_ALL_PAIRS=1 all of them. When both sessions win, what the
statements said and what the objects do afterwards has to be that of one of the
orders. A `COMMIT` may refuse what the statement would have refused had it come
second. When one loses, nothing of it may be left, and the two have to be
related: `changes` names what a statement changes, `needs` what it relies on,
`breaks` what it takes away from others that it hasn't seen. Two statements that
share nothing never stop each other. Under READ COMMITTED a statement that comes
after the other's commit gives what it gives in a row.
"""

from __future__ import annotations

import itertools
import os
import re
import threading
from dataclasses import dataclass

import psycopg

LOST = "40001"
SESSIONS = 6

BASE = """
CREATE TABLE t(a int CONSTRAINT t_pk PRIMARY KEY, b int DEFAULT 1, c text, n int DEFAULT 2)
INSERT INTO t VALUES (1, 10, 'one'), (2, 20, 'two')
CREATE TABLE p(id int PRIMARY KEY, n int)
INSERT INTO p VALUES (1, 1), (2, 2)
CREATE TABLE seen(a int)
CREATE FUNCTION f(x int) RETURNS int LANGUAGE SQL IMMUTABLE RETURN x + 1
CREATE FUNCTION g(x int DEFAULT 3) RETURNS int LANGUAGE SQL IMMUTABLE RETURN x * 2
CREATE MACRO m(x) AS x + 100
CREATE TYPE mood AS ENUM ('sad', 'ok')
CREATE DOMAIN d AS int
CREATE SEQUENCE sq
CREATE VIEW v AS SELECT a, b FROM t
CREATE INDEX tci ON t USING inverted(c)
CREATE SCHEMA {s}_2
"""


@dataclass(frozen=True)
class Statement:
    sql: str
    changes: str = ""
    needs: str = ""
    breaks: str = ""


STATEMENTS = {
    "view on t.a": Statement("CREATE VIEW v1 AS SELECT a FROM t", needs="t.a"),
    "view on t.b": Statement("CREATE VIEW v2 AS SELECT b FROM t", needs="t.a t.b"),
    "view on t.n": Statement("CREATE VIEW v7 AS SELECT n FROM t", needs="t.a t.n"),
    "view on all of t": Statement("CREATE VIEW v3 AS SELECT * FROM t", needs="t.a t.b t.c t.n"),
    "view on v": Statement("CREATE VIEW v4 AS SELECT b FROM v", needs="v"),
    "view on f": Statement("CREATE VIEW v5 AS SELECT f(a) AS x FROM t", needs="t.a f"),
    "view on m": Statement("CREATE VIEW v6 AS SELECT m(1) AS x", needs="m"),
    "replace v": Statement("CREATE OR REPLACE VIEW v AS SELECT a, b + 1 AS b FROM t", changes="v", needs="t.a t.b"),
    "rename v": Statement("ALTER VIEW v RENAME TO v_new", changes="v:header"),
    "drop v cascade": Statement("DROP VIEW v CASCADE", changes="v v:header", breaks="v"),
    "add column": Statement("ALTER TABLE t ADD COLUMN e int DEFAULT 7", changes="t t:layout",
                            breaks="t:rows t:type"),
    "drop b": Statement("ALTER TABLE t DROP COLUMN b CASCADE", changes="t t:header t:layout v v:header",
                        breaks="t.b t:type v"),
    "rename b": Statement("ALTER TABLE t RENAME COLUMN b TO b_new", changes="t", breaks="t:type"),
    "type of b": Statement("ALTER TABLE t ALTER COLUMN b TYPE bigint", changes="t t:layout",
                           breaks="t.b t:rows t:type"),
    "type of n": Statement("ALTER TABLE t ALTER COLUMN n TYPE bigint", changes="t t:layout",
                           breaks="t.n t:rows t:type"),
    "default of b": Statement("ALTER TABLE t ALTER COLUMN b SET DEFAULT 5", changes="t"),
    "b is not null": Statement("ALTER TABLE t ALTER COLUMN b SET NOT NULL", changes="t t:layout"),
    "check of b": Statement("ALTER TABLE t ADD CONSTRAINT t_ck CHECK (b > 0)", changes="t t:layout"),
    "b is unique": Statement("ALTER TABLE t ADD CONSTRAINT t_uq UNIQUE (b)", changes="t t:layout",
                             breaks="t.b:in place"),
    "drop the key": Statement("ALTER TABLE t DROP CONSTRAINT t_pk CASCADE", changes="t t:layout", breaks="t:key"),
    "rename t": Statement("ALTER TABLE t RENAME TO t_new", changes="t:header"),
    "comment on t": Statement("COMMENT ON TABLE t IS 'y'", changes="t:header"),
    "grant on t": Statement("GRANT SELECT ON t TO {r}1", changes="t:header", needs="r1"),
    "move t": Statement("ALTER TABLE t SET SCHEMA {s}_2", changes="t:header", needs="s2", breaks="t:schema"),
    "reference p": Statement("ALTER TABLE t ADD CONSTRAINT t_fk FOREIGN KEY (a) REFERENCES p(id)",
                             changes="t t:layout", needs="p p:rows"),
    "index on t.b": Statement("CREATE INDEX i1 ON t USING inverted(b)", changes="t:layout", needs="t.a t.b",
                              breaks="t.b:in place"),
    "index on f": Statement("CREATE INDEX i2 ON t USING inverted((f(b)))", changes="t:layout",
                            needs="t.a t.b f f:result", breaks="t.b:in place"),
    "drop index": Statement("DROP INDEX tci", changes="t:layout"),
    "trigger on t": Statement("CREATE TRIGGER trg AFTER INSERT ON t FOR EACH ROW INSERT INTO seen VALUES (NEW.a)",
                              needs="t.a"),
    "drop t": Statement("DROP TABLE t CASCADE", changes="t t:header t:layout v v:header",
                        breaks="t.a t.b t.c t.n t:rows t:type t:key t:schema v"),
    "replace t": Statement("CREATE OR REPLACE TABLE t(a int, b int, c text, n int)", changes="t t:header t:layout",
                           needs="t:type", breaks="t:rows t:key"),
    "insert": Statement("INSERT INTO t(a, b, c) VALUES (3, 30, 'three')", needs="t:rows"),
    "insert a null": Statement("INSERT INTO t(a, b, c) VALUES (4, NULL, 'four')", needs="t:rows"),
    "insert b again": Statement("INSERT INTO t(a, b, c) VALUES (5, 10, 'five')", needs="t:rows"),
    "update b": Statement("UPDATE t SET b = b + 1 WHERE a = 1", changes="row 1", needs="t:rows t.b:in place"),
    "delete": Statement("DELETE FROM t WHERE a = 2", changes="row 2", needs="t:rows"),
    "truncate": Statement("TRUNCATE t", changes="row 1 row 2", needs="t:rows"),
    "child of t": Statement("CREATE TABLE c1(id int, ta int REFERENCES t(a))", needs="t.a t:key"),
    "child of p": Statement("CREATE TABLE c2(id int REFERENCES p)", needs="p"),
    "drop p": Statement("DROP TABLE p CASCADE", changes="p", breaks="p"),
    "delete from p": Statement("DELETE FROM p WHERE id = 1", changes="row of p", needs="p", breaks="p:rows"),
    "table with mood": Statement("CREATE TABLE t1(x mood)", needs="mood"),
    "drop mood": Statement("DROP TYPE mood", changes="mood", breaks="mood"),
    "table with d": Statement("CREATE TABLE t2(x d, y int)", needs="d"),
    "default of d": Statement("ALTER DOMAIN d SET DEFAULT 9", changes="d"),
    "check of d": Statement("ALTER DOMAIN d ADD CONSTRAINT d_ck CHECK (VALUE > 0) NOT VALID", changes="d"),
    "drop d": Statement("DROP DOMAIN d", changes="d", breaks="d"),
    "table with rows of t": Statement("CREATE TABLE t3(x t)", needs="t.a t:type"),
    "table with keys": Statement("CREATE TABLE t4(x int PRIMARY KEY, y int UNIQUE, z serial)"),
    "table with f": Statement("CREATE TABLE t5(x int CHECK (f(x) > 0), y int DEFAULT f(1))", needs="f"),
    "function on t.b": Statement("CREATE FUNCTION f1() RETURNS bigint LANGUAGE SQL RETURN (SELECT count(b) FROM t)",
                                 needs="t.a t.b"),
    "macro on m": Statement("CREATE MACRO m1(x) AS m(x)", needs="m"),
    "body of f": Statement("CREATE OR REPLACE FUNCTION f(x int) RETURNS int LANGUAGE SQL IMMUTABLE RETURN x + 2",
                           changes="f", breaks="f:result"),
    "f gives bigint": Statement("CREATE OR REPLACE FUNCTION f(x int) RETURNS bigint LANGUAGE SQL IMMUTABLE RETURN x",
                                changes="f", breaks="f f:result"),
    "f is strict": Statement("ALTER FUNCTION f(int) STRICT", changes="f", breaks="f:result"),
    "drop f": Statement("DROP FUNCTION f(int) CASCADE", changes="f", breaks="f f:result"),
    "f calls g": Statement("CREATE OR REPLACE FUNCTION f(x int) RETURNS int LANGUAGE SQL IMMUTABLE RETURN g(x)",
                           changes="f", needs="g", breaks="f:result"),
    "g without default": Statement("CREATE OR REPLACE FUNCTION g(x int) RETURNS int LANGUAGE SQL IMMUTABLE RETURN x",
                                   changes="g", breaks="g"),
    "body of m": Statement("CREATE OR REPLACE MACRO m(x) AS x + 200", changes="m", breaks="m"),
    "sequence of b": Statement("ALTER SEQUENCE sq OWNED BY t.b", changes="sq", needs="t.a t.b t:schema"),
    "drop schema 2": Statement("DROP SCHEMA {s}_2", changes="s2", breaks="s2"),
    "table in schema 2": Statement("CREATE TABLE {s}_2.t6(a int)", needs="s2"),
    "drop role 1": Statement("DROP ROLE {r}1", changes="r1", breaks="r1"),
    "role 1 in 2": Statement("GRANT {r}2 TO {r}1", needs="r1", breaks="r2:member"),
    "role 2 in 1": Statement("GRANT {r}1 TO {r}2", needs="r1 r2:member"),
}

STRANGER = "table with keys"

SAYS = """
INSERT INTO t3 SELECT t FROM t RETURNING *
INSERT INTO t2(y) VALUES (1) RETURNING *
INSERT INTO t2 VALUES (-1)
INSERT INTO t1 VALUES ('ok') RETURNING *
INSERT INTO t4(x, y) VALUES (1, 1) RETURNING *
INSERT INTO t5(x) VALUES (1) RETURNING *
INSERT INTO t5(x) VALUES (-2)
INSERT INTO c1 VALUES (1, 1)
INSERT INTO c1 VALUES (1, 99)
INSERT INTO c2 VALUES (1)
INSERT INTO c2 VALUES (99)
INSERT INTO t(a) VALUES (50) RETURNING *
INSERT INTO t(a) VALUES (1)
SELECT * FROM t ORDER BY 1
SELECT * FROM t_new ORDER BY 1
SELECT * FROM {s}_2.t ORDER BY 1
SELECT a FROM seen ORDER BY 1
SELECT * FROM v ORDER BY 1
SELECT * FROM v_new ORDER BY 1
SELECT * FROM v1 ORDER BY 1
SELECT * FROM v2 ORDER BY 1
SELECT * FROM v3 ORDER BY 1
SELECT * FROM v4 ORDER BY 1
SELECT * FROM v5 ORDER BY 1
SELECT * FROM v6 ORDER BY 1
SELECT * FROM v7 ORDER BY 1
SELECT count(*) FROM i1 WHERE b = 20
SELECT count(*) FROM i2 WHERE f(b) = 21
SELECT count(*) FROM tci WHERE c = 'two'
SELECT f(1), f(NULL)
SELECT f1()
SELECT g()
SELECT g(1)
SELECT m(1)
SELECT m1(1)
SELECT has_table_privilege('{r}1', 't', 'SELECT')
SELECT pg_has_role('{r}1', '{r}2', 'MEMBER')
SELECT pg_has_role('{r}2', '{r}1', 'MEMBER')
SELECT pg_get_serial_sequence('t', 'b') IS NOT NULL
SELECT nextval('sq') > 0
DELETE FROM p WHERE id = 1
SELECT c.relname, c.relkind::text, n.nspname, pg_get_userbyid(c.relowner), c.relacl::text, obj_description(c.oid) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname LIKE '{s}%' ORDER BY 1, 3
SELECT table_name, column_name, ordinal_position, data_type, is_nullable, column_default FROM information_schema.columns WHERE table_schema LIKE '{s}%' ORDER BY 1, 3
SELECT conname, contype::text, pg_get_constraintdef(c.oid) FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace WHERE n.nspname LIKE '{s}%' ORDER BY 1, 3
"""


def _related(first: Statement, second: Statement) -> bool:
    def split(text: str) -> set[str]:
        return set(re.findall(r"row(?: of)? \w+|t\.b:in place|\S+", text))

    one, two = (tuple(map(split, (s.changes, s.needs, s.breaks))) for s in (first, second))
    return bool(one[0] & two[0] or one[1] & two[2] or one[2] & two[1])


class Pairs:
    """One schema and two sessions of a worker."""

    def __init__(self, server, number: int) -> None:
        self.schema = f"pairs{number}"
        self.role = f"pairs{number}_r"
        self.one, self.two = (psycopg.connect(server.dsn(), autocommit=True) for _ in range(2))
        self.in_a_row: dict[tuple[str, str], tuple[tuple[str, str], list]] = {}

    def text(self, sql: str) -> str:
        return sql.replace("{s}", self.schema).replace("{r}", self.role)

    def run(self, session: psycopg.Connection, sql: str) -> str:
        try:
            session.execute(self.text(sql))
            return "ok"
        except psycopg.Error as error:
            assert error.sqlstate, f"the server is gone: {error}"
            return f"{error.sqlstate} {error.diag.message_primary}"

    def start(self) -> None:
        for name in (self.schema, f"{self.schema}_2"):
            self.two.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")
        for number in (1, 2):
            self.two.execute(f"DROP ROLE IF EXISTS {self.role}{number}")
            self.two.execute(f"CREATE ROLE {self.role}{number}")
        self.two.execute(f"CREATE SCHEMA {self.schema}")
        for session in (self.one, self.two):
            session.execute(f"SET search_path = {self.schema}")
        for sql in BASE.strip().splitlines():
            self.two.execute(self.text(sql))

    def says(self) -> list:
        said = []
        for sql in SAYS.strip().splitlines():
            try:
                cursor = self.two.execute(self.text(sql))
                said.append((sql, sorted(map(str, cursor.fetchall())) if cursor.description else cursor.statusmessage))
            except psycopg.Error as error:
                assert error.sqlstate, f"the server is gone: {error}"
                said.append((sql, f"{error.sqlstate} {error.diag.message_primary}"))
        return said

    def order(self, *names: str) -> tuple[tuple[str, ...], list]:
        if names not in self.in_a_row:
            self.start()
            results = tuple(self.run(self.two, STATEMENTS[name].sql) for name in names)
            self.in_a_row[names] = (results, self.says())
        return self.in_a_row[names]

    def check(self, first: str, second: str) -> str | None:
        orders = [self.order(first, second), self.order(second, first)]
        self.start()
        self.one.execute("BEGIN")
        results = [self.run(self.one, STATEMENTS[first].sql), self.run(self.two, STATEMENTS[second].sql)]
        results.append(self.run(self.one, "COMMIT"))
        said = self.says()
        case = f"[{first}] in a transaction, [{second}] meanwhile: {results}"
        lost = [result.startswith(LOST) for result in results]
        if any(lost):
            alone = self.order(first if lost[1] else second)[1]
            if said != alone:
                return f"{case}\n  the loser left something: {_difference(said, [alone])}"
            if first != second and not _related(STATEMENTS[first], STATEMENTS[second]):
                return f"{case}\n  the two have nothing to do with each other"
            return None
        if results == ["ok", "ok", "ok"]:
            possible = [order[1] for order in orders if order[0] == ("ok", "ok")]
            if said not in possible:
                return f"{case}\n  no order gives this: {_difference(said, possible)}"
            return None
        if results[:2] == ["ok", "ok"]:
            (won, refused), wanted = orders[1]
            if won != "ok" or refused[:5] != results[2][:5]:
                return f"{case}\n  in a row: {orders[1][0]}"
            if said != wanted:
                return f"{case}\n  the loser left something: {_difference(said, [wanted])}"
            return None
        if not any(set(results) - {"ok"} <= set(order[0]) for order in orders):
            return f"{case}\n  in a row: {orders[0][0]}, {orders[1][0]}"
        return None

    def check_read_committed(self, first: str, second: str) -> str | None:
        in_a_row, wanted = self.order(first, second)
        self.start()
        self.two.execute("BEGIN ISOLATION LEVEL READ COMMITTED")
        self.two.execute("SELECT count(*) FROM seen")
        results = (self.run(self.one, STATEMENTS[first].sql), self.run(self.two, STATEMENTS[second].sql))
        end = self.run(self.two, "COMMIT")
        case = f"[{first}] while a transaction runs, then [{second}] in it: {results}, {end}"
        if results != in_a_row or end != "ok":
            return f"{case}\n  in a row: {in_a_row}"
        if (said := self.says()) != wanted:
            return f"{case}\n  in a row: {_difference(said, [wanted])}"
        return None


def _difference(said: list, possible: list[list]) -> str:
    lines = []
    for order in possible:
        for got, wanted in zip(said, order):
            if got != wanted:
                lines.append(f"\n    {got[0]}\n      got  {got[1]}\n      want {wanted[1]}")
                break
    return "".join(lines) or "both orders fail"


def _pairs() -> list[tuple[str, str]]:
    every = list(itertools.combinations_with_replacement(STATEMENTS, 2))
    if os.environ.get("SDB_DRV_ALL_PAIRS"):
        return every
    return [(first, second) for first, second in every
            if first == second or STRANGER in (first, second)
            or _related(STATEMENTS[first], STATEMENTS[second])]


def test_two_sessions_end_like_one(own_server) -> None:
    with psycopg.connect(own_server.dsn(), autocommit=True) as session:
        session.execute("SET GLOBAL fsync_mode = 'none'")
    todo = _pairs()
    wrong: list[str] = []
    lock = threading.Lock()

    def work(number: int) -> None:
        try:
            pairs = Pairs(own_server, number)
            while not wrong[20:]:
                with lock:
                    if not todo:
                        return
                    pair = todo.pop()
                for first, second in {pair, pair[::-1]}:
                    for check in (pairs.check, pairs.check_read_committed):
                        if problem := check(first, second):
                            wrong.append(problem)
        except Exception as error:
            wrong.append(f"worker {number}: {type(error).__name__}: {error}")

    workers = [threading.Thread(target=work, args=(number,)) for number in range(SESSIONS)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()
    assert not wrong, "\n".join(wrong)
    assert not todo
