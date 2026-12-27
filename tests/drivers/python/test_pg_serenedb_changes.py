"""Random changes to published tables: every query returns what PostgreSQL returns all the time, and
in the end SereneDB has a copy of every published table and its indexes again."""

from __future__ import annotations

import random
import re
import time
from typing import Iterator

import psycopg
import pytest
from pg_serenedb_harness import Servers, Session

SECONDS = 15
VALUES = {"integer": ("0", "-5", "NULL"), "bigint": ("0", "7", "NULL"), "text": ("''", "'Ü'", "repeat('y', 3000)"),
          "numeric(12,2)": ("0.5", "NULL"), "character(4)": ("'a'", "'ab'"), "mood": ("enum_first(NULL::mood)", "NULL")}
CREATE = "CREATE TABLE {t} (id int PRIMARY KEY, {x} {type}); INSERT INTO {t} SELECT i, {value} FROM generate_series(1, 40) i"
ADD_COLUMN = "ALTER TABLE {t} ADD COLUMN {x} {type}"
CHANGES = (
    (8, "INSERT INTO {t} (id, {c}) SELECT i, {v} FROM generate_series({n}, {n} + 20) i ON CONFLICT DO NOTHING"),
    (6, "UPDATE {t} SET {c} = {v} WHERE id % 3 = 1"),
    (3, "UPDATE {t} SET id = id + 1000 WHERE id = {n}"),
    (4, "DELETE FROM {t} WHERE id % 5 = 2"),
    (1, "TRUNCATE {t}"),
    (2, ADD_COLUMN),
    (1, "ALTER TABLE {t} ADD COLUMN {x} float8 DEFAULT random()"),
    (1, "ALTER TABLE {t} DROP COLUMN {c}"),
    (2, "ALTER TABLE {t} RENAME COLUMN {c} TO {x}"),
    (3, "ALTER TABLE {t} ALTER COLUMN {c} TYPE text USING {c}::text || '!'"),
    (2, "ALTER TABLE {t} ALTER COLUMN {c} TYPE bigint USING length({c}::text)"),
    (2, "ALTER TABLE {t} RENAME TO {x}"),
    (2, "ALTER TABLE {t} SET SCHEMA {schema}"),
    (2, "ALTER TABLE {t} RENAME TO {x}; UPDATE {s}.{x} SET id = id + 2000 WHERE id % 7 = 0; "
        "ALTER TABLE {s}.{x} RENAME TO {name}"),
    (3, "ALTER TABLE {t} RENAME TO {x}; ALTER TABLE {s}.{other} RENAME TO {name}; ALTER TABLE {s}.{x} RENAME TO {other}"),
    (1, "DROP TABLE {t}; " + CREATE),
    (2, "ALTER PUBLICATION serenedb SET (publish = 'insert'); DELETE FROM {t} WHERE id % 3 = 1; "
        "ALTER PUBLICATION serenedb SET (publish = 'insert, update, delete, truncate')"),
    (2, "ALTER PUBLICATION serenedb DROP TABLE {t}"),
    (3, "ALTER PUBLICATION serenedb ADD TABLE {t}"),
    (2, "ALTER TABLE parts DETACH PARTITION parts_1; DELETE FROM parts_1 WHERE id % 4 = 1; "
        "ALTER TABLE parts ATTACH PARTITION parts_1 FOR VALUES FROM (0) TO (100)"),
    (2, "CREATE TABLE {x} PARTITION OF parts FOR VALUES FROM ({number}00) TO ({number}99); "
        "INSERT INTO parts SELECT i, 'new' FROM generate_series({number}00, {number}20) i"),
    (1, "ALTER TYPE mood ADD VALUE '{x}'"),
    (4, "CREATE INDEX ON {t} USING inverted (id, {c})"),
    (6, "CREATE INDEX ON {t} USING inverted ({c} english)"),
    (3, "DROP INDEX {s}.{name}_{c}_idx"),
    (2, "ALTER INDEX {s}.{name}_{c}_idx RENAME TO {x}"),
)
QUERIES = ("SELECT * FROM {}", "SELECT count(*), sum(id) FROM {}", "SELECT id % 3 AS g, count(*) FROM {} GROUP BY 1")


class Tables:
    def __init__(self, session: Session, seed: int, listed: bool) -> None:
        self.random = random.Random(seed)
        self.session = session
        self._listed = listed
        self.log: list[str] = []
        self._number = 0

    def _texts(self, sql: str) -> list[str]:
        return [(value or b"").decode() for (value,) in self.session.run(sql)]

    def names(self) -> list[str]:
        return self._texts("SELECT relnamespace::regnamespace || '.' || relname FROM pg_class "
                           "WHERE relnamespace IN ('public'::regnamespace, 's'::regnamespace, 'o'::regnamespace) "
                           "AND relkind = 'r' AND NOT relispartition ORDER BY 1")

    def published(self) -> set[str]:
        listed = "SELECT format('%s.%s', schemaname, tablename) FROM pg_publication_tables"
        return {"public.parts", *self._texts(listed + " WHERE tablename NOT IN "
                                                      "(SELECT relname FROM pg_class WHERE relispartition)")}

    def indexes(self) -> list[str]:
        return self._texts("""
            SELECT split_part(pg_get_indexdef(i.oid), ' ON ', 2) FROM pg_index JOIN pg_class i ON i.oid = indexrelid JOIN pg_class t ON t.oid = indrelid
            JOIN pg_publication_tables ON schemaname = t.relnamespace::regnamespace::text AND tablename = t.relname
            WHERE i.relam = (SELECT oid FROM pg_am WHERE amname = 'inverted') ORDER BY 1""")

    def _statements(self, templates: list[str], tables: list[str]) -> list[str]:
        self._number += 1
        table = self.random.choice(tables) if tables else f"public.t{self._number}"
        schema, name = table.split(".")
        columns = [column.split(" ", 1) for column in self._texts(
            "SELECT attname || ' ' || format_type(atttypid, atttypmod) FROM pg_attribute "
            f"WHERE attrelid = to_regclass('{table}') AND attnum > 1 AND NOT attisdropped ORDER BY attnum")]
        if tables and not columns:
            templates = [ADD_COLUMN]
        column, column_type = self.random.choice(columns or [["", ""]])
        value_type = self.random.choice(list(VALUES))
        return self.random.choice(templates).format(
            t=table, s=schema, name=name, c=column, v=self.random.choice(VALUES.get(column_type, ("NULL",))),
            x=f"x{self._number}", number=self._number, n=self.random.randint(1, 60), type=value_type,
            value=self.random.choice(VALUES[value_type]), schema=self.random.choice(["public", "s", "o"]),
            other=self.random.choice([t for t in tables if t.startswith(schema + ".")] or [table]).split(".")[1],
        ).split("; ")

    def change(self) -> None:
        tables = self.names()
        templates = [CREATE] if len(tables) < 4 else [text for weight, text in CHANGES for _ in range(weight)]
        together = self.random.random() < 0.6
        statements: list[str] = []
        for _ in range(self.random.choice((1, 1, 2, 4)) if together else 1):
            statements += self._statements(templates, [] if templates == [CREATE] else tables)
        if templates == [CREATE] and self._listed:
            statements += [f"ALTER PUBLICATION serenedb ADD TABLE {statements[0].split()[2]}"]
        try:
            if together:
                self._run("BEGIN")
            for statement in statements:
                self._run(statement)
            if together:
                self._run("COMMIT")
        except psycopg.Error as error:
            self.log.append(f"-- {error}")
            self.session.run("ROLLBACK")
            self._run("ALTER PUBLICATION serenedb SET (publish = 'insert, update, delete, truncate')")

    def _run(self, statement: str) -> None:
        self.log.append(statement)
        self.session.run(statement)

    def check(self, table: str, wait: bool) -> str:
        sql = self.random.choice(QUERIES).format(table)
        deadline = time.monotonic() + 60
        try:
            while (where := self.session.same(sql)) != "SereneDB" and wait:
                assert time.monotonic() < deadline, f"{sql}: {where}"
                time.sleep(0.05)
            return where
        except AssertionError as error:
            raise AssertionError("\n".join([str(error), "after these statements:", *self.log[-25:]])) from None


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    servers = Servers(tmp_path_factory.mktemp("pg_serenedb"))
    try:
        servers.start()
        yield servers
    finally:
        servers.close()


@pytest.mark.parametrize("seed, publication", (
    (1, "FOR TABLE parts"), (2, "FOR TABLE parts"), (3, "FOR TABLES IN SCHEMA public, s"), (4, "FOR ALL TABLES")))
def test_random_changes(servers: Servers, seed: int, publication: str) -> None:
    database = f"changes_{seed}"
    servers.create(database, """
        CREATE SCHEMA s; CREATE SCHEMA o; CREATE TYPE mood AS ENUM ('sad', 'ok');
        CREATE TABLE parts (id int PRIMARY KEY, v text) PARTITION BY RANGE (id);
        CREATE TABLE parts_1 PARTITION OF parts FOR VALUES FROM (0) TO (100);
        INSERT INTO parts SELECT i, 'first' FROM generate_series(0, 50) i""", publication)
    tables = Tables(servers.session(database), seed, publication == "FOR TABLE parts")
    tables.session.run("SET pg_serenedb.max_wait = '20ms'")
    end = time.monotonic() + SECONDS
    while time.monotonic() < end:
        tables.change()
        published = tables.published()
        for table in tables.random.sample(["public.parts", *tables.names()], 2):
            tables.check(table, wait=table in published and tables.random.random() < 0.5)
    for table in sorted(tables.published()):
        tables.check(table, wait=True)
    copies = tuple(name for (name,) in tables.session.run("SELECT format('%s.%s', schemaname, tablename) FROM pg_publication_tables"))
    found = servers.on_serenedb(database, "SELECT schemaname || '.' || tablename, split_part(indexdef, ' ON ', 2) FROM pg_indexes "
                                          "WHERE indexdef NOT LIKE '%UNIQUE%'")
    assert sorted(re.sub(r"\w+\.english", "english", definition.decode()) for table, definition in found if table in copies) == (
        sorted(tables.indexes())), "\n".join(tables.log[-25:])
