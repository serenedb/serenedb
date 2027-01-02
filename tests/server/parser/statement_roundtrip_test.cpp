////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstddef>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "server/parser/parser.hpp"
#include "server/parser/statement/delete.hpp"
#include "server/parser/statement/insert.hpp"
#include "server/parser/statement/merge_into.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/statement/update.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::Parser;
using duckdb::StatementType;

const duckdb::QueryNode* GetQueryNode(const duckdb::SQLStatement& statement) {
  switch (statement.type) {
    case StatementType::SELECT_STATEMENT:
      return statement.Cast<duckdb::SelectStatement>().node.get();
    case StatementType::INSERT_STATEMENT:
      return statement.Cast<duckdb::InsertStatement>().node.get();
    case StatementType::UPDATE_STATEMENT:
      return statement.Cast<duckdb::UpdateStatement>().node.get();
    case StatementType::DELETE_STATEMENT:
      return statement.Cast<duckdb::DeleteStatement>().node.get();
    case StatementType::MERGE_INTO_STATEMENT:
      return statement.Cast<duckdb::MergeIntoStatement>().node.get();
    default:
      return nullptr;
  }
}

struct StatementCase {
  std::string_view sql;
  StatementType type;
};

void CheckRoundTrip(StatementCase entry, bool check_node) {
  SCOPED_TRACE(entry.sql);
  auto parser = Parser::GetBuiltinParser();
  parser.ParseQuery(entry.sql);
  ASSERT_EQ(parser.statements.size(), 1);
  const auto& original = *parser.statements.front();
  ASSERT_EQ(original.type, entry.type);
  const auto copy = original.Copy();
  ASSERT_EQ(copy->type, entry.type);
  const auto sql = copy->ToString();
  SCOPED_TRACE(sql);
  auto second = Parser::GetBuiltinParser();
  second.ParseQuery(sql);
  ASSERT_EQ(second.statements.size(), 1);
  const auto& reparsed = *second.statements.front();
  ASSERT_EQ(reparsed.type, entry.type);
  if (check_node) {
    const auto* node = GetQueryNode(original);
    ASSERT_NE(node, nullptr);
    EXPECT_TRUE(node->Equals(GetQueryNode(*copy)));
    EXPECT_TRUE(node->Equals(GetQueryNode(reparsed)));
  }
}

TEST(StatementRoundTripTest, CopiesRetainStatementType) {
  constexpr StatementCase kStatements[]{
    {"CALL pragma_version()", StatementType::CALL_STATEMENT},
    {"EXPLAIN SELECT 42", StatementType::EXPLAIN_STATEMENT},
    {"EXPLAIN (FORMAT JSON) SELECT 42", StatementType::EXPLAIN_STATEMENT},
    {"EXPLAIN (ANALYZE, FORMAT JSON) SELECT 42",
     StatementType::EXPLAIN_STATEMENT},
    {"COPY FROM DATABASE source_db TO target_db (SCHEMA)",
     StatementType::COPY_DATABASE_STATEMENT},
    {"COPY FROM DATABASE source_db TO target_db (DATA)",
     StatementType::COPY_DATABASE_STATEMENT},
  };
  for (const auto& entry : kStatements) {
    CheckRoundTrip(entry, false);
  }
}

TEST(StatementRoundTripTest, QueryNodesRemainEqualAfterCopyAndReparse) {
  constexpr StatementCase kStatements[]{
    {"SELECT DISTINCT ON (a) a, sum(b) FROM tbl WHERE a > 0 GROUP BY GROUPING "
     "SETS ((a), ()) "
     "HAVING sum(b) > 0 QUALIFY row_number() OVER () = 1 ORDER BY a DESC NULLS "
     "LAST LIMIT 10 OFFSET 1",
     StatementType::SELECT_STATEMENT},
    {"SELECT * FROM tbl AT (VERSION => 42)", StatementType::SELECT_STATEMENT},
    {"DESCRIBE SELECT 42 AS answer", StatementType::SELECT_STATEMENT},
    {"SUMMARIZE SELECT 42 AS answer", StatementType::SELECT_STATEMENT},
    {"PIVOT sales ON category IN ('a', 'b') USING sum(amount) GROUP BY id",
     StatementType::SELECT_STATEMENT},
    {"UNPIVOT sales ON jan, feb INTO NAME month VALUE amount",
     StatementType::SELECT_STATEMENT},
    {"SELECT 1 AS a UNION BY NAME SELECT 2 AS b ORDER BY ALL LIMIT 2",
     StatementType::SELECT_STATEMENT},
    {"WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < "
     "3) SELECT * FROM r",
     StatementType::SELECT_STATEMENT},
    {"INSERT INTO target AS t (id, value) VALUES (1, DEFAULT) ON CONFLICT (id) "
     "DO UPDATE SET "
     "value = excluded.value WHERE t.value <> excluded.value RETURNING id, "
     "value",
     StatementType::INSERT_STATEMENT},
    {"UPDATE target AS t SET value = s.value, id = t.id + 1 FROM source AS s "
     "WHERE t.id = s.id RETURNING t.*",
     StatementType::UPDATE_STATEMENT},
    {"DELETE FROM target AS t USING source AS s WHERE t.id = s.id RETURNING "
     "t.id",
     StatementType::DELETE_STATEMENT},
    {"MERGE INTO target AS t USING source AS s ON t.id = s.id "
     "WHEN MATCHED AND s.value IS NULL THEN DELETE "
     "WHEN MATCHED THEN UPDATE SET value = s.value "
     "WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.value) "
     "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET value = 'missing' RETURNING "
     "merge_action, t.*",
     StatementType::MERGE_INTO_STATEMENT},
    {"WITH copied AS (COPY (SELECT 42 AS i) TO 'out.csv' (FORMAT CSV, "
     "RETURN_STATS)) SELECT * FROM copied",
     StatementType::SELECT_STATEMENT},
  };
  for (const auto& entry : kStatements) {
    CheckRoundTrip(entry, true);
  }
}

struct StatementKind {
  std::string_view before;
  std::vector<std::string_view> parts;
  std::string_view after;
};

std::unique_ptr<duckdb::SQLStatement> ParseOne(std::string_view sql) {
  auto parser = Parser::GetBuiltinParser();
  parser.ParseQuery(sql);
  EXPECT_EQ(parser.statements.size(), 1) << sql;
  return std::move(parser.statements.front());
}

TEST(StatementRoundTripTest, EveryPartOfAStatementIsCopiedAndCompared) {
  const StatementKind kinds[]{
    {"SELECT ",
     {
       "a",
       "b",
       "a AS b",
       "a, b",
       "DISTINCT a",
       "DISTINCT ON (a) a",
       "DISTINCT ON (b) a",
       "t.*",
       "u.*",
       "COLUMNS('a')",
       "COLUMNS('b')",
       "(SELECT 1)",
       "(SELECT 2)",
       "EXISTS (SELECT 1)",
       "a IN (SELECT 1)",
       "b IN (SELECT 1)",
       "a > ANY (SELECT 1)",
       "a < ANY (SELECT 1)",
       "first_value(a) OVER ()",
       "first_value(a IGNORE NULLS) OVER ()",
       "first_value(a ORDER BY b) OVER ()",
       "sum(a) OVER ()",
       "sum(DISTINCT a) OVER ()",
       "sum(a) FILTER (WHERE a > 0) OVER ()",
       "sum(a) OVER (PARTITION BY b)",
       "sum(a) OVER (ORDER BY b)",
       "sum(a) OVER (ORDER BY b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
       "sum(a) OVER (ORDER BY b ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
       "sum(a) OVER (ORDER BY b ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
       "sum(a) OVER (ORDER BY b RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)",
       "sum(a) OVER (ORDER BY b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW "
       "EXCLUDE TIES)",
     },
     " FROM t"},
    {"SELECT a FROM t ",
     {
       "",
       "WHERE a > 0",
       "WHERE a > 1",
       "GROUP BY a",
       "GROUP BY a, b",
       "GROUP BY ALL",
       "GROUP BY ROLLUP (a, b)",
       "GROUP BY CUBE (a, b)",
       "GROUP BY a HAVING a > 0",
       "QUALIFY row_number() OVER () = 1",
       "USING SAMPLE 10 ROWS",
       "USING SAMPLE 20 ROWS",
       "USING SAMPLE 10 PERCENT",
       "USING SAMPLE 10 ROWS (reservoir, 42)",
       "USING SAMPLE 10 ROWS (reservoir, 43)",
       "ORDER BY a",
       "ORDER BY b",
       "ORDER BY a DESC",
       "ORDER BY a NULLS FIRST",
       "ORDER BY ALL",
       "LIMIT 1",
       "LIMIT 2",
       "LIMIT 1 PERCENT",
       "LIMIT 1 OFFSET 1",
       "OFFSET 1",
     },
     ""},
    {"SELECT 1 ",
     {
       "",
       "UNION SELECT 2",
       "UNION SELECT 3",
       "UNION ALL SELECT 2",
       "UNION BY NAME SELECT 2",
       "UNION ALL BY NAME SELECT 2",
       "INTERSECT SELECT 2",
       "INTERSECT ALL SELECT 2",
       "EXCEPT SELECT 2",
       "UNION SELECT 2 UNION SELECT 3",
     },
     ""},
    {"WITH ",
     {
       "c AS (SELECT 1)",
       "c AS (SELECT 2)",
       "d AS (SELECT 1)",
       "c AS (SELECT 1), d AS (SELECT 1)",
       "c AS MATERIALIZED (SELECT 1)",
       "c AS NOT MATERIALIZED (SELECT 1)",
       "c(a) AS (SELECT 1)",
       "c(b) AS (SELECT 1)",
       "RECURSIVE c(a) AS (SELECT 1 UNION SELECT a + 1 FROM c)",
       "RECURSIVE c(a) AS (SELECT 1 UNION ALL SELECT a + 1 FROM c)",
       "RECURSIVE c(a) USING KEY (a) AS (SELECT 1 UNION SELECT a + 1 FROM c)",
       "c AS (INSERT INTO t VALUES (1) RETURNING a)",
       "c AS (DELETE FROM t RETURNING a)",
       "c AS (COPY (SELECT 1) TO 'a.csv' (FORMAT CSV))",
       "c AS (COPY (SELECT 2) TO 'a.csv' (FORMAT CSV))",
       "c AS (COPY (SELECT 1) TO 'b.csv' (FORMAT CSV))",
       "c AS (COPY (SELECT 1) TO 'a.csv' (FORMAT CSV, RETURN_STATS))",
     },
     " SELECT * FROM c"},
    {"SELECT * FROM ",
     {
       "t",
       "u",
       "s.t",
       "t AS u",
       "t AS u(a)",
       "t AS u(b)",
       "t TABLESAMPLE 10 ROWS",
       "t TABLESAMPLE 20 ROWS",
       "t AT (VERSION => 1)",
       "t AT (VERSION => 2)",
       "t AT (TIMESTAMP => 1)",
       "'a.csv'",
       "'b.csv'",
       "(SELECT 1)",
       "(SELECT 2)",
       "(SELECT 1) AS q",
       "LATERAL (SELECT 1)",
       "range(1)",
       "range(2)",
       "range(1) AS r(i)",
       "range(1) WITH ORDINALITY",
       "(VALUES (1, 2))",
       "(VALUES (1, 3))",
       "(VALUES (1), (2))",
       "(VALUES (1, 2)) AS v(a, b)",
       "(VALUES (1, 2)) AS v(a, c)",
       "a, b",
       "b, a",
       "a JOIN b ON a.x = b.x",
       "a JOIN b ON a.x = b.y",
       "a JOIN b ON a.x >= b.x",
       "a ASOF JOIN b ON a.x >= b.x",
       "a LEFT JOIN b ON a.x = b.x",
       "a JOIN b USING (x)",
       "a JOIN b USING (y)",
       "a NATURAL JOIN b",
       "a POSITIONAL JOIN b",
       "a JOIN b c NEAREST 1 BY DISTANCE abs(a.x - c.x)",
       "a JOIN b c NEAREST 1 BY DISTANCE abs(a.y - c.x)",
       "a JOIN b c NEAREST 2 BY DISTANCE abs(a.x - c.x)",
       "a JOIN b c NEAREST 1 BY SIMILARITY abs(a.x - c.x)",
       "a JOIN b c EXACT NEAREST 1 BY DISTANCE abs(a.x - c.x)",
       "a LEFT JOIN b c NEAREST 1 BY DISTANCE abs(a.x - c.x)",
       "t PIVOT (sum(b) FOR a IN ('x', 'y'))",
       "t PIVOT (sum(b) FOR a IN ('x', 'z'))",
       "t PIVOT (sum(b) FOR a IN ('x' AS z, 'y'))",
       "t PIVOT (sum(b) FOR a IN e)",
       "t PIVOT (sum(b) FOR c IN ('x', 'y'))",
       "t PIVOT (min(b) FOR a IN ('x', 'y'))",
       "t PIVOT (sum(b) AS s FOR a IN ('x', 'y'))",
       "t PIVOT (sum(b) FOR a IN ('x', 'y') GROUP BY c)",
       "t PIVOT (sum(b) FOR a IN ('x', 'y')) AS p",
       "t UNPIVOT (v FOR n IN (a, b))",
       "t UNPIVOT (v FOR n IN (a, c))",
       "t UNPIVOT (v FOR m IN (a, b))",
       "t UNPIVOT (w FOR n IN (a, b))",
       "t UNPIVOT INCLUDE NULLS (v FOR n IN (a, b))",
     },
     ""},
    {"",
     {
       "DESCRIBE SELECT 1",
       "DESCRIBE SELECT 2",
       "SUMMARIZE SELECT 1",
       "DESCRIBE t",
       "DESCRIBE u",
       "SHOW TABLES",
       "SHOW SCHEMAS",
       "SHOW TABLES FROM a",
       "SHOW TABLES FROM b",
     },
     ""},
    {"SELECT * FROM t MATCH_RECOGNIZE (",
     {
       "PATTERN (x) DEFINE x AS a > 0",
       "PATTERN (x) DEFINE x AS a > 1",
       "PATTERN (x) DEFINE y AS a > 0",
       "PATTERN (x) DEFINE AUTO",
       "PATTERN (y) DEFINE x AS a > 0",
       "PATTERN (x y) DEFINE x AS a > 0",
       "PATTERN (y x) DEFINE x AS a > 0",
       "PATTERN (x | y) DEFINE x AS a > 0",
       "PATTERN (y | x) DEFINE x AS a > 0",
       "PATTERN (x+) DEFINE x AS a > 0",
       "PATTERN (x*) DEFINE x AS a > 0",
       "PATTERN (x+?) DEFINE x AS a > 0",
       "PATTERN (x{2}) DEFINE x AS a > 0",
       "PATTERN (x{2,}) DEFINE x AS a > 0",
       "PATTERN (x{2,3}) DEFINE x AS a > 0",
       "PATTERN (x ^) DEFINE x AS a > 0",
       "PATTERN (x $) DEFINE x AS a > 0",
       "PATTERN ({- x -}) DEFINE x AS a > 0",
       "PARTITION BY b PATTERN (x) DEFINE x AS a > 0",
       "ORDER BY b PATTERN (x) DEFINE x AS a > 0",
       "ORDER BY b DESC PATTERN (x) DEFINE x AS a > 0",
       "MEASURES count(*) AS c PATTERN (x) DEFINE x AS a > 0",
       "MEASURES count(*) AS d PATTERN (x) DEFINE x AS a > 0",
       "MEASURES max(a) AS c PATTERN (x) DEFINE x AS a > 0",
       "ONE ROW PER MATCH PATTERN (x) DEFINE x AS a > 0",
       "ALL ROWS PER MATCH PATTERN (x) DEFINE x AS a > 0",
       "ALL ROWS PER MATCH OMIT EMPTY MATCHES PATTERN (x) DEFINE x AS a > 0",
       "AFTER MATCH SKIP TO NEXT ROW PATTERN (x) DEFINE x AS a > 0",
       "AFTER MATCH SKIP TO FIRST x PATTERN (x) DEFINE x AS a > 0",
       "AFTER MATCH SKIP TO FIRST y PATTERN (x) DEFINE x AS a > 0",
       "AFTER MATCH SKIP TO LAST x PATTERN (x) DEFINE x AS a > 0",
       "PATTERN (x) SUBSET u = (x) DEFINE x AS a > 0",
       "PATTERN (x) SUBSET w = (x) DEFINE x AS a > 0",
       "PATTERN (x) SUBSET u = (x, y) DEFINE x AS a > 0",
     },
     ")"},
    {"INSERT INTO t ",
     {
       "VALUES (1)",
       "VALUES (2)",
       "AS u VALUES (1)",
       "(a) VALUES (1)",
       "(b) VALUES (1)",
       "DEFAULT VALUES",
       "SELECT 1 AS a",
       "BY NAME SELECT 1 AS a",
       "OVERRIDING SYSTEM VALUE VALUES (1)",
       "OVERRIDING USER VALUE VALUES (1)",
       "VALUES (1) RETURNING a",
       "VALUES (1) RETURNING a AS b",
       "VALUES (1) ON CONFLICT DO NOTHING",
       "VALUES (1) ON CONFLICT (a) DO NOTHING",
       "VALUES (1) ON CONFLICT (a) WHERE a > 0 DO NOTHING",
       "VALUES (1) ON CONFLICT (a) DO UPDATE SET a = 1",
       "VALUES (1) ON CONFLICT (a) DO UPDATE SET a = 2",
       "VALUES (1) ON CONFLICT (a) DO UPDATE SET b = 1",
       "VALUES (1) ON CONFLICT (a) DO UPDATE SET a = 1 WHERE t.a > 0",
     },
     ""},
    {"UPDATE ",
     {
       "t SET a = 1",
       "u SET a = 1",
       "t AS u SET a = 1",
       "t SET a = 2",
       "t SET b = 1",
       "t SET a = 1, b = 1",
       "t SET a = 1 FROM u",
       "t SET a = 1 WHERE a > 0",
       "t SET a = 1 RETURNING a",
       "t SET a = 1 RETURNING a AS b",
     },
     ""},
    {"DELETE FROM ",
     {
       "t",
       "u",
       "t AS u",
       "t USING u",
       "t WHERE a > 0",
       "t RETURNING a",
       "t RETURNING a AS b",
     },
     ""},
    {"MERGE INTO ",
     {
       "t USING u ON t.a = u.a",
       "t USING u ON t.a = u.b",
       "t USING s ON t.a = u.a",
       "s USING u ON t.a = u.a",
       "t USING u USING (a)",
       "t USING u USING (b)",
     },
     " WHEN MATCHED THEN DELETE"},
    {"MERGE INTO t USING u ON t.a = u.a WHEN ",
     {
       "MATCHED THEN DELETE",
       "MATCHED THEN DELETE RETURNING t.a",
       "MATCHED AND u.b THEN DELETE",
       "NOT MATCHED BY SOURCE THEN DELETE",
       "MATCHED THEN DO NOTHING",
       "MATCHED THEN ERROR",
       "MATCHED THEN UPDATE SET b = 1",
       "MATCHED THEN UPDATE SET b = 2",
       "MATCHED THEN UPDATE BY NAME",
       "NOT MATCHED THEN INSERT VALUES (1)",
       "NOT MATCHED THEN INSERT (a) VALUES (1)",
       "NOT MATCHED THEN INSERT (a) VALUES (2)",
       "NOT MATCHED THEN INSERT (b) VALUES (1)",
       "NOT MATCHED THEN INSERT (a) OVERRIDING SYSTEM VALUE VALUES (1)",
       "NOT MATCHED THEN INSERT DEFAULT VALUES",
     },
     ""},
  };
  for (const auto& [before, parts, after] : kinds) {
    std::vector<std::unique_ptr<duckdb::SQLStatement>> statements;
    for (const auto part : parts) {
      const auto sql = absl::StrCat(before, part, after);
      SCOPED_TRACE(sql);
      const auto& statement = *statements.emplace_back(ParseOne(sql));
      const auto* node = GetQueryNode(statement);
      ASSERT_NE(node, nullptr);
      const auto copy = statement.Copy();
      EXPECT_TRUE(node->Equals(GetQueryNode(*copy)));
      EXPECT_EQ(statement.ToString(), copy->ToString());
      for (size_t i = 0; i + 1 < statements.size(); ++i) {
        EXPECT_FALSE(node->Equals(GetQueryNode(*statements[i]))) << parts[i];
      }
    }
  }
}

TEST(StatementRoundTripTest, PrintedStatementsPrintTheSameAgain) {
  constexpr std::string_view kPrinted[]{
    "ALTER FUNCTION s1.f SET SCHEMA s2;",
    "ALTER INDEX IF EXISTS i RENAME TO something;",
    "ALTER INDEX i SET (compaction_max_segments = 5, segment_memory_max = 1);",
    "ALTER INDEX i RESET ('segment_memory_max');",
    "ALTER JOB j OWNER TO postgres;",
    "ALTER JOB j RESUME;",
    "ALTER JOB IF EXISTS j SUSPEND;",
    "ALTER JOB j SET SCHEDULE AFTER (CAST('1 hour' AS interval));",
    "ALTER ROLE r WITH LOGIN;",
    "ALTER SCHEMA s SET (foo = 'baz');",
    "ALTER SCHEMA s RESET ('buzz', 'foo');",
    "ALTER SERVER s OPTIONS (ADD host 'a', SET port '', DROP dbname);",
    "ALTER SUBSCRIPTION s ENABLE;",
    "ALTER SUBSCRIPTION s DISABLE;",
    "ALTER SUBSCRIPTION s CONNECTION 'host=other dbname=elsewhere';",
    "ALTER SUBSCRIPTION s CONNECTION '';",
    "ALTER SUBSCRIPTION s SET PUBLICATION p;",
    "ALTER SUBSCRIPTION s SET (binary = true);",
    "ALTER SUBSCRIPTION s ADD PUBLICATION p WITH (refresh = false);",
    "ALTER SUBSCRIPTION s DROP PUBLICATION p WITH (refresh = false);",
    "ALTER SUBSCRIPTION s REFRESH PUBLICATION;",
    "ALTER SUBSCRIPTION s SKIP (lsn = '0/1');",
    "BEGIN;",
    "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY;",
    "CALL after(1, 2, 3);",
    "CHECKPOINT;",
    "CHECKPOINT db;",
    "CLOSE ALL;",
    "CLOSE cur;",
    "COMMENT ON TABLE a IS 'a table';",
    "COMMENT ON COLUMN t.a IS NULL;",
    "COMMENT ON CONSTRAINT c ON s.t IS 'x';",
    "COMMENT ON CONSTRAINT c ON DOMAIN d IS 'stale';",
    "COMMIT;",
    "COMMIT AND CHAIN;",
    "COPY FROM DATABASE a TO b;",
    "COPY FROM DATABASE a TO b (DATA);",
    "COPY FROM DATABASE a TO b (SCHEMA);",
    "CREATE DATABASE db WITH (block_size = 16384);",
    "CREATE DATABASE db OWNER r ALLOW_CONNECTIONS FALSE CONNECTION LIMIT 5;",
    "CREATE DATABASE db TABLESPACE = ts;",
    "CREATE INDEX ON t (a);",
    "CREATE INDEX i ON t USING inverted (id, body) TABLESPACE fast;",
    "CREATE INDEX i ON t USING inverted (id, body d) INCLUDE (id) WITH "
    "(reindex_interval = 0) WHERE (id >= 5);",
    "CREATE JOB j EVERY (CAST('1 day' AS interval)) OFFSET (CAST('3 hours' AS "
    "interval)) AS SELECT 1;",
    "CREATE JOB j EVERY (CAST('1 day' AS interval)) SUSPENDED AS SELECT 1;",
    "CREATE JOB j EVERY (CAST('1 day' AS interval)) CONCURRENT AS SELECT 1;",
    "CREATE OR REPLACE SCHEMA s;",
    "CREATE ROLE r WITH INHERIT IN ROLE a;",
    "CREATE ROLE r WITH INHERIT ROLE a ADMIN b;",
    "CREATE SCHEMA s AUTHORIZATION r;",
    "CREATE SCHEMA s WITH (order = 1);",
    "CREATE SECURE VIEW v (a, b) AS SELECT i, j FROM t;",
    R"(CREATE SERVER "My server" TYPE 'x' VERSION '7.00' FOREIGN DATA WRAPPER w OPTIONS (host 'mid', port 'it''s 1');)",
    "CREATE SUBSCRIPTION s CONNECTION 'dbname=x' PUBLICATION p WITH (connect = "
    "false, slot_name = 'none');",
    "CREATE TEMPORARY VIEW IF NOT EXISTS v AS SELECT 2 AS b;",
    "CREATE TRIGGER tr AFTER UPDATE OF a ON t FOR EACH STATEMENT INSERT INTO "
    "lo VALUES ('a');",
    "CREATE TRIGGER tr AFTER INSERT ON t REFERENCING NEW TABLE AS n FOR EACH "
    "ROW INSERT INTO lo VALUES (1);",
    "CREATE UNIQUE INDEX IF NOT EXISTS i ON t (b);",
    "CREATE VIEW v WITH (security_invoker = true) AS SELECT a FROM t;",
    "DEALLOCATE ALL;",
    "DEALLOCATE p;",
    "DECLARE c CURSOR FOR SELECT 1;",
    "DECLARE c SCROLL CURSOR WITH HOLD FOR SELECT 1;",
    "DECLARE c BINARY NO SCROLL CURSOR FOR SELECT 1;",
    "DELETE FROM a USING b WHERE (a.k = b.k) RETURNING *",
    "DETACH db;",
    "DETACH IF EXISTS db;",
    "DISCARD ALL;",
    "DROP DATABASE db (FORCE);",
    "DROP FUNCTION f(text) CASCADE;",
    "DROP OWNED BY r CASCADE;",
    "DROP PERSISTENT SECRET IF EXISTS s;",
    "DROP TABLE a, b CASCADE;",
    "DROP TRIGGER tr ON t;",
    "EXECUTE JOB j;",
    "IMPORT DATABASE 'dir';",
    "LOCK TABLE a, b IN ACCESS SHARE MODE;",
    "REASSIGN OWNED BY a TO CURRENT_USER;",
    "REINDEX DATABASE;",
    "REINDEX TABLE CONCURRENTLY s.one;",
    "ROLLBACK;",
    "ROLLBACK AND CHAIN;",
    "SELECT * FROM t AT (VERSION => 42)",
    "SET CONSTRAINTS ALL DEFERRED;",
    "SET CONSTRAINTS a, b IMMEDIATE;",
    "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY DEFERRABLE;",
    "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;",
    "TRUNCATE a, b RESTART IDENTITY CASCADE;",
    "UNLISTEN *;",
    "UPDATE t SET v = s.v FROM s WHERE (t.id = s.id) RETURNING id",
    R"(USE "my""db"."my""schema";)",
    "VACUUM t (i);",
  };
  for (const auto sql : kPrinted) {
    EXPECT_EQ(ParseOne(sql)->ToString(), sql);
  }
}

TEST(StatementRoundTripTest, PositionsAndSpellingAreNotCompared) {
  constexpr std::pair<std::string_view, std::string_view> kSame[]{
    {"SELECT a FROM t", "SELECT  a  FROM  t"},
    {"SELECT * FROM a, b", "SELECT * FROM a CROSS JOIN b"},
    {"SELECT * FROM a JOIN b ON a.x = b.x",
     "SELECT * FROM a INNER JOIN b ON a.x = b.x"},
    {"INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
     "INSERT OR IGNORE INTO t VALUES (1)"},
  };
  for (const auto& [sql, other] : kSame) {
    SCOPED_TRACE(sql);
    const auto statement = ParseOne(sql);
    const auto same = ParseOne(other);
    EXPECT_TRUE(GetQueryNode(*statement)->Equals(GetQueryNode(*same)));
  }
}

TEST(StatementRoundTripTest, ShellErrorHighlighting) {
  using enum duckdb::SimplifiedTokenType;
  constexpr std::string_view kError =
    "Binder Error: Referenced column \"missing\" not found\n"
    "LINE 1: SELECT missing FROM tbl\n"
    "                       ^";
  const auto tokens = Parser::TokenizeError(kError);
  ASSERT_EQ(tokens.size(), 11);
  EXPECT_EQ(tokens[0].type, SIMPLIFIED_TOKEN_ERROR_EMPHASIS);
  EXPECT_EQ(tokens[0].start, 0);
  EXPECT_TRUE(std::ranges::contains(tokens, SIMPLIFIED_TOKEN_ERROR,
                                    &duckdb::SimplifiedToken::type));
  EXPECT_TRUE(std::ranges::contains(tokens, SIMPLIFIED_TOKEN_ERROR_SUGGESTION,
                                    &duckdb::SimplifiedToken::type));
  EXPECT_EQ(tokens[8].type, SIMPLIFIED_TOKEN_ERROR_EMPHASIS);
  EXPECT_EQ(tokens[8].start, kError.find("FROM tbl"));
  for (const auto& token : tokens) {
    EXPECT_LT(token.start, kError.size());
  }
  const auto unterminated =
    Parser::TokenizeError("plain error with 'unterminated");
  ASSERT_EQ(unterminated.size(), 1);
  EXPECT_EQ(unterminated[0].type, SIMPLIFIED_TOKEN_ERROR);
  EXPECT_EQ(Parser::TokenizeError("Error: bad 'quote\nstill bad").size(), 2);
}

}  // namespace
