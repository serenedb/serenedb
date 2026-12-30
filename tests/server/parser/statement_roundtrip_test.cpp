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

#include <algorithm>
#include <string_view>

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
