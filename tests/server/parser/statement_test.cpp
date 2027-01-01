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
#include <absl/strings/str_join.h>

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "server/catalog/definition/tree.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/parser/statement/visit_query.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

std::vector<std::string> StatementTexts(std::string_view sql) {
  auto parser = duckdb::Parser::GetBuiltinParser();
  parser.ParseQuery(sql);
  std::vector<std::string> texts;
  for (const auto& statement : parser.statements) {
    texts.push_back(statement->query);
  }
  return texts;
}

TEST(StatementTest, TextOfAStatementBeginsWithTheCommentsBeforeIt) {
  const std::vector<std::string> script{
    "-- one\nSELECT 1; ; ", "/* two */ SELECT 2;\n\t", "SELECT 3 -- end\n"};
  EXPECT_EQ(StatementTexts("\n " + absl::StrJoin(script, "")), script);
  EXPECT_EQ(StatementTexts(" ;;\t/* one */ SELECT 1"),
            std::vector<std::string>{"/* one */ SELECT 1"});
}

TEST(StatementTest, TextOfAPragmaEndsWithItsNamedParameters) {
  auto parser = duckdb::Parser::GetBuiltinParser();
  parser.ParseQuery("PRAGMA f(1, 2, 3, b = 5, a = 4)");
  ASSERT_EQ(parser.statements.size(), 1);
  EXPECT_EQ(parser.statements[0]->ToString(),
            "PRAGMA f(1, 2, 3, a = 4, b = 5);");
}

TEST(StatementTest, RowAssignedOnConflictIsPrintedAsWritten) {
  constexpr std::string_view kSql =
    "INSERT INTO t VALUES (1) ON CONFLICT (a) DO UPDATE SET "
    "(b, c) = (SELECT 2, 3), d = 4 WHERE (t.b > 5)";
  auto parser = duckdb::Parser::GetBuiltinParser();
  parser.ParseQuery(kSql);
  ASSERT_EQ(parser.statements.size(), 1);
  EXPECT_TRUE(parser.statements[0]->ToString().contains(
    "DO UPDATE SET (b, c) = (SELECT 2, 3), d = 4 WHERE (t.b > 5)"))
    << parser.statements[0]->ToString();
}

TEST(StatementTest, WindowFrameIsPrintedWithBothBounds) {
  struct Case {
    std::string_view written;
    std::string_view printed;
  };
  constexpr Case kCases[]{
    {"RANGE UNBOUNDED PRECEDING", ""},
    {"RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", ""},
    {"RANGE UNBOUNDED PRECEDING EXCLUDE TIES",
     " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE TIES"},
    {"ROWS UNBOUNDED PRECEDING",
     " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"},
    {"ROWS 1 PRECEDING", " ROWS BETWEEN 1 PRECEDING AND CURRENT ROW"},
    {"GROUPS CURRENT ROW EXCLUDE CURRENT ROW",
     " GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW"},
    {"RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
     " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"},
    {"RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
     " RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING"},
    {"ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING",
     " ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING"},
    {"RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING",
     " RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING"},
    {"GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING EXCLUDE GROUP",
     " GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING EXCLUDE GROUP"},
  };
  for (const auto& [written, printed] : kCases) {
    SCOPED_TRACE(written);
    auto parser = duckdb::Parser::GetBuiltinParser();
    parser.ParseQuery(
      absl::StrCat("SELECT sum(a) OVER (ORDER BY b ", written, ") FROM t"));
    ASSERT_EQ(parser.statements.size(), 1);
    const auto text = parser.statements[0]->ToString();
    EXPECT_TRUE(text.contains(absl::StrCat("(ORDER BY b", printed, ")")))
      << text;
  }
}

std::string EnumeratedConstants(duckdb::QueryNode& query) {
  std::string constants;
  duckdb::ParsedExpressionIterator::EnumerateQueryNodeChildren(
    query, [&](std::unique_ptr<duckdb::ParsedExpression>& child) {
      duckdb::ParsedExpressionIterator::VisitExpression<
        duckdb::ConstantExpression>(
        *child, [&](const duckdb::ConstantExpression& constant) {
          absl::StrAppend(&constants, constant.ToString());
        });
    });
  return constants;
}

std::string VisitedConstants(const duckdb::QueryNode& query) {
  std::string constants;
  sdb::catalog::VisitTree(
    query,
    sdb::catalog::TreeReader{
      .expression =
        [&](const duckdb::ParsedExpression& node) {
          if (node.GetExpressionClass() == duckdb::ExpressionClass::CONSTANT) {
            absl::StrAppend(&constants, node.ToString());
          }
        },
      .relation = [](const duckdb::TableRef&) {},
      .query = [](const duckdb::QueryNode&) {},
    });
  return constants;
}

TEST(StatementTest, WalksReachEveryPartOfAQueryInTheirOrder) {
  struct Case {
    std::string_view sql;
    std::string_view enumerated;
    std::string_view visited;
  };
  constexpr Case kCases[]{
    {"WITH c AS (SELECT 0) SELECT 1 FROM t AT (VERSION => 2) WHERE 3 "
     "GROUP BY 4 HAVING 5 QUALIFY 6 ORDER BY 7 LIMIT 8 OFFSET 9",
     "1435627890", "0213456789"},
    {"SELECT DISTINCT ON (3) 1 FROM f(2)", "123", "213"},
    {"SELECT 1 UNION SELECT 2 ORDER BY 3 LIMIT 4", "1234", "1234"},
    {"WITH RECURSIVE r AS (SELECT 1 UNION ALL SELECT 2) SELECT 3", "312",
     "123"},
    {"VALUES (1, 2), (3, 4)", "1234", "1234"},
    {"DESCRIBE SELECT 1", "1", "1"},
    {"SELECT * FROM (SELECT 1) AS a JOIN (SELECT 2) AS b ON 3", "123", "123"},
    {"SELECT * FROM (SELECT 1) AS a JOIN (SELECT 2) AS b "
     "NEAREST BY DISTANCE 3",
     "123", "123"},
    {"SELECT * FROM (SELECT 1) AS s PIVOT (sum(2) FOR a IN (3))", "123", "123"},
    {"SELECT * FROM (SELECT 1) AS s MATCH_RECOGNIZE (PARTITION BY 2 ORDER BY 3 "
     "MEASURES 4 AS m PATTERN (x) DEFINE x AS 5)",
     "23451", "12345"},
    {"INSERT INTO t VALUES (1) ON CONFLICT (a) WHERE 2 DO UPDATE SET b = 3 "
     "WHERE 4 RETURNING 5",
     "15234", "12345"},
    {"UPDATE t SET a = 2 FROM (SELECT 1) AS s WHERE 3 RETURNING 4", "1234",
     "1234"},
    {"DELETE FROM t USING (SELECT 1) AS s WHERE 2 RETURNING 3", "123", "123"},
    {"MERGE INTO t USING (SELECT 1) AS s ON 2 "
     "WHEN MATCHED AND 3 THEN UPDATE SET a = 4 "
     "WHEN NOT MATCHED THEN INSERT VALUES (5) RETURNING 6",
     "123456", "123456"},
    {"WITH c AS (COPY (SELECT 1) TO 'x' (HEADER 2)) SELECT 3", "312", "123"},
  };
  for (const auto& [sql, enumerated, visited] : kCases) {
    SCOPED_TRACE(sql);
    auto parser = duckdb::Parser::GetBuiltinParser();
    parser.ParseQuery(sql);
    ASSERT_EQ(parser.statements.size(), 1);
    uint32_t queries = 0;
    duckdb::VisitQuery(*parser.statements[0], [&](auto& query) {
      EXPECT_EQ(EnumeratedConstants(*query), enumerated);
      EXPECT_EQ(VisitedConstants(*query), visited);
      ++queries;
    });
    EXPECT_EQ(queries, 1);
  }
}

}  // namespace
