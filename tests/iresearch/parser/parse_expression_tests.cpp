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

#include <iresearch/common/exception/parser_exception.hpp>
#include <iresearch/common/query_location.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/parser.hpp>
#include <string_view>
#include <type_traits>

#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using duckdb::ColumnRefExpression;
using duckdb::FunctionExpression;
using duckdb::IdentifierCaseMode;
using duckdb::Parser;
using duckdb::ParserOptions;
using duckdb::QueryLocation;

static_assert(!std::is_default_constructible_v<Parser>);
static_assert(!std::is_default_constructible_v<ParserOptions>);

TEST(ParseExpressionTest, QueryLocationConversionsAndMerge) {
  EXPECT_FALSE(QueryLocation{}.IsValid());
  EXPECT_FALSE(QueryLocation::Invalid().IsValid());

  const QueryLocation location{5, 3};
  ASSERT_TRUE(location.IsValid());
  EXPECT_EQ(location.Start(), 5);
  EXPECT_EQ(location.End(), 8);

  const duckdb::optional_idx index = location;
  EXPECT_EQ(index.GetIndex(), 5);
  const QueryLocation point = duckdb::optional_idx{9};
  EXPECT_EQ(point.offset, 9);
  EXPECT_EQ(point.length, 0);
  EXPECT_FALSE(QueryLocation{duckdb::optional_idx{}}.IsValid());

  const QueryLocation left{2, 2};
  EXPECT_EQ(left.Merge(QueryLocation(6, 1)), QueryLocation(2, 5));
  EXPECT_EQ(left.Merge(QueryLocation::Invalid()), left);
  EXPECT_EQ(QueryLocation::Invalid().Merge(left), left);
}

TEST(ParseExpressionTest, LocationSpansTheWholeExpression) {
  auto parser = Parser::GetBuiltinParser();
  for (std::string_view input : {"42", "abc", "tbl.abc"}) {
    SCOPED_TRACE(input);
    const auto expressions = parser.ParseExpressionList(input);
    ASSERT_EQ(expressions.size(), 1);
    const auto location = expressions.front()->GetQueryLocation();
    EXPECT_TRUE(location.IsValid());
    EXPECT_EQ(location.length, input.size());
  }
}

TEST(ParseExpressionTest, ExpressionLists) {
  auto parser = Parser::GetBuiltinParser();
  EXPECT_EQ(parser.ParseExpressionList("x").size(), 1);
  EXPECT_EQ(parser.ParseExpressionList("x, y, z").size(), 3);
  EXPECT_EQ(parser.ParseExpressionList("FIRST(x) AS x").size(), 1);
  EXPECT_EQ(parser.ParseExpressionList("x + 1, y * 2").size(), 2);
}

TEST(ParseExpressionTest, RejectsQueryClauses) {
  auto parser = Parser::GetBuiltinParser();
  for (std::string_view input :
       {"FIRST(x) AS x WHERE x = 'bad'", "first(x) AS x HAVING x",
        "first(x) AS x QUALIFY x", "first(x) AS x USING SAMPLE 1 ROWS",
        "first(x) AS x GROUP BY x", "first(x) AS x ORDER BY x", "x LIMIT 1"}) {
    SCOPED_TRACE(input);
    EXPECT_THROW(parser.ParseExpressionList(input), duckdb::ParserException);
  }
}

std::string_view ColumnName(const duckdb::ParsedExpression& expression) {
  return expression.Cast<ColumnRefExpression>()
    .GetColumnName()
    .GetIdentifierName();
}

const duckdb::Identifier& FunctionName(
  const duckdb::ParsedExpression& expression) {
  return expression.Cast<FunctionExpression>().GetQualifiedName().Name();
}

TEST(ParseExpressionTest, ParserKeepsItsOriginalSettings) {
  auto db = tests::NewInstance();
  duckdb::Connection connection{db};
  for (auto* sql : {"SET integer_division = true",
                    "SET preserve_identifier_case = 'lowercase'"}) {
    const auto result = connection.Query(sql);
    ASSERT_FALSE(result->HasError()) << sql << " " << result->GetError();
  }

  // SereneDB always gives ~ PostgreSQL's partial-match semantics. SIMILAR TO
  // keeps the full-match check without DuckDB's regex_match_operator_semantics.
  constexpr std::string_view kInput =
    "MixedCase, 3 / 2, 'abc' ~ 'b', 'abc' SIMILAR TO 'b'";
  Parser parser{*connection.context};
  auto expressions = parser.ParseExpressionList(kInput);
  ASSERT_EQ(expressions.size(), 4);
  EXPECT_EQ(ColumnName(*expressions[0]), "mixedcase");
  EXPECT_EQ(FunctionName(*expressions[1]), "//");
  EXPECT_EQ(FunctionName(*expressions[2]), "regexp_matches");
  EXPECT_EQ(FunctionName(*expressions[3]), "regexp_full_match");

  expressions = Parser::GetBuiltinParser().ParseExpressionList(kInput);
  ASSERT_EQ(expressions.size(), 4);
  EXPECT_EQ(ColumnName(*expressions[0]), "MixedCase");
  EXPECT_EQ(FunctionName(*expressions[1]), "/");
  EXPECT_EQ(FunctionName(*expressions[2]), "regexp_matches");
  EXPECT_EQ(FunctionName(*expressions[3]), "regexp_full_match");

  const auto result = connection.Query("SET integer_division = false");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  expressions = parser.ParseExpressionList("3 / 2");
  ASSERT_EQ(expressions.size(), 1);
  EXPECT_EQ(FunctionName(*expressions.front()), "//");
  expressions = Parser(*connection.context).ParseExpressionList("3 / 2");
  ASSERT_EQ(expressions.size(), 1);
  EXPECT_EQ(FunctionName(*expressions.front()), "/");

  expressions = Parser(*connection.context, IdentifierCaseMode::PRESERVE_CASE)
                  .ParseExpressionList("MixedCase");
  ASSERT_EQ(expressions.size(), 1);
  EXPECT_EQ(ColumnName(*expressions.front()), "MixedCase");
}

TEST(ParseExpressionTest, CustomStandaloneOptions) {
  auto options = ParserOptions::Builtin();
  options.integer_division = true;
  options.identifier_case_mode = IdentifierCaseMode::UPPERCASE;
  const auto expressions =
    Parser(options).ParseExpressionList("MixedCase, 3 / 2");
  ASSERT_EQ(expressions.size(), 2);
  EXPECT_EQ(ColumnName(*expressions[0]), "MIXEDCASE");
  EXPECT_EQ(FunctionName(*expressions[1]), "//");
}

TEST(ParseExpressionTest, XmlFunctionCalls) {
  const auto expressions = Parser::GetBuiltinParser().ParseExpressionList(
    "XMLCONCAT(a, b, c), a IS DOCUMENT, a IS NOT DOCUMENT, "
    "NOT a IS DOCUMENT AND b IS NOT NULL");
  ASSERT_EQ(expressions.size(), 4);
  EXPECT_EQ(expressions[0]->ToString(), "\"xmlconcat\"(a, b, c)");
  EXPECT_EQ(expressions[1]->ToString(), "xml_is_well_formed_document(a)");
  EXPECT_EQ(expressions[2]->ToString(), "(NOT xml_is_well_formed_document(a))");
  EXPECT_EQ(expressions[3]->ToString(),
            "((NOT xml_is_well_formed_document(a)) AND (b IS NOT NULL))");
}

}  // namespace
