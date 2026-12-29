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

#include <gtest/gtest.h>

#include <initializer_list>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/common_table_expression_info.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/peg/compiled_grammar.hpp"
#include "server/parser/peg/tokenizer/highlight.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/simplified_token.hpp"
#include "server/parser/statement/select.hpp"
#include "server/session/connection.hpp"
#include "server/session/parse_iterator.hpp"

namespace duckdb {
namespace {

TEST(ParseIteratorTest, EmptyInputWhitespaceAndSeparators) {
  Connection con;
  for (const auto* sql : {"", " \t \n ", ";;; ;", "-- comment", "/* ; */;"}) {
    ParseIterator it{*con.context, sql};
    EXPECT_FALSE(it.Peek());
    EXPECT_FALSE(it.GetStatement());
    EXPECT_FALSE(it.HasMore());
    EXPECT_TRUE(con.ExtractStatements(sql).empty());
  }
}

TEST(ParseIteratorTest, RepeatedPeeksKeepTheSameStatementAndText) {
  Connection con;
  ParseIterator it{*con.context, "SELECT 1; SELECT 2; SELECT 3"};
  EXPECT_FALSE(it.GetStatement());
  for (const auto* text : {"SELECT 1", "SELECT 2", "SELECT 3"}) {
    ASSERT_TRUE(it.HasMore());
    ASSERT_TRUE(it.Peek());
    ASSERT_TRUE(it.Peek());
    ASSERT_TRUE(it.HasMore());
    auto statement = it.GetStatement();
    ASSERT_TRUE(statement);
    EXPECT_EQ(statement->type, StatementType::SELECT_STATEMENT);
    EXPECT_TRUE(statement->query.contains(text));
    EXPECT_EQ(statement->stmt_location.offset, 0);
    EXPECT_EQ(statement->stmt_location.length, statement->query.size());
    const auto parsed = con.ExtractStatements(statement->query);
    ASSERT_EQ(parsed.size(), 1);
    EXPECT_EQ(parsed[0]->ToString(), text);
    EXPECT_FALSE(it.GetStatement());
  }
  EXPECT_FALSE(it.Peek());
  EXPECT_FALSE(it.HasMore());
}

TEST(ParseIteratorTest, EmbeddedSemicolonsAndSkippedSeparators) {
  Connection con;
  const auto statements = con.ExtractStatements(
    ";; CREATE TABLE t(a text); -- ;\n INSERT INTO t VALUES (';'); ; /* ; */ "
    "SELECT * FROM t");
  ASSERT_EQ(statements.size(), 3);
  EXPECT_EQ(statements[0]->type, StatementType::CREATE_STATEMENT);
  EXPECT_TRUE(statements[0]->query.contains("CREATE TABLE"));
  EXPECT_EQ(statements[1]->type, StatementType::INSERT_STATEMENT);
  EXPECT_TRUE(statements[1]->query.contains("';'"));
  EXPECT_EQ(statements[2]->type, StatementType::SELECT_STATEMENT);
  ParseIterator bad{*con.context, "SELECT 1; SELECT * FROM"};
  ASSERT_TRUE(bad.Peek());
  ASSERT_TRUE(bad.GetStatement());
  EXPECT_THROW(bad.Peek(), ParserException);
}

TEST(ParseIteratorTest, TokensIncludeCommentsButNoEndSentinel) {
  constexpr std::string_view sql =
    "SELECT * FROM table WHERE i+1=3 AND j='hello'; --tokenize example query";
  const auto tokens = Parser::Tokenize(sql);
  using T = SimplifiedTokenType;
  const std::vector<std::pair<T, idx_t>> expected{
    {T::SIMPLIFIED_TOKEN_KEYWORD, 0},
    {T::SIMPLIFIED_TOKEN_OPERATOR, 7},
    {T::SIMPLIFIED_TOKEN_KEYWORD, 9},
    {T::SIMPLIFIED_TOKEN_KEYWORD, 14},
    {T::SIMPLIFIED_TOKEN_KEYWORD, 20},
    {T::SIMPLIFIED_TOKEN_IDENTIFIER, 26},
    {T::SIMPLIFIED_TOKEN_OPERATOR, 27},
    {T::SIMPLIFIED_TOKEN_NUMERIC_CONSTANT, 28},
    {T::SIMPLIFIED_TOKEN_OPERATOR, 29},
    {T::SIMPLIFIED_TOKEN_NUMERIC_CONSTANT, 30},
    {T::SIMPLIFIED_TOKEN_KEYWORD, 32},
    {T::SIMPLIFIED_TOKEN_IDENTIFIER, 36},
    {T::SIMPLIFIED_TOKEN_OPERATOR, 37},
    {T::SIMPLIFIED_TOKEN_STRING_CONSTANT, 38},
    {T::SIMPLIFIED_TOKEN_OPERATOR, 45},
    {T::SIMPLIFIED_TOKEN_COMMENT, 47},
  };
  ASSERT_EQ(tokens.size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ(tokens[i].type, expected[i].first);
    EXPECT_EQ(tokens[i].start, expected[i].second);
  }
  EXPECT_LT(tokens.back().start, sql.size());
}

std::vector<MatcherToken> Highlight(std::string_view sql) {
  std::vector<MatcherToken> tokens;
  HighlightTokenizerBehavior behavior{sql, tokens};
  CompiledGrammar::Base().GetTokenizer().TokenizeInput(behavior);
  return tokens;
}

void CheckTokens(
  std::string_view sql,
  std::initializer_list<std::pair<TokenType, std::string_view>> expected) {
  SCOPED_TRACE(sql);
  const auto tokens = Highlight(sql);
  ASSERT_EQ(tokens.size(), expected.size() + 1);
  size_t offset = 0;
  auto it = tokens.begin();
  for (auto [type, text] : expected) {
    offset = sql.find(text, offset);
    ASSERT_NE(offset, std::string_view::npos);
    EXPECT_EQ(it->type, type);
    EXPECT_EQ(it->text, text);
    EXPECT_EQ(it->offset, offset);
    EXPECT_NE(it->token_class, TokenClass::UNTERMINATED);
    offset += text.size();
    ++it;
  }
  EXPECT_EQ(it->type, TokenType::END_OF_INPUT);
  EXPECT_EQ(it->offset, sql.size());
}

TEST(ParseIteratorTest, HighlightsTokenSpansInBytes) {
  using enum TokenType;
  CheckTokens("SELECT \"my col\", 'it''s', $$d$$, 1e5, a <> b -- c\n/* d */;",
              {{KEYWORD, "SELECT"},
               {IDENTIFIER, "\"my col\""},
               {OPERATOR, ","},
               {STRING_LITERAL, "'it''s'"},
               {OPERATOR, ","},
               {STRING_LITERAL, "$$d$$"},
               {OPERATOR, ","},
               {NUMBER_LITERAL, "1e5"},
               {OPERATOR, ","},
               {IDENTIFIER, "a"},
               {OPERATOR, "<>"},
               {IDENTIFIER, "b"},
               {COMMENT, "-- c\n"},
               {COMMENT, "/* d */"},
               {TERMINATOR, ";"}});
  CheckTokens("select Select foo \"select\"", {{KEYWORD, "select"},
                                               {KEYWORD, "Select"},
                                               {IDENTIFIER, "foo"},
                                               {IDENTIFIER, "\"select\""}});
  CheckTokens("SELECT 'é'; SELECT ';'; -- ;\r\nSELECT 2; -- end",
              {{KEYWORD, "SELECT"},
               {STRING_LITERAL, "'é'"},
               {TERMINATOR, ";"},
               {KEYWORD, "SELECT"},
               {STRING_LITERAL, "';'"},
               {TERMINATOR, ";"},
               {COMMENT, "-- ;\r"},
               {KEYWORD, "SELECT"},
               {NUMBER_LITERAL, "2"},
               {TERMINATOR, ";"},
               {COMMENT, "-- end"}});
  CheckTokens(" \t\n", {});
}

TEST(ParseIteratorTest, HighlightsParametersAndOperatorBoundaries) {
  using enum TokenType;
  CheckTokens("SELECT $1, $foo", {{KEYWORD, "SELECT"},
                                  {OPERATOR, "$"},
                                  {NUMBER_LITERAL, "1"},
                                  {OPERATOR, ","},
                                  {OPERATOR, "$"},
                                  {IDENTIFIER, "foo"}});
  CheckTokens(
    "a+-b",
    {{IDENTIFIER, "a"}, {OPERATOR, "+"}, {OPERATOR, "-"}, {IDENTIFIER, "b"}});
  for (const auto op : {"~+", "->>"}) {
    CheckTokens(std::string("a") + op + "b",
                {{IDENTIFIER, "a"}, {OPERATOR, op}, {IDENTIFIER, "b"}});
  }
  CheckTokens("f(1,2)", {{IDENTIFIER, "f"},
                         {OPERATOR, "("},
                         {NUMBER_LITERAL, "1"},
                         {OPERATOR, ","},
                         {NUMBER_LITERAL, "2"},
                         {OPERATOR, ")"}});
}

TEST(ParseIteratorTest, UnterminatedTokensIncludeAllRemainingBytes) {
  using enum TokenType;
  for (const auto& [type, text] : {std::pair{STRING_LITERAL, "'abc"},
                                   {IDENTIFIER, "\"abc"},
                                   {COMMENT, "/* abc"},
                                   {STRING_LITERAL, "$tag$abc"}}) {
    SCOPED_TRACE(text);
    const auto sql = std::string("SELECT ") + text;
    const auto tokens = Highlight(sql);
    ASSERT_EQ(tokens.size(), 3);
    EXPECT_EQ(tokens[1].type, type);
    EXPECT_EQ(tokens[1].text, text);
    EXPECT_EQ(tokens[1].offset, 7);
    EXPECT_EQ(tokens[1].token_class, TokenClass::UNTERMINATED);
  }
}

TEST(ParseIteratorTest, StarReplacementRetainsItsParameter) {
  Connection con;
  auto statements = con.ExtractStatements(
    "SELECT * REPLACE(i * $n AS i) FROM range(1,10) t(i)");
  ASSERT_EQ(statements.size(), 1);
  const auto& select = downCast<SelectStatement>(*statements[0]);
  const auto& node = downCast<SelectNode>(*select.node);
  ASSERT_EQ(node.select_list.size(), 1);
  EXPECT_TRUE(node.select_list[0]->HasParameter());
}

TEST(ParseIteratorTest, RenderingReturningClausesKeepsAliases) {
  Connection con;
  con.Query("CREATE TEMP TABLE effects(id INTEGER)")->ThrowIfError();
  for (const auto* sql :
       {"INSERT INTO effects(id) VALUES (1) RETURNING id AS inserted",
        "UPDATE effects SET id = 1 RETURNING id AS updated",
        "DELETE FROM effects WHERE (id = 1) RETURNING id AS deleted"}) {
    auto statements = con.ExtractStatements(sql);
    ASSERT_EQ(statements.size(), 1);
    const auto rendered = statements.front()->ToString();
    const std::string_view text{sql};
    EXPECT_TRUE(rendered.ends_with(text.substr(text.find("RETURNING"))))
      << rendered;
    auto prepared = con.Prepare(std::move(statements.front()));
    ASSERT_FALSE(prepared->HasError()) << prepared->GetError();
    auto result = prepared->Execute({});
    result->ThrowIfError();
    ASSERT_EQ(result->ColumnCount(), 1);
    EXPECT_EQ(result->ColumnName(0),
              Identifier{text.substr(text.rfind(' ') + 1)});
    EXPECT_EQ(result->RowCount(), 1);
  }
}

TEST(ParseIteratorTest, CteCopiesOwnTheirAliasesPayloadAndSelectList) {
  SelectNode query;
  auto entry = std::make_unique<CommonTableExpressionInfo>();
  entry->aliases.emplace_back("cte_alias");
  entry->payload_aggregates.push_back(ConstantExpression::Integer(42));
  auto select = std::make_unique<SelectNode>();
  select->select_list.push_back(
    std::make_unique<ColumnRefExpression>(Identifier{"result_column"}));
  entry->query_node = std::move(select);
  entry->materialized = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
  entry->is_trigger_generated = true;
  entry->is_at_top_of_body = true;
  entry->rows_of = 3;
  const auto& original = *entry;
  query.cte_map.map.insert(Identifier{"cte"}, std::move(entry));
  auto copied = query.Copy();
  ASSERT_EQ(copied->cte_map.map.size(), 1);
  auto& copy = *copied->cte_map.map.at("cte");
  EXPECT_TRUE(original.Equals(copy));
  EXPECT_EQ(copy.materialized, original.materialized);
  EXPECT_EQ(copy.is_trigger_generated, original.is_trigger_generated);
  EXPECT_EQ(copy.is_at_top_of_body, original.is_at_top_of_body);
  EXPECT_EQ(copy.rows_of, original.rows_of);
  ASSERT_EQ(copy.aliases, original.aliases);
  ASSERT_EQ(copy.payload_aggregates.size(), 1);
  EXPECT_NE(copy.payload_aggregates[0].get(),
            original.payload_aggregates[0].get());
  EXPECT_NE(copy.query_node.get(), original.query_node.get());
  auto& output = downCast<SelectNode>(*copy.query_node).select_list;
  ASSERT_EQ(output.size(), 1);
  copy.aliases[0] = "changed";
  copy.payload_aggregates[0]->SetAlias("changed");
  output[0]->SetAlias("changed");
  EXPECT_EQ(original.aliases[0], "cte_alias");
  EXPECT_FALSE(original.payload_aggregates[0]->HasAlias());
  EXPECT_FALSE(
    downCast<SelectNode>(*original.query_node).select_list[0]->HasAlias());
}

}  // namespace
}  // namespace duckdb
