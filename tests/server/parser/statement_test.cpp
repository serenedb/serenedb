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

#include <absl/strings/str_join.h>

#include "server/parser/parser.hpp"
#include "server/parser/sql_statement.hpp"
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

}  // namespace
