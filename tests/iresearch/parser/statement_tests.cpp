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

#include <iresearch/parser/parser.hpp>
#include <iresearch/parser/sql_statement.hpp>

#include "tests_shared.hpp"

namespace {

TEST(StatementTest, DeprecatedPragmaParsesWithoutAClient) {
  auto parser = duckdb::Parser::GetBuiltinParser();
  parser.ParseQuery("PRAGMA threads = 4");
  ASSERT_EQ(parser.statements.size(), 1);
  EXPECT_EQ(parser.statements[0]->ToString(), "SET threads TO 4;");
}

TEST(StatementTest, TextOfAStatementStartsWhereThePreviousEnded) {
  auto parser = duckdb::Parser::GetBuiltinParser();
  parser.ParseQuery(";; -- one\nSELECT 1; ; /* two */ SELECT 2 -- end");
  ASSERT_EQ(parser.statements.size(), 2);
  EXPECT_EQ(parser.statements[0]->query, " -- one\nSELECT 1; ;");
  EXPECT_EQ(parser.statements[1]->query, " /* two */ SELECT 2 -- end");
}

}  // namespace
