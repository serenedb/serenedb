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

#include <string_view>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/info/alter.hpp"
#include "server/parser/info/create_tablespace.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/statement/alter.hpp"
#include "server/parser/statement/create.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

TEST(OwnerRoleTest, DistinguishesIdentifiersFromRoleKeywords) {
  struct Owner {
    std::string_view input;
    std::string_view expected;
  };
  constexpr Owner kOwners[] = {
    {"reporter", "reporter"},
    {"\"Reporter\"", "\"Reporter\""},
    {"admin", "admin"},
    {"current_user", "CURRENT_USER"},
    {"SESSION_USER", "SESSION_USER"},
    {"current_role", "CURRENT_ROLE"},
    {"\"CURRENT_USER\"", "\"CURRENT_USER\""},
    {"\"session_user\"", "\"session_user\""},
  };

  for (const auto& [input, expected] : kOwners) {
    for (const auto* prefix :
         {"ALTER SUBSCRIPTION sub OWNER TO ", "ALTER TABLE tbl OWNER TO "}) {
      auto parser = duckdb::Parser::GetBuiltinParser();
      const auto sql = absl::StrCat(prefix, input);
      SCOPED_TRACE(sql);
      parser.ParseQuery(sql);
      ASSERT_EQ(parser.statements.size(), 1);
      const auto& alter = irs::utils::downCast<duckdb::AlterStatement>(
        *parser.statements.front());
      const auto& change =
        irs::utils::downCast<duckdb::SetOwnerInfo>(*alter.info);
      EXPECT_EQ(change.owner.ToString(), expected);
    }
    auto parser = duckdb::Parser::GetBuiltinParser();
    const auto sql =
      absl::StrCat("CREATE TABLESPACE ts OWNER ", input, " LOCATION '/tmp'");
    SCOPED_TRACE(sql);
    parser.ParseQuery(sql);
    ASSERT_EQ(parser.statements.size(), 1);
    const auto& create =
      irs::utils::downCast<duckdb::CreateStatement>(*parser.statements.front());
    const auto& tablespace =
      irs::utils::downCast<duckdb::CreateTablespaceInfo>(*create.info);
    EXPECT_EQ(tablespace.owner.ToString(), expected);
  }
}

}  // namespace
