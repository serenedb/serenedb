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

#include <iresearch/common/enums/on_create_conflict.hpp>
#include <iresearch/common/exception/parser_exception.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/parser/statement/attach_statement.hpp>
#include <iresearch/parser/statement/connect_statement.hpp>
#include <string_view>

#include "tests_shared.hpp"

namespace {

using duckdb::AttachStatement;
using duckdb::ConnectStatement;
using duckdb::OnCreateConflict;
using duckdb::Parser;

constexpr std::string_view kConnectTemporary =
  "CONNECT TO NEW TEMPORARY EXTERNAL RESOURCE 'quack@local' (region "
  "'eu-west-1')";

template<typename Statement>
void CheckResource(std::string_view sql, auto check) {
  SCOPED_TRACE(sql);
  auto parser = Parser::GetBuiltinParser();
  parser.ParseQuery(sql);
  ASSERT_EQ(parser.statements.size(), 1);
  const auto& statement = parser.statements.front();
  ASSERT_EQ(statement->type, Statement::TYPE);
  const auto& info = statement->Cast<Statement>().info;
  ASSERT_TRUE(info);
  ASSERT_TRUE(info->external_resource);
  check(*info);
}

TEST(ExternalResourceTest, AttachTemporaryRoundTrip) {
  CheckResource<AttachStatement>(
    "ATTACH TO NEW TEMPORARY EXTERNAL RESOURCE 'quack@local' "
    "(INSTANCE 'r7i.16xlarge', REGION 'eu-west-1') AS my_db (READ_ONLY)",
    [](const auto& info) {
      const auto& resource = *info.external_resource;
      EXPECT_TRUE(resource.reference_name.empty());
      EXPECT_EQ(resource.provider, "quack@local");
      EXPECT_EQ(resource.parsed_params.size(), 2);
      EXPECT_TRUE(resource.parsed_params.contains("INSTANCE"));
      EXPECT_TRUE(resource.parsed_params.contains("REGION"));
      EXPECT_EQ(info.name.GetIdentifierName(), "my_db");

      const auto sql = info.ToString();
      EXPECT_TRUE(sql.contains("ATTACH TO NEW TEMPORARY EXTERNAL RESOURCE"));
      EXPECT_TRUE(sql.contains("quack@local"));
      EXPECT_TRUE(sql.contains("AS my_db"));
      CheckResource<AttachStatement>(sql, [](const auto& reparsed) {
        EXPECT_EQ(reparsed.external_resource->parsed_params.size(), 2);
        EXPECT_EQ(reparsed.name.GetIdentifierName(), "my_db");
        EXPECT_TRUE(reparsed.ToString().contains(
          "ATTACH TO NEW TEMPORARY EXTERNAL RESOURCE"));
      });
    });
}

TEST(ExternalResourceTest, AttachReferenceRoundTrip) {
  CheckResource<AttachStatement>(
    "ATTACH TO EXTERNAL RESOURCE beefy AS my_db", [](const auto& info) {
      const auto& resource = *info.external_resource;
      EXPECT_EQ(resource.reference_name, "beefy");
      EXPECT_TRUE(resource.provider.empty());
      EXPECT_TRUE(resource.parsed_params.empty());
      EXPECT_EQ(info.name.GetIdentifierName(), "my_db");

      const auto sql = info.ToString();
      EXPECT_TRUE(sql.contains("ATTACH TO EXTERNAL RESOURCE beefy"));
      EXPECT_FALSE(sql.contains("CREATE"));
      CheckResource<AttachStatement>(sql, [](const auto& reparsed) {
        EXPECT_EQ(reparsed.external_resource->reference_name, "beefy");
      });
    });
}

TEST(ExternalResourceTest, ConnectTemporaryRoundTrip) {
  CheckResource<ConnectStatement>(kConnectTemporary, [](const auto& info) {
    EXPECT_EQ(info.external_resource->parsed_params.size(), 1);
    const auto sql = info.ToString();
    EXPECT_TRUE(sql.contains("CONNECT TO NEW TEMPORARY EXTERNAL RESOURCE"));
    EXPECT_TRUE(sql.contains("quack@local"));
    CheckResource<ConnectStatement>(
      sql, [&](const auto& reparsed) { EXPECT_EQ(reparsed.ToString(), sql); });
  });
}

TEST(ExternalResourceTest, QuotedOptionsAndConflictClauses) {
  CheckResource<AttachStatement>(
    "ATTACH TO NEW TEMPORARY EXTERNAL RESOURCE 'quack@local' "
    "(\"weird param\" 'v') AS my_db (\"weird option\" 'w')",
    [](auto& info) {
      const auto sql = info.ToString();
      EXPECT_TRUE(sql.contains("\"weird param\""));
      EXPECT_TRUE(sql.contains("\"weird option\""));
      const auto check_alias = [](const auto& reparsed) {
        EXPECT_EQ(reparsed.name.GetIdentifierName(), "my_db");
      };
      CheckResource<AttachStatement>(sql, check_alias);

      // The external resource grammar has no place for a conflict clause.
      info.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
      const auto ignore = info.ToString();
      EXPECT_FALSE(ignore.contains("IF NOT EXISTS"));
      CheckResource<AttachStatement>(ignore, check_alias);

      info.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
      const auto replace = info.ToString();
      EXPECT_FALSE(replace.contains("OR REPLACE"));
      CheckResource<AttachStatement>(replace, check_alias);
    });
}

TEST(ExternalResourceTest, ConnectOptionLists) {
  CheckResource<ConnectStatement>(kConnectTemporary, [](const auto& info) {
    EXPECT_EQ(info.external_resource->parsed_params.size(), 1);
    EXPECT_TRUE(info.parsed_options.empty());
    EXPECT_TRUE(info.options.empty());
  });

  CheckResource<ConnectStatement>(
    "CONNECT TO EXTERNAL RESOURCE beefy (token 'abc')", [](const auto& info) {
      const auto check_reference = [](const auto& connection) {
        EXPECT_EQ(connection.external_resource->reference_name, "beefy");
        EXPECT_EQ(connection.parsed_options.size() + connection.options.size(),
                  1);
      };
      check_reference(info);
      const auto sql = info.ToString();
      EXPECT_TRUE(sql.contains("token"));
      CheckResource<ConnectStatement>(sql, check_reference);
    });

  // CONNECT has no alias separating resource and connection options, so two
  // lists must fail during parsing.
  auto parser = Parser::GetBuiltinParser();
  EXPECT_THROW(parser.ParseQuery("CONNECT TO NEW TEMPORARY EXTERNAL RESOURCE "
                                 "'quack@local' (region 'x') (token 'abc')"),
               duckdb::ParserException);
}

}  // namespace
