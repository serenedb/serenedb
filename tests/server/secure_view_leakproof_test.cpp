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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <gtest/gtest.h>

#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/main/extension/extension_loader.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <string>

namespace {

void Reveal(duckdb::DataChunk& args, duckdb::ExpressionState&,
            duckdb::Vector& result) {
  duckdb::UnaryExecutor::Execute<duckdb::string_t, bool>(
    args.data[0], result, args.size(), [](duckdb::string_t input) {
      if (input.GetString() != "visible") {
        throw duckdb::InvalidInputException("revealed %s", input.GetString());
      }
      return true;
    });
}

void Exec(duckdb::Connection& con, const std::string& sql) {
  auto result = con.Query(sql);
  ASSERT_FALSE(result->HasError()) << sql << ": " << result->GetError();
}

void ExpectOnlyRowOne(duckdb::Connection& con, const std::string& sql) {
  auto result = con.Query(sql);
  ASSERT_FALSE(result->HasError()) << sql << ": " << result->GetError();
  ASSERT_EQ(result->RowCount(), 1U) << sql;
  EXPECT_EQ(result->Collection().GetValue(0, 0), duckdb::Value::INTEGER(1))
    << sql;
}

TEST(SecureViewLeakproof, RunsAFunctionNotMarkedLeakproofOnlyOnReturnedRows) {
  auto& db = irs::DuckDBEngine::Instance().instance();
  duckdb::ExtensionLoader loader{db, "secure_view_leakproof_test"};
  loader.RegisterFunction(duckdb::ScalarFunction{"svl_reveal",
                                                 {duckdb::LogicalType::VARCHAR},
                                                 duckdb::LogicalType::BOOLEAN,
                                                 Reveal});
  duckdb::ScalarFunction leakproof{"svl_reveal_leakproof",
                                   {duckdb::LogicalType::VARCHAR},
                                   duckdb::LogicalType::BOOLEAN,
                                   Reveal};
  leakproof.SetLeakproof();
  loader.RegisterFunction(std::move(leakproof));

  duckdb::Connection con{db};
  absl::Cleanup drop = [&] {
    con.Query("DROP VIEW IF EXISTS svl_joined");
    con.Query("DROP TABLE IF EXISTS svl_secrets");
    con.Query("DROP TABLE IF EXISTS svl_allowed");
  };
  Exec(con,
       "CREATE TABLE svl_secrets AS SELECT * FROM (VALUES (1, 'visible'), (2, "
       "'top_secret')) t(id, s)");
  Exec(con, "CREATE TABLE svl_allowed AS SELECT 1 AS id");
  Exec(con,
       "CREATE SECURE VIEW svl_joined AS SELECT s.id, s.s FROM svl_secrets s "
       "JOIN svl_allowed a ON s.id = a.id");
  Exec(con, "SET disabled_optimizers = 'join_filter_pushdown'");

  ExpectOnlyRowOne(con, "SELECT id FROM svl_joined WHERE svl_reveal(s)");
  ExpectOnlyRowOne(
    con,
    "SELECT id FROM svl_joined WHERE NOT svl_reveal(s) IS NULL AND id = 1");

  auto result =
    con.Query("SELECT id FROM svl_joined WHERE svl_reveal_leakproof(s)");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(result->GetError(), "top_secret"))
    << result->GetError();
}

}  // namespace
