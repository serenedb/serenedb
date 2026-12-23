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
#include <gtest/gtest.h>

#include <future>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/prepared_statement.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <string>
#include <string_view>
#include <yaclib/algo/wait_group.hpp>

namespace {

TEST(QueryStatementTest, PivotExpansionPreservesFollowingStatement) {
  duckdb::Connection con{irs::Runtime::Get().Db()};
  constexpr std::string_view kSql =
    "PIVOT (SELECT 'a' AS col) ON col using first(col);SELECT 42;";
  const auto statements = con.ExtractStatements(kSql);
  ASSERT_EQ(statements.size(), 3);

  auto result = con.Query(kSql);
  ASSERT_TRUE(result);
  result->ThrowIfError();
  ASSERT_TRUE(result->next);
  auto& next = *result->next;
  next.ThrowIfError();
  EXPECT_FALSE(next.next);
  ASSERT_EQ(result->RowCount(), 1);
  EXPECT_EQ(result->Collection().GetValue(0, 0).GetValue<std::string>(), "a");
  ASSERT_EQ(next.RowCount(), 1);
  EXPECT_EQ(next.Collection().GetValue(0, 0).GetValue<int32_t>(), 42);
}

TEST(QueryStatementTest, ConcurrentPrepareWhileReplacingTable) {
  auto& db = irs::Runtime::Get().Db();
  duckdb::Connection setup{db};
  // Both workers must see the same table. A temporary table would be private
  // to the connection that created it.
  setup.Query("CREATE SCHEMA concurrent_prepared")->ThrowIfError();
  absl::Cleanup drop = [&] {
    auto result = setup.Query("DROP SCHEMA concurrent_prepared CASCADE");
    EXPECT_FALSE(result->HasError()) << result->GetError();
  };
  setup
    .Query(
      "CREATE TABLE concurrent_prepared.foo AS "
      "SELECT unnest(generate_series(1, 10))")
    ->ThrowIfError();
  duckdb::Connection reader{db};
  duckdb::Connection writer{db};
  for (auto* connection : {&reader, &writer}) {
    connection->Query("SET search_path = concurrent_prepared")->ThrowIfError();
  }
  yaclib::WaitGroup<> start{1};
  const auto repeat = [&](duckdb::Connection& con, std::string_view sql) {
    start.Wait();
    for (size_t i = 0; i < 1000; ++i) {
      auto prepared = con.Prepare(sql);
      ASSERT_FALSE(prepared->HasError()) << i << " " << prepared->GetError();
      auto result = prepared->Execute();
      ASSERT_FALSE(result->HasError()) << i << " " << result->GetError();
    }
  };
  auto select = std::async(std::launch::async,
                           [&] { repeat(reader, "SELECT * FROM foo"); });
  start.Done();
  repeat(writer, "CREATE OR REPLACE TABLE foo AS SELECT * FROM foo");
  select.get();
}

}  // namespace
