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

#include <cstdint>
#include <future>
#include <string_view>
#include <yaclib/algo/wait_group.hpp>

#include "server/session/connection.hpp"
#include "server/session/prepared_statement.hpp"
#include "server/session/result/query_result.hpp"

namespace {

TEST(QueryStatementTest, ConcurrentPrepareWhileReplacingTable) {
  duckdb::Connection setup;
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
  duckdb::Connection reader;
  duckdb::Connection writer;
  for (auto* connection : {&reader, &writer}) {
    connection->Query("SET search_path = concurrent_prepared")->ThrowIfError();
  }
  yaclib::WaitGroup<> start{2};
  const auto repeat = [&](duckdb::Connection& con, std::string_view sql) {
    start.Done();
    start.Wait();
    for (uint32_t i = 0; i < 1000; ++i) {
      auto prepared = con.Prepare(sql);
      ASSERT_FALSE(prepared->HasError()) << i << " " << prepared->GetError();
      auto result = prepared->Execute({});
      ASSERT_FALSE(result->HasError()) << i << " " << result->GetError();
      if (&con == &reader) {
        ASSERT_EQ(result->RowCount(), 10) << i;
      }
    }
  };
  auto select = std::async(std::launch::async,
                           [&] { repeat(reader, "SELECT * FROM foo"); });
  repeat(writer, "CREATE OR REPLACE TABLE foo AS SELECT * FROM foo");
  select.get();
}

}  // namespace
