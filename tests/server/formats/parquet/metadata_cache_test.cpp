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
#include <gtest/gtest.h>

#include <string>

#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace sdb {
namespace {

class ParquetMetadataCacheTest : public TestBase {};

TEST_F(ParquetMetadataCacheTest, SessionsShareTheMetadataOfAFile) {
  duckdb::Connection one;
  duckdb::Connection two;
  const auto run = [](duckdb::Connection& connection, const std::string& sql) {
    auto result = connection.Query(sql);
    return result->HasError() ? result->GetError()
                              : result->Collection().GetValue(0, 0).ToString();
  };
  for (auto* connection : {&one, &two}) {
    ASSERT_FALSE(
      connection->Query("SET parquet_metadata_cache = true")->HasError());
  }
  const auto path = (test_dir() / "shared.parquet").string();
  const auto count =
    absl::StrCat("SELECT count(*) FROM read_parquet('", path, "')");
  ASSERT_EQ("3",
            run(one, absl::StrCat("COPY (FROM range(3)) TO '", path, "'")));
  const auto& cache = duckdb::GlobalObjectCache::Get();
  const auto& objects = irs::Runtime::Get().Objects();
  const auto entries = cache.GetEntryCount(objects);
  EXPECT_EQ("3", run(one, count));
  EXPECT_EQ(entries + 1, cache.GetEntryCount(objects));
  EXPECT_EQ("3", run(two, count));
  EXPECT_EQ(entries + 1, cache.GetEntryCount(objects));
}

}  // namespace
}  // namespace sdb
