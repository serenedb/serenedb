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
#include <absl/strings/str_cat.h>

#include <cstdint>
#include <memory>
#include <string>

#include "iresearch/runtime/runtime.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/io/cache/unchanged_validators.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

class ParquetCacheSizeTest : public TestBase {};

TEST_F(ParquetCacheSizeTest,
       ChangedSizeInvalidatesMetadataEvenWithTheSameValidators) {
  const tests::ScopedSetting cache_local{"cache_local_files",
                                         duckdb::Value::BOOLEAN(true)};
  auto& files = irs::Runtime::Get().Files();
  duckdb::LocalFileSystem local;
  duckdb::Connection connection;
  ASSERT_FALSE(
    connection.Query("SET parquet_metadata_cache = true")->HasError());
  for (const bool has_tag : {true, false}) {
    files.RegisterSubSystem(
      std::make_unique<duckdb::cache_test::UnchangedValidatorsFileSystem>(
        test_dir(), has_tag));
    absl::Cleanup unregister = [&] {
      files.UnregisterSubSystem("UnchangedValidatorsFileSystem");
    };
    for (const bool listed : {true, false}) {
      const auto prefix =
        (test_dir() / absl::StrCat("versions_", has_tag, "_", listed, "_"))
          .string();
      const auto path = prefix + "main.parquet";
      const auto other = prefix + "other.parquet";
      auto result = connection.Query(absl::StrCat("COPY (SELECT 42 AS i) TO '",
                                                  other, "' (FORMAT parquet)"));
      ASSERT_FALSE(result->HasError()) << result->GetError();
      for (const int64_t rows : {10, 5000, 1000}) {
        local.TryRemoveFile(path);
        result = connection.Query(
          absl::StrCat("COPY (SELECT range AS i FROM range(", rows, ")) TO '",
                       path, "' (FORMAT parquet)"));
        ASSERT_FALSE(result->HasError()) << result->GetError();
        result = connection.Query(
          listed ? absl::StrCat("SELECT count(*) FROM read_parquet('", prefix,
                                "*.parquet')")
                 : absl::StrCat("SELECT count(*), max(i) FROM read_parquet('",
                                path, "')"));
        ASSERT_FALSE(result->HasError()) << result->GetError();
        EXPECT_EQ(result->Collection().GetValue(0, 0),
                  duckdb::Value::BIGINT(rows + listed));
        if (!listed) {
          EXPECT_EQ(result->Collection().GetValue(1, 0),
                    duckdb::Value::BIGINT(rows - 1));
        }
      }
    }
  }
}

}  // namespace
