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

#include <absl/base/internal/endian.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <fstream>
#include <iterator>
#include <string>

#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/thrift/compact_writer.hpp"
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

TEST_F(ParquetMetadataCacheTest, ANegativeNumberOfRowsInARowGroupIsAnError) {
  duckdb::Connection connection;
  const auto path = (test_dir() / "negative.parquet").string();
  ASSERT_FALSE(
    connection.Query(absl::StrCat("COPY (FROM range(3)) TO '", path, "'"))
      ->HasError());
  std::ifstream input(path, std::ios::binary);
  const std::string file{std::istreambuf_iterator<char>(input), {}};
  constexpr size_t kTail = 8;
  ASSERT_LT(kTail, file.size());
  const auto length =
    absl::little_endian::Load32(file.data() + file.size() - kTail);
  const auto begin = file.size() - kTail - length;
  duckdb::ThriftCompactReader reader(
    duckdb::const_data_ptr_cast(file.data() + begin), length);
  duckdb::ArenaAllocator arena(duckdb::Allocator::DefaultAllocator());
  duckdb_parquet::FileMetaData footer;
  ThriftRead(reader, arena, footer);
  ASSERT_EQ(1, footer.row_groups.size());
  footer.row_groups[0].num_rows = -3;
  const auto changed = duckdb::ThriftSerialize(footer);
  char size[sizeof(uint32_t)];
  absl::little_endian::Store32(size, static_cast<uint32_t>(changed.size()));
  std::ofstream(path, std::ios::binary)
    << std::string_view(file).substr(0, begin) << changed
    << std::string_view(size, sizeof(size)) << "PAR1";
  auto result = connection.Query(
    absl::StrCat("SELECT count(*) FROM read_parquet('", path, "')"));
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(
    result->GetError(), "a row group has an invalid number of rows (-3)"))
    << result->GetError();
}

}  // namespace
}  // namespace sdb
