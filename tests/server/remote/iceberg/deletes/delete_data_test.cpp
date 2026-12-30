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
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <zlib.h>

#include <atomic>
#include <cstdint>
#include <fstream>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/session_memory.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/remote/iceberg/deletes/data.hpp"
#include "server/remote/iceberg/deletes/deletion_vector.hpp"
#include "server/remote/iceberg/deletes/file.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"
#include "server/remote/iceberg/planning/delete_file_scanner.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::IcebergDeleteData;
using duckdb::IcebergDeleteType;
using duckdb::idx_t;

constexpr uint64_t kKey = uint64_t{1} << 32;

std::set<uint64_t> RowRange(uint64_t first, uint64_t last) {
  std::set<uint64_t> rows;
  for (auto row = first; row < last; ++row) {
    rows.insert(row);
  }
  return rows;
}

std::shared_ptr<IcebergDeleteData> DeleteDataOf(
  IcebergDeleteType type, const std::set<uint64_t>& rows) {
  auto data = std::make_shared<IcebergDeleteData>(type);
  for (const auto row : rows) {
    data->AddRow(static_cast<int64_t>(row));
  }
  return data;
}

std::vector<idx_t> Filtered(duckdb::DeleteFilter& filter, uint64_t start,
                            idx_t count) {
  duckdb::SelectionVector sel;
  const auto kept =
    filter.Filter(static_cast<duckdb::row_t>(start), count, sel);
  std::vector<idx_t> rows(kept);
  for (idx_t i = 0; i < kept; ++i) {
    rows[i] = sel.get_index(i);
  }
  return rows;
}

std::vector<idx_t> Kept(const std::set<uint64_t>& deleted, uint64_t start,
                        idx_t count) {
  std::vector<idx_t> rows;
  for (idx_t i = 0; i < count; ++i) {
    if (!deleted.contains(start + i)) {
      rows.push_back(i);
    }
  }
  return rows;
}

class IcebergDeleteLoadTest : public TestBase {};

TEST_F(IcebergDeleteLoadTest, RetriesAfterASessionRefusesTheVector) {
  const auto data = DeleteDataOf(IcebergDeleteType::DELETION_VECTOR, {1, 3});
  const auto file = duckdb::IcebergDeletionVector::ToPuffinFile(
    *data->invalid_rows, "data.parquet");
  duckdb::IcebergDeleteFile descriptor;
  descriptor.file_path = (test_dir() / "vector.puffin").string();
  descriptor.file_format = "puffin";
  descriptor.referenced_data_file = "data.parquet";
  descriptor.content_offset = file.blob_offset;
  descriptor.content_size_in_bytes = file.blob_size;
  {
    std::ofstream out{descriptor.file_path, std::ios::binary};
    ASSERT_TRUE(out.write(file.bytes.data(), file.bytes.size()));
  }

  duckdb::ClientContext client;
  duckdb::IcebergTableMetadata metadata{duckdb::IcebergTableMetadataSchemas{}};
  metadata.iceberg_version = 3;
  const duckdb::IcebergDeleteExecutionContext context{
    client, irs::Runtime::Get().Files(), metadata};
  duckdb::IcebergDeleteExecutionState state;
  const auto scan = [&] {
    return state.ProcessDeletes(context, "data.parquet", {&descriptor, 1});
  };
  auto& budget = client.memory->budget;
  const auto limit = budget.Limit();
  budget.SetLimit(1);
  EXPECT_THROW(scan(), duckdb::OutOfMemoryException);
  budget.SetLimit(limit);
  const auto plan = scan();
  ASSERT_NE(nullptr, plan.positional_deletes);
  EXPECT_EQ(Filtered(*plan.positional_deletes, 0, 4),
            (std::vector<idx_t>{0, 2}));
}

TEST(IcebergDeleteDataTest, FilterKeepsTheRowsThatAreNotDeleted) {
  constexpr uint64_t kDense = 10000;
  constexpr uint64_t kAlternating = 20000;
  constexpr idx_t kVector = STANDARD_VECTOR_SIZE;
  std::set<uint64_t> deleted{
    0,        2047,     2048,     4095,         5000,
    kKey - 2, kKey - 1, 2 * kKey, 2 * kKey + 1, 2 * kKey + 3};
  deleted.merge(RowRange(100, 200));
  deleted.merge(RowRange(kDense, kDense + kVector));
  for (uint64_t row = 0; row < kVector; row += 2) {
    deleted.insert(kAlternating + row);
  }
  const std::vector<std::pair<uint64_t, idx_t>> ranges{
    {0, kVector},
    {kVector, kVector},
    {90, 20},
    {150, 10},
    {4096, 1},
    {5000, 1},
    {6000, kVector},
    {kDense, kVector},
    {kDense - 100, kVector},
    {kAlternating, kVector},
    {kAlternating + 1, kVector},
    {kKey - 1000, kVector},
    {kKey - 1, 2},
    {2 * kKey - 5, 10},
    {2 * kKey + 2, 1},
    {3 * kKey - 1, 2},
    {0, 0},
  };

  const auto data = DeleteDataOf(IcebergDeleteType::DELETION_VECTOR, deleted);
  const auto filter = data->ToFilter();
  for (const auto& [start, count] : ranges) {
    SCOPED_TRACE(testing::Message() << count << " rows from " << start);
    EXPECT_EQ(Filtered(*filter, start, count), Kept(deleted, start, count));
  }

  std::atomic_size_t wrong = 0;
  std::vector<std::thread> threads;
  for (size_t thread = 0; thread < 8; ++thread) {
    threads.emplace_back([&, thread] {
      for (size_t i = 0; i < 100 * ranges.size(); ++i) {
        const auto& [start, count] = ranges[(i + thread) % ranges.size()];
        wrong += Filtered(*filter, start, count) != Kept(deleted, start, count);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(wrong, 0);
}

std::shared_ptr<duckdb::IcebergDeleteData> ReadVector(std::string_view blob) {
  return duckdb::IcebergDeletionVector::FromBlob(
    {"vector.puffin", 4}, reinterpret_cast<const duckdb::data_t*>(blob.data()),
    blob.size());
}

std::string WrittenVector(const std::set<uint64_t>& rows) {
  const auto data = DeleteDataOf(IcebergDeleteType::DELETION_VECTOR, rows);
  const auto file = duckdb::IcebergDeletionVector::ToPuffinFile(
    *data->invalid_rows, "data.parquet");
  return std::string{
    std::string_view{file.bytes}.substr(file.blob_offset, file.blob_size)};
}

std::string BigEndian(uint32_t value) {
  std::string bytes(sizeof(value), '\0');
  absl::big_endian::Store32(bytes.data(), value);
  return bytes;
}

std::string WithLengthAndChecksum(std::string_view content) {
  const auto checksum = crc32_z(
    0, reinterpret_cast<const unsigned char*>(content.data()), content.size());
  return absl::StrCat(BigEndian(content.size()), content, BigEndian(checksum));
}

TEST(IcebergDeletionVectorTest, ReadsAndWritesTheBytesOfIcebergJava) {
  constexpr uint64_t kContainer = 65536;
  std::set<uint64_t> containers{5, 7, kKey + 10, kKey + 20};
  containers.merge(RowRange(kContainer + 1, kContainer + 1000));
  containers.merge(RowRange(2 * kContainer + 1, 3 * kContainer - 1));
  containers.merge(RowRange(kKey + kContainer + 10, kKey + kContainer + 500));
  containers.merge(
    RowRange(kKey + 2 * kContainer + 1, kKey + 3 * kContainer - 1));
  const std::vector<std::pair<std::set<uint64_t>, std::string_view>> vectors{
    {{}, "0000000cd1d339640000000000000000bf18480c"},
    {{1, 3, 5, 7, 9},
     "0000002ad1d339640100000000000000000000003a3000000100000000000400100000000"
     "1000300050007000900b3fb20be"},
    {{100, 101, 2147483747, 2147483748},
     "00000030d1d339640100000000000000000000003a3000000200000000000100008001001"
     "80000001c000000640065006300640015eb1c7c"},
    {containers,
     "00000056d1d339640200000000000000000000003b30020006000001000100e6030200fdf"
     "f0500070001000100e60301000100fdff010000003b30020006000001000100e9010200fd"
     "ff0a00140001000a00e90101000100fdffc89be397"},
  };
  for (const auto& [rows, hex] : vectors) {
    SCOPED_TRACE(hex);
    const auto blob = WrittenVector(rows);
    EXPECT_EQ(absl::BytesToHexString(blob), hex);

    const auto read = ReadVector(blob);
    EXPECT_EQ(read->type, IcebergDeleteType::DELETION_VECTOR);
    ASSERT_EQ(read->source_files.size(), 1);
    EXPECT_EQ(read->source_files[0],
              duckdb::IcebergFileIdentity("vector.puffin", 4));
    EXPECT_EQ(read->RowCount(), rows.size());
    EXPECT_TRUE(roaring::api::roaring64_bitmap_equals(
      read->invalid_rows.get(),
      DeleteDataOf(IcebergDeleteType::DELETION_VECTOR, rows)
        ->invalid_rows.get()));
  }
}

TEST(IcebergDeletionVectorTest, RefusesAVectorThatIsCutOrChanged) {
  std::set<uint64_t> rows{1, 3, 5, 7, 9, kKey + 5};
  rows.merge(RowRange(65600, 65700));
  const auto blob = WrittenVector(rows);
  const auto content = blob.substr(4, blob.size() - 8);
  ASSERT_EQ(WithLengthAndChecksum(content), blob);

  for (size_t size = 0; size < blob.size(); ++size) {
    SCOPED_TRACE(size);
    EXPECT_THROW(ReadVector(blob.substr(0, size)),
                 duckdb::InvalidConfigurationException);
    auto changed = blob;
    changed[size] ^= 1;
    EXPECT_THROW(ReadVector(changed), duckdb::InvalidConfigurationException);
  }
  for (size_t size = 0; size < content.size(); ++size) {
    SCOPED_TRACE(size);
    EXPECT_THROW(ReadVector(WithLengthAndChecksum(content.substr(0, size))),
                 duckdb::InvalidConfigurationException);
  }
  EXPECT_THROW(ReadVector(blob + 'x'), duckdb::InvalidConfigurationException);
  EXPECT_THROW(ReadVector(WithLengthAndChecksum(content + 'x')),
               duckdb::InvalidConfigurationException);
}

}  // namespace
