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

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/type_info.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/guarded_memory.hpp"

namespace sdb {
namespace {

constexpr duckdb::idx_t kBits = 4 * duckdb::ValidityMask::BITS_PER_VALUE;
constexpr duckdb::idx_t kCounts[] = {0,  1,  2,  3,  7,  8,   31, 32,
                                     33, 63, 64, 65, 66, 100, 126};

TEST(ArrowScanTest, arrow_slice_reads_only_its_bitmap_bytes) {
  tests::GuardedMemory memory{kBits / 8};
  auto* bytes = memory.Last<uint8_t>(kBits / 8);
  for (size_t i = 0; i < kBits / 8; ++i) {
    bytes[i] = static_cast<uint8_t>(0x35 + 73 * i);
  }
  duckdb::Vector vector{duckdb::LogicalType::INTEGER, kBits};
  for (int64_t offset = 0; offset < 16; ++offset) {
    for (const auto count : kCounts) {
      const auto* bitmap = memory.Last<uint8_t>((offset + count + 7) / 8);
      const void* buffers[] = {bitmap, nullptr};
      ArrowArray array{
        .length = static_cast<int64_t>(count),
        .null_count = -1,
        .offset = offset,
        .n_buffers = 2,
        .buffers = buffers,
      };
      duckdb::ArrowToDuckDBConversion::SetValidityMask(vector, array, 0, count,
                                                       0, -1);
      const auto& mask = duckdb::FlatVector::Validity(vector);
      for (size_t i = 0; i < count; ++i) {
        const auto bit = offset + i;
        const bool valid = bitmap[bit / 8] & (1u << (bit % 8));
        ASSERT_EQ(mask.RowIsValid(i), valid)
          << "offset=" << offset << " count=" << count << " row=" << i;
      }
    }
  }
}

TEST(ArrowScanTest, arrow_dictionary_with_unknown_null_count) {
  duckdb::Connection connection;
  duckdb::ArrowArrayScanState state{*connection.context};
  state.owned_data = std::make_shared<duckdb::ArrowArrayWrapper>();
  const int32_t values[] = {10, 20, 30};
  const void* dictionary_buffers[] = {nullptr, values};
  ArrowArray dictionary{
    .length = 3,
    .n_buffers = 2,
    .buffers = dictionary_buffers,
  };
  const uint8_t validity = 0b1101;
  const int32_t indices[] = {0, 1, 2, 1};
  const void* buffers[] = {&validity, indices};
  ArrowArray array{
    .length = 4,
    .null_count = -1,
    .n_buffers = 2,
    .buffers = buffers,
    .dictionary = &dictionary,
  };
  duckdb::ArrowType type{duckdb::LogicalType::INTEGER};
  type.SetDictionary(
    std::make_unique<duckdb::ArrowType>(duckdb::LogicalType::INTEGER));
  duckdb::Vector vector{duckdb::LogicalType::INTEGER};
  duckdb::ArrowToDuckDBConversion::ColumnArrowToDuckDBDictionary(
    vector, array, 0, state, array.length, type);
  EXPECT_EQ(vector.GetValue(0).GetValue<int32_t>(), 10);
  EXPECT_TRUE(vector.GetValue(1).IsNull());
  EXPECT_EQ(vector.GetValue(2).GetValue<int32_t>(), 30);
  EXPECT_EQ(vector.GetValue(3).GetValue<int32_t>(), 20);
}

TEST(ArrowScanTest, durations_under_null_are_not_converted) {
  duckdb::Connection connection;
  duckdb::ArrowArrayScanState state{*connection.context};
  state.owned_data = std::make_shared<duckdb::ArrowArrayWrapper>();
  const uint8_t validity = 0b10;
  const int64_t seconds[] = {std::numeric_limits<int64_t>::min(), 5};
  const void* buffers[] = {&validity, seconds};
  ArrowArray array{
    .length = 2,
    .null_count = 1,
    .n_buffers = 2,
    .buffers = buffers,
  };
  const duckdb::ArrowType type{duckdb::LogicalType::INTERVAL,
                               std::make_unique<duckdb::ArrowDateTimeInfo>(
                                 duckdb::ArrowDateTimeType::SECONDS)};
  duckdb::Vector vector{duckdb::LogicalType::INTERVAL};
  duckdb::ArrowToDuckDBConversion::SetValidityMask(vector, array, 0, 2, 0, -1);
  duckdb::ArrowToDuckDBConversion::ColumnArrowToDuckDB(vector, array, 0, state,
                                                       2, type);
  EXPECT_FALSE(duckdb::FlatVector::Validity(vector).RowIsValid(0));
  EXPECT_EQ((duckdb::interval_t{0, 0, 5'000'000}),
            duckdb::FlatVector::GetData<duckdb::interval_t>(vector)[1]);
}

TEST(ArrowScanTest, intervals_of_days_and_milliseconds) {
  duckdb::Connection connection;
  duckdb::ArrowArrayScanState state{*connection.context};
  state.owned_data = std::make_shared<duckdb::ArrowArrayWrapper>();
  const int32_t values[] = {1, 0, 0, 1, -3, 1500};
  const void* buffers[] = {nullptr, values};
  ArrowArray array{.length = 3, .n_buffers = 2, .buffers = buffers};
  const duckdb::ArrowType type{duckdb::LogicalType::INTERVAL,
                               std::make_unique<duckdb::ArrowDateTimeInfo>(
                                 duckdb::ArrowDateTimeType::DAYS)};
  duckdb::Vector vector{duckdb::LogicalType::INTERVAL};
  duckdb::ArrowToDuckDBConversion::ColumnArrowToDuckDB(vector, array, 0, state,
                                                       3, type);
  const auto* intervals =
    duckdb::FlatVector::GetData<duckdb::interval_t>(vector);
  EXPECT_EQ((duckdb::interval_t{0, 1, 0}), intervals[0]);
  EXPECT_EQ((duckdb::interval_t{0, 0, 1000}), intervals[1]);
  EXPECT_EQ((duckdb::interval_t{0, -3, 1'500'000}), intervals[2]);
}

TEST(ArrowScanTest, fixed_size_values_of_a_null_struct_are_null) {
  duckdb::Connection connection;
  duckdb::ArrowArrayScanState state{*connection.context};
  state.owned_data = std::make_shared<duckdb::ArrowArrayWrapper>();
  const uint8_t child_validity = 0b11;
  const void* child_buffers[] = {&child_validity, "abcdefgh"};
  ArrowArray child{
    .length = 2,
    .null_count = -1,
    .n_buffers = 2,
    .buffers = child_buffers,
  };
  ArrowArray* children[] = {&child};
  const uint8_t validity = 0b01;
  const void* buffers[] = {&validity};
  ArrowArray array{
    .length = 2,
    .null_count = 1,
    .n_buffers = 1,
    .n_children = 1,
    .buffers = buffers,
    .children = children,
  };
  const auto struct_type =
    duckdb::LogicalType::STRUCT({{"f", duckdb::LogicalType::BLOB}});
  std::vector<std::shared_ptr<duckdb::ArrowType>> fields;
  fields.push_back(std::make_shared<duckdb::ArrowType>(
    duckdb::LogicalType::BLOB, std::make_unique<duckdb::ArrowStringInfo>(4)));
  const duckdb::ArrowType type{
    struct_type, std::make_unique<duckdb::ArrowStructInfo>(std::move(fields))};
  duckdb::Vector vector{struct_type};
  duckdb::ArrowToDuckDBConversion::SetValidityMask(vector, array, 0, 2, 0, -1);
  duckdb::ArrowToDuckDBConversion::ColumnArrowToDuckDB(vector, array, 0, state,
                                                       2, type);
  const auto& values = duckdb::StructVector::GetEntries(vector)[0];
  EXPECT_TRUE(duckdb::FlatVector::Validity(values).RowIsValid(0));
  EXPECT_EQ("abcd",
            duckdb::FlatVector::GetData<duckdb::string_t>(values)[0].AsView());
  EXPECT_FALSE(duckdb::FlatVector::Validity(values).RowIsValid(1));
}

}  // namespace
}  // namespace sdb
