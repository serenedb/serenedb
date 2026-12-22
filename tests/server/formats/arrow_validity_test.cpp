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

#include <array>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/validity_mask.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/function/table/arrow.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <memory>
#include <vector>

#include "guarded_memory.hpp"

namespace sdb::test {
namespace {

constexpr duckdb::idx_t kBits = 4 * duckdb::ValidityMask::BITS_PER_VALUE;
constexpr duckdb::idx_t kCounts[] = {0,  1,  2,  3,  7,  8,   31, 32,
                                     33, 63, 64, 65, 66, 100, 126};

TEST(arrow_validity_test, arrow_slice_reads_only_its_bitmap_bytes) {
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

TEST(arrow_validity_test, arrow_dictionary_with_unknown_null_count) {
  auto db = duckdb::DuckDB::CreateEmpty();
  duckdb::Connection connection{*db};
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

}  // namespace
}  // namespace sdb::test
