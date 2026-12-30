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
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/arrow/scan.hpp"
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

struct Columns {
  std::vector<ArrowArray*> children;
  std::vector<const void*> buffers;
};

ArrowArray Array(int64_t length, int64_t offset, Columns& columns) {
  return {
    .length = length,
    .null_count = columns.children.empty() ? -1 : 0,
    .offset = offset,
    .n_buffers = static_cast<int64_t>(columns.buffers.size()),
    .n_children = static_cast<int64_t>(columns.children.size()),
    .buffers = columns.buffers.data(),
    .children = columns.children.data(),
    .release = [](ArrowArray* array) { array->release = nullptr; },
  };
}

std::shared_ptr<duckdb::ArrowType> Numbers() {
  return std::make_shared<duckdb::ArrowType>(duckdb::LogicalType::INTEGER);
}

std::vector<std::string> Read(duckdb::ClientContext& context, ArrowArray column,
                              std::shared_ptr<duckdb::ArrowType> type) {
  const auto rows = column.length;
  Columns columns{.children = {&column}, .buffers = {nullptr}};
  auto batch = std::make_unique<duckdb::ArrowArrayWrapper>();
  batch->arrow_array = Array(rows, 0, columns);
  duckdb::ArrowScanLocalState state{std::move(batch), context};
  duckdb::DataChunk output;
  output.Initialize(context, std::vector{type->GetDuckType(true)});
  output.SetChildCardinality(rows);
  duckdb::ArrowTableSchema schema;
  schema.AddColumn(0, std::move(type), "column");
  duckdb::ArrowTableFunction::ArrowToDuckDB(state, schema.GetColumns(), output);
  std::vector<std::string> values;
  for (int64_t row = 0; row < rows; ++row) {
    values.push_back(output.GetValue(0, row).ToString());
  }
  return values;
}

using Rows = std::vector<std::string>;

TEST(ArrowScanTest, arrow_offsets_of_enclosing_structs) {
  duckdb::Connection connection;
  const uint8_t valid = 0b11101111;
  const std::array<int32_t, 8> values{0, 10, 20, 30, 40, 50, 60, 70};
  Columns number{.buffers = {&valid, values.data()}};
  auto numbers = Array(7, 1, number);
  Columns in{.children = {&numbers}, .buffers = {nullptr}};
  auto inner = Array(6, 1, in);
  Columns out{.children = {&inner}, .buffers = {nullptr}};
  const auto outer = Array(4, 1, out);

  const auto struct_of = [](std::shared_ptr<duckdb::ArrowType> child) {
    const auto type =
      duckdb::LogicalType::STRUCT({{"a", child->GetDuckType()}});
    return std::make_shared<duckdb::ArrowType>(
      type,
      std::make_unique<duckdb::ArrowStructInfo>(std::vector{std::move(child)}));
  };
  EXPECT_EQ(Read(*connection.context, outer, struct_of(struct_of(Numbers()))),
            (Rows{"{'a': {'a': 30}}", "{'a': {'a': NULL}}", "{'a': {'a': 50}}",
                  "{'a': {'a': 60}}"}));
}

TEST(ArrowScanTest, arrow_offsets_of_structs_in_lists) {
  duckdb::Connection connection;
  const std::array<int32_t, 8> values{0, 10, 20, 30, 40, 50, 60, 70};
  Columns number{.buffers = {nullptr, values.data()}};
  auto numbers = Array(7, 1, number);
  Columns in{.children = {&numbers}, .buffers = {nullptr}};
  auto structs = Array(6, 1, in);
  const std::array<int32_t, 4> ends{0, 1, 3, 6};
  Columns list{.children = {&structs}, .buffers = {nullptr, ends.data()}};
  const auto lists = Array(2, 1, list);

  const auto number_type = Numbers();
  const auto struct_type = std::make_shared<duckdb::ArrowType>(
    duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::INTEGER}}),
    std::make_unique<duckdb::ArrowStructInfo>(std::vector{number_type}));
  EXPECT_EQ(
    Read(*connection.context, lists,
         duckdb::ArrowType::CreateListType(struct_type, "+l")),
    (Rows{"[{'a': 30}, {'a': 40}]", "[{'a': 50}, {'a': 60}, {'a': 70}]"}));
}

TEST(ArrowScanTest, arrow_unions_by_type_id) {
  duckdb::Connection connection;
  const std::array<int32_t, 6> first{1, 2, 3, 4, 5, 6};
  const std::array<int32_t, 6> second{-1, -2, -3, -4, -5, -6};
  const uint8_t valid = 0b110111;
  Columns first_buffers{.buffers = {nullptr, first.data()}};
  Columns second_buffers{.buffers = {&valid, second.data()}};
  auto first_member = Array(5, 1, first_buffers);
  auto second_member = Array(6, 0, second_buffers);
  const std::array<int8_t, 6> ids{9, 5, 9, 9, 5, 5};
  std::array<int32_t, 6> offsets{0, 4, 5, 3, 0, 2};
  const auto type_of = [](std::string_view format) {
    std::vector children{Numbers(), Numbers()};
    return std::make_shared<duckdb::ArrowType>(
      duckdb::LogicalType::UNION({{"a", duckdb::LogicalType::INTEGER},
                                  {"b", duckdb::LogicalType::INTEGER}}),
      duckdb::ArrowType::CreateUnionInfo(format, std::move(children)));
  };

  Columns dense{.children = {&first_member, &second_member},
                .buffers = {ids.data(), offsets.data()}};
  EXPECT_EQ(Read(*connection.context, Array(4, 2, dense), type_of("+ud:5,9")),
            (Rows{"-6", "NULL", "2", "4"}));

  Columns sparse{.children = {&first_member, &second_member},
                 .buffers = {ids.data()}};
  EXPECT_EQ(Read(*connection.context, Array(4, 1, sparse), type_of("+us:5,9")),
            (Rows{"3", "-3", "NULL", "6"}));

  offsets[3] = 6;
  EXPECT_THROW(
    Read(*connection.context, Array(6, 0, dense), type_of("+ud:5,9")),
    irs::SqlException);
  EXPECT_THROW(
    Read(*connection.context, Array(4, 2, dense), type_of("+ud:5,8")),
    irs::SqlException);
  EXPECT_THROW(type_of("+ud:5,5"), irs::SqlException);
  EXPECT_THROW(type_of("+ud:5"), irs::SqlException);
  EXPECT_THROW(type_of("+ud:5,128"), irs::SqlException);
}

}  // namespace
}  // namespace sdb
