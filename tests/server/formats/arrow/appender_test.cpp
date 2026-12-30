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

#include <algorithm>
#include <array>
#include <cstdint>
#include <numeric>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/formats/arrow/appender.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

template<typename Offset>
void CheckListViews(duckdb::ArrowOffsetSize offset_size) {
  const auto list = [](const std::vector<int32_t>& numbers) {
    std::vector<duckdb::Value> values;
    values.reserve(numbers.size());
    for (const auto number : numbers) {
      values.push_back(duckdb::Value::INTEGER(number));
    }
    return duckdb::Value::LIST(duckdb::LogicalType::INTEGER, std::move(values));
  };
  const std::vector types{
    duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER)};
  const std::array rows{list({1, 2}), duckdb::Value{types[0]}, list({}),
                        list({3, 4, 5}), list({6})};
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
  for (size_t row = 0; row != rows.size(); ++row) {
    chunk.data[0].SetValue(row, rows[row]);
  }
  chunk.SetChildCardinality(rows.size());
  std::array<duckdb::sel_t, rows.size()> backwards{4, 3, 2, 1, 0};
  chunk.Slice(duckdb::SelectionVector{backwards.data(), backwards.size()},
              backwards.size());

  duckdb::ArrowAppender appender{
    types,
    chunk.size(),
    duckdb::ClientProperties{
      .arrow_offset_size = offset_size,
      .arrow_use_list_view = true,
      .arrow_output_version = duckdb::ArrowFormatVersion::V1_4,
    },
    {}};
  appender.Append(chunk, 0, 2, chunk.size());
  appender.Append(chunk, 2, chunk.size(), chunk.size());
  auto array = appender.Finalize();

  ASSERT_EQ(array.n_children, 1);
  const auto& lists = *array.children[0];
  ASSERT_EQ(lists.n_buffers, 3);
  EXPECT_EQ(lists.length, rows.size());
  EXPECT_EQ(lists.null_count, 1);
  const auto* validity = static_cast<const uint8_t*>(lists.buffers[0]);
  EXPECT_EQ(validity[0] & 0x1f, 0b10111);
  const std::span offsets{static_cast<const Offset*>(lists.buffers[1]),
                          rows.size()};
  const std::span sizes{static_cast<const Offset*>(lists.buffers[2]),
                        rows.size()};
  EXPECT_TRUE(std::ranges::equal(offsets, std::array{0, 1, 4, 4, 4}));
  EXPECT_TRUE(std::ranges::equal(sizes, std::array{1, 3, 0, 0, 2}));
  ASSERT_EQ(lists.n_children, 1);
  ASSERT_EQ(lists.children[0]->length, 6);
  const std::span numbers{
    static_cast<const int32_t*>(lists.children[0]->buffers[1]), 6};
  EXPECT_TRUE(std::ranges::equal(numbers, std::array{6, 3, 4, 5, 1, 2}));
  array.release(&array);
}

}  // namespace

TEST(ArrowAppenderTest, list_views_hold_the_elements_of_selected_rows) {
  CheckListViews<int32_t>(duckdb::ArrowOffsetSize::REGULAR);
  CheckListViews<int64_t>(duckdb::ArrowOffsetSize::LARGE);
}

TEST(ArrowAppenderTest, list_and_map_ranges_across_appends) {
  const duckdb::LogicalType integer = duckdb::LogicalType::INTEGER;
  const std::vector types{duckdb::LogicalType::LIST(integer),
                          duckdb::LogicalType::MAP(integer, integer)};
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
  for (int32_t i = 0; i < 4; ++i) {
    const std::vector<duckdb::Value> keys{i * 2, i * 2 + 1};
    chunk.data[0].SetValue(i, duckdb::Value::LIST(integer, keys));
    chunk.data[1].SetValue(
      i, duckdb::Value::MAP(integer, integer, keys,
                            {i + 10, duckdb::Value{integer}}));
  }
  chunk.SetChildCardinality(4);
  duckdb::ArrowAppender appender{types, 5, {}, {}};
  appender.Append(chunk, 1, 3, chunk.size());
  std::array<duckdb::sel_t, 3> selected{3, 0, 3};
  chunk.Slice(duckdb::SelectionVector{selected.data(), selected.size()},
              selected.size());
  appender.Append(chunk, 0, chunk.size(), chunk.size());
  auto array = appender.Finalize();
  absl::Cleanup release = [&] { array.release(&array); };
  const auto data = [](const auto& column, size_t count) {
    return std::span{static_cast<const int32_t*>(column.buffers[1]), count};
  };
  const auto& lists = *array.children[0];
  const auto& maps = *array.children[1];
  const auto& entries = *maps.children[0];
  const std::array offsets{0, 2, 4, 6, 8, 10};
  const std::array keys{2, 3, 4, 5, 6, 7, 0, 1, 6, 7};
  EXPECT_TRUE(std::ranges::equal(data(lists, 6), offsets));
  EXPECT_TRUE(std::ranges::equal(data(maps, 6), offsets));
  ASSERT_EQ(lists.children[0]->length, keys.size());
  ASSERT_EQ(entries.length, keys.size());
  EXPECT_TRUE(std::ranges::equal(data(*lists.children[0], 10), keys));
  EXPECT_TRUE(std::ranges::equal(data(*entries.children[0], 10), keys));
  const auto& values = *entries.children[1];
  EXPECT_EQ(values.null_count, 5);
  const auto* valid = static_cast<const uint8_t*>(values.buffers[0]);
  const auto numbers = data(values, 10);
  for (size_t i = 0; i < keys.size(); ++i) {
    EXPECT_EQ((valid[i / 8] >> (i % 8)) & 1, i % 2 == 0);
    if (i % 2 == 0) {
      EXPECT_EQ(numbers[i], keys[i] / 2 + 10);
    }
  }
}

TEST(ArrowAppenderTest, repeated_lists_and_maps_exceed_regular_offsets) {
  constexpr size_t kRows = 2048;
  constexpr size_t kLength = 1 << 20;
  using duckdb::LogicalType;
  for (bool map : {false, true}) {
    const std::vector types{
      map ? LogicalType::MAP(LogicalType::INTEGER, LogicalType::TINYINT)
          : LogicalType::LIST(LogicalType::TINYINT)};
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types, kRows);
    auto& lists = chunk.data[0];
    duckdb::ListVector::SetListSize(lists, kLength);
    auto& child = duckdb::ListVector::GetChildMutable(lists);
    if (map) {
      auto& fields = duckdb::StructVector::GetEntries(child);
      auto* keys = duckdb::FlatVector::GetDataMutable<int32_t>(fields[0]);
      std::iota(keys, keys + kLength, 0);
      duckdb::FlatVector::ValidityMutable(fields[1]).SetAllInvalid(kLength);
    } else {
      duckdb::FlatVector::ValidityMutable(child).SetAllInvalid(kLength);
    }
    auto* rows =
      duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(lists);
    std::fill_n(rows, kRows, duckdb::list_entry_t{0, kLength});
    chunk.SetChildCardinality(kRows);
    duckdb::ArrowAppender appender{types, kRows, {}, {}};
    try {
      appender.Append(chunk, 0, kRows, kRows);
      FAIL() << "accepted 2147483648 elements with 32-bit offsets";
    } catch (const irs::SqlException& e) {
      EXPECT_EQ(e.error().errcode, ERRCODE_PROGRAM_LIMIT_EXCEEDED);
      EXPECT_TRUE(e.message().contains("2147483648")) << e.message();
      EXPECT_EQ(e.error().errhint.contains("arrow_large_buffer_size"), !map);
    }
  }
}
