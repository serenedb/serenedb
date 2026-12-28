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

#include <algorithm>
#include <array>
#include <cstdint>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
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
  appender.Append(chunk, 0, 2);
  appender.Append(chunk, 2, chunk.size());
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

TEST(ArrowAppenderTest, the_bitmap_starts_with_the_first_null) {
  const std::vector types{duckdb::LogicalType(duckdb::LogicalType::VARCHAR),
                          duckdb::LogicalType(duckdb::LogicalType::BOOLEAN)};
  duckdb::ArrowAppender appender{types, 200, duckdb::ClientProperties{}, {}};
  for (const bool with_null : {false, true}) {
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
    for (size_t row = 0; row != 100; ++row) {
      const bool null = with_null && row == 70;
      chunk.data[0].SetValue(
        row, null ? duckdb::Value{types[0]} : duckdb::Value{"text"});
      chunk.data[1].SetValue(row, duckdb::Value::BOOLEAN(row % 3 == 0));
    }
    chunk.SetChildCardinality(100);
    appender.Append(chunk, 0, 33);
    appender.Append(chunk, 33, 100);
  }
  auto array = appender.Finalize();
  const auto& texts = *array.children[0];
  EXPECT_EQ(texts.length, 200);
  EXPECT_EQ(texts.null_count, 1);
  const auto* validity = static_cast<const uint8_t*>(texts.buffers[0]);
  const auto* offsets = static_cast<const int32_t*>(texts.buffers[1]);
  const auto& flags = *array.children[1];
  EXPECT_EQ(flags.null_count, 0);
  EXPECT_EQ(flags.buffers[0], nullptr);
  const auto* bits = static_cast<const uint8_t*>(flags.buffers[1]);
  for (size_t row = 0; row != 200; ++row) {
    SCOPED_TRACE(row);
    EXPECT_EQ((validity[row / 8] >> (row % 8)) & 1, row != 170);
    EXPECT_EQ(offsets[row + 1] - offsets[row], row == 170 ? 0 : 4);
    EXPECT_EQ((bits[row / 8] >> (row % 8)) & 1, row % 100 % 3 == 0);
  }
  array.release(&array);
}
