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
#include <optional>
#include <span>
#include <string>
#include <string_view>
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
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/string_view_type.hpp"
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
    types, chunk.size(),
    duckdb::ClientProperties{
      .arrow_offset_size = offset_size,
      .arrow_use_list_view = true,
      .arrow_output_version = duckdb::ArrowFormatVersion::V1_4,
    }};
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

TEST(ArrowAppenderTest, lists_and_maps_hold_the_elements_of_every_append) {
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
  duckdb::ArrowAppender appender{types, 5, duckdb::ClientProperties{}};
  appender.Append(chunk, 1, 3);
  std::array<duckdb::sel_t, 3> selected{3, 0, 3};
  chunk.Slice(duckdb::SelectionVector{selected.data(), selected.size()},
              selected.size());
  appender.Append(chunk, 0, chunk.size());
  auto array = appender.Finalize();
  const auto data = [](const auto& column, size_t count) {
    return std::span{static_cast<const int32_t*>(column.buffers[1]), count};
  };
  const auto& lists = *array.children[0];
  const auto& maps = *array.children[1];
  const auto& entries = *maps.children[0];
  const std::array offsets{0, 2, 4, 6, 8, 10};
  const std::array keys{2, 3, 4, 5, 6, 7, 0, 1, 6, 7};
  EXPECT_TRUE(std::ranges::equal(data(lists, offsets.size()), offsets));
  EXPECT_TRUE(std::ranges::equal(data(maps, offsets.size()), offsets));
  ASSERT_EQ(lists.children[0]->length, keys.size());
  ASSERT_EQ(entries.length, keys.size());
  EXPECT_TRUE(std::ranges::equal(data(*lists.children[0], keys.size()), keys));
  EXPECT_TRUE(
    std::ranges::equal(data(*entries.children[0], keys.size()), keys));
  const auto& values = *entries.children[1];
  EXPECT_EQ(values.null_count, 5);
  const auto* valid = static_cast<const uint8_t*>(values.buffers[0]);
  const auto numbers = data(values, keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    EXPECT_EQ((valid[i / 8] >> (i % 8)) & 1, i % 2 == 0);
    if (i % 2 == 0) {
      EXPECT_EQ(numbers[i], keys[i] / 2 + 10);
    }
  }
  array.release(&array);
}

TEST(ArrowAppenderTest, lists_and_maps_end_where_32_bit_offsets_do) {
  using duckdb::LogicalType;
  constexpr size_t kRows = 2048;
  constexpr size_t kLength = 1 << 20;
  for (const bool is_map : {false, true}) {
    SCOPED_TRACE(is_map);
    const std::vector types{
      is_map ? LogicalType::MAP(LogicalType::INTEGER, LogicalType::TINYINT)
             : LogicalType::LIST(LogicalType::TINYINT)};
    duckdb::DataChunk chunk;
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types, kRows);
    auto& lists = chunk.data[0];
    duckdb::ListVector::Reserve(lists, kLength);
    duckdb::ListVector::SetListSize(lists, kLength);
    auto* rows =
      duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(lists);
    std::fill_n(rows, kRows, duckdb::list_entry_t{0, kLength});
    chunk.SetChildCardinality(kRows);
    duckdb::ArrowAppender appender{types, kRows, duckdb::ClientProperties{}};
    try {
      appender.Append(chunk, 0, kRows);
      FAIL() << "2147483648 elements got 32-bit offsets";
    } catch (const irs::SqlException& e) {
      EXPECT_EQ(e.error().errcode, ERRCODE_PROGRAM_LIMIT_EXCEEDED);
      EXPECT_TRUE(e.message().contains("2147483648")) << e.message();
      EXPECT_EQ(e.message().contains("arrow_large_buffer_size"), !is_map);
    }
  }
}

TEST(ArrowAppenderTest, binary_views_hold_short_values_and_point_to_long_ones) {
  const std::vector types{duckdb::LogicalType(duckdb::LogicalType::BLOB)};
  const std::vector<std::optional<std::string>> values{
    "ab", std::nullopt, "exactly12byt", "thirteen byte", std::string(100, 'x'),
    ""};
  duckdb::DataChunk source;
  source.Initialize(duckdb::Allocator::DefaultAllocator(), types);
  for (size_t row = 0; row != values.size(); ++row) {
    source.data[0].SetValue(row, values[row]
                                   ? duckdb::Value::BLOB_RAW(*values[row])
                                   : duckdb::Value{types[0]});
  }
  source.SetChildCardinality(values.size());

  const std::array<duckdb::sel_t, 4> picked{4, 1, 3, 0};
  duckdb::SelectionVector sel{picked.size()};
  for (size_t row = 0; row != picked.size(); ++row) {
    sel.set_index(row, picked[row]);
  }
  duckdb::DataChunk chosen;
  chosen.InitializeEmpty(types);
  chosen.Slice(source, sel, picked.size());

  duckdb::ArrowAppender appender{
    types, values.size() + picked.size(),
    duckdb::ClientProperties{.arrow_output_version =
                               duckdb::ArrowFormatVersion::V1_4}};
  appender.Append(source, 0, 3);
  appender.Append(source, 3, values.size());
  appender.Append(chosen, 0, picked.size());
  auto array = appender.Finalize();
  const auto& blobs = *array.children[0];
  ASSERT_EQ(blobs.length, values.size() + picked.size());
  ASSERT_EQ(blobs.n_buffers, 4);
  EXPECT_EQ(blobs.null_count, 2);
  const auto* views =
    static_cast<const duckdb::arrow_string_view_t*>(blobs.buffers[1]);
  const auto* text = static_cast<const char*>(blobs.buffers[2]);
  for (size_t row = 0; row != values.size() + picked.size(); ++row) {
    SCOPED_TRACE(row);
    const auto expected =
      values[row < values.size() ? row : picked[row - values.size()]].value_or(
        "");
    const auto& view = views[row];
    ASSERT_EQ(view.Length(), expected.size());
    EXPECT_EQ(view.IsInline(), expected.size() <= 12);
    const std::string_view found{
      view.IsInline() ? view.GetInlineData() : text + view.ref.offset,
      expected.size()};
    EXPECT_EQ(found, expected);
    if (view.IsInline()) {
      EXPECT_TRUE(std::ranges::all_of(
        std::span{view.inlined.data}.subspan(expected.size()),
        [](char padding) { return padding == 0; }));
    }
  }
  EXPECT_EQ(*static_cast<const int64_t*>(blobs.buffers[3]), 2 * 113);
  array.release(&array);
}

TEST(ArrowAppenderTest, the_bitmap_starts_with_the_first_null) {
  const std::vector types{duckdb::LogicalType(duckdb::LogicalType::VARCHAR),
                          duckdb::LogicalType(duckdb::LogicalType::BOOLEAN)};
  duckdb::ArrowAppender appender{types, 200, duckdb::ClientProperties{}};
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
