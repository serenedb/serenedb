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

#include <algorithm>
#include <array>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/session/connection.hpp"

namespace duckdb::tests {
namespace {

template<typename Check>
void CheckColumn(ArrowSchema& schema, ArrowArray& array, Check check) {
  Connection connection;
  auto type = ArrowType::GetArrowLogicalType(*connection.context, schema);
  ArrowArrayScanState state{*connection.context};
  state.owned_data = std::make_shared<ArrowArrayWrapper>();
  for (int64_t start = 0; start < array.length; start += STANDARD_VECTOR_SIZE) {
    const auto count =
      std::min<int64_t>(STANDARD_VECTOR_SIZE, array.length - start);
    Vector vector{type->GetDuckType(true)};
    if (type->GetPhysicalType() == ArrowArrayPhysicalType::DEFAULT) {
      ArrowToDuckDBConversion::SetValidityMask(vector, array, start, count, 0,
                                               -1);
    }
    ArrowToDuckDBConversion::ColumnArrowToDuckDBEncoded(vector, array, start,
                                                        state, count, *type);
    FlatVector::SetSize(vector, count);
    for (int64_t i = 0; i < count; ++i) {
      ASSERT_NO_FATAL_FAILURE(check(start + i, vector.GetValue(i)));
    }
  }
}

struct Dictionary {
  explicit Dictionary(int32_t count, std::initializer_list<int32_t> nulls = {})
    : validity((count + 7) / 8, 0xff) {
    indices.reserve(count);
    for (int32_t i = 0; i < count; ++i) {
      indices.push_back(i % 3);
    }
    for (const auto i : nulls) {
      validity[i / 8] &= ~(1u << (i % 8));
    }
    buffers[0] = nulls.size() ? validity.data() : nullptr;
    buffers[1] = indices.data();
    array.length = count;
    array.null_count = nulls.size();
  }

  ArrowSchema values_schema{.format = "i"};
  ArrowSchema schema{
    .format = "i", .name = "item", .dictionary = &values_schema};
  const int32_t values[3] = {10, 20, 30};
  const void* values_buffers[2] = {nullptr, values};
  ArrowArray dictionary{.length = 3, .n_buffers = 2, .buffers = values_buffers};
  std::vector<uint8_t> validity;
  std::vector<int32_t> indices;
  const void* buffers[2];
  ArrowArray array{
    .n_buffers = 2, .buffers = buffers, .dictionary = &dictionary};
};

TEST(ArrowNestedScanTest, dictionary_without_validity_bitmap) {
  Dictionary column{8};
  CheckColumn(column.schema, column.array, [](int64_t row, const Value& value) {
    ASSERT_FALSE(value.IsNull());
    EXPECT_EQ(value.GetValue<int32_t>(), 10 * (row % 3 + 1));
  });
}

enum class Container {
  List,
  StructList,
  Array,
};

void CheckDictionary(Container container, int32_t rows, int32_t first,
                     int32_t width, std::initializer_list<int32_t> nulls) {
  Dictionary column{first + rows * width, nulls};
  ArrowSchema* fields[] = {&column.schema};
  ArrowArray* field_values[] = {&column.array};
  const void* validity[] = {nullptr};
  ArrowSchema record{
    .format = "+s", .name = "record", .n_children = 1, .children = fields};
  ArrowArray records{.length = column.array.length,
                     .n_buffers = 1,
                     .n_children = 1,
                     .buffers = validity,
                     .children = field_values};
  const bool wrap = container == Container::StructList;
  const bool fixed = container == Container::Array;
  ArrowSchema* children[] = {wrap ? &record : &column.schema};
  ArrowArray* arrays[] = {wrap ? &records : &column.array};
  std::vector<int32_t> offsets;
  offsets.reserve(rows + 1);
  for (int32_t i = 0; i <= rows; ++i) {
    offsets.push_back(first + i * width);
  }
  const void* buffers[] = {nullptr, offsets.data()};
  ArrowSchema schema{
    .format = fixed ? "+w:3" : "+l", .n_children = 1, .children = children};
  ArrowArray array{.length = rows,
                   .offset = fixed ? first / width : 0,
                   .n_buffers = fixed ? 1 : 2,
                   .n_children = 1,
                   .buffers = buffers,
                   .children = arrays};
  CheckColumn(schema, array, [&](int64_t row, const Value& value) {
    ASSERT_FALSE(value.IsNull());
    const auto& entries =
      fixed ? ArrayValue::GetChildren(value) : ListValue::GetChildren(value);
    ASSERT_EQ(entries.size(), width);
    for (int32_t i = 0; i < width; ++i) {
      const auto slot = first + row * width + i;
      const auto& item =
        wrap ? StructValue::GetChildren(entries[i]).at(0) : entries[i];
      if (std::ranges::contains(nulls, slot)) {
        ASSERT_TRUE(item.IsNull()) << slot;
      } else {
        ASSERT_FALSE(item.IsNull()) << slot;
        ASSERT_EQ(item.GetValue<int32_t>(), 10 * (slot % 3 + 1)) << slot;
      }
    }
  });
}

TEST(ArrowNestedScanTest, dictionary_indices_use_child_offsets) {
  CheckDictionary(Container::List, 8, 5, 1, {0, 6, 10});
  CheckDictionary(Container::StructList, 8, 5, 1, {0, 6, 10});
  CheckDictionary(Container::Array, 4, 6, 3, {0, 6});
}

TEST(ArrowNestedScanTest, dictionary_indices_across_chunk_boundaries) {
  CheckDictionary(Container::List, 4096, 0, 1, {3000});
  CheckDictionary(Container::List, 4096, 7, 1, {2055});
  CheckDictionary(Container::List, 2048, 0, 3, {2054, 6000});
}

template<typename Offset, size_t N>
void CheckViews(std::array<Offset, 2> offsets, std::array<Offset, 2> lengths,
                std::array<int32_t, N> values) {
  ArrowSchema child_schema{.format = "i", .name = "item"};
  ArrowSchema* children[] = {&child_schema};
  ArrowSchema schema{.format = sizeof(Offset) == 4 ? "+vl" : "+vL",
                     .n_children = 1,
                     .children = children};
  const void* child_buffers[] = {nullptr, values.data()};
  ArrowArray child{.length = N, .n_buffers = 2, .buffers = child_buffers};
  ArrowArray* arrays[] = {&child};
  const void* buffers[] = {nullptr, offsets.data(), lengths.data()};
  ArrowArray array{.length = 2,
                   .n_buffers = 3,
                   .n_children = 1,
                   .buffers = buffers,
                   .children = arrays};
  CheckColumn(schema, array, [&](int64_t row, const Value& value) {
    const auto& entries = ListValue::GetChildren(value);
    ASSERT_EQ(entries.size(), lengths[row]);
    for (Offset i = 0; i < lengths[row]; ++i) {
      EXPECT_EQ(entries[i].template GetValue<int32_t>(),
                values[offsets[row] + i]);
    }
  });
}

TEST(ArrowNestedScanTest, disjoint_and_overlapping_list_views) {
  CheckViews<int32_t>({4, 0}, {3, 2}, std::array{0, 1, 2, 3, 4, 5, 6});
  CheckViews<int64_t>({0, 0}, {3, 3}, std::array{10, 20, 30});
}

struct Scan : ArrowTableFunction {
  using ArrowTableFunction::ArrowPushdownType;
};

TEST(ArrowNestedScanTest, view_in_another_column_prevents_filter_pushdown) {
  Connection connection;
  const auto supports_filter = [&](ArrowSchema* extra) {
    ArrowScanFunctionData data{nullptr};
    data.arrow_table.AddColumn(
      0, std::make_shared<ArrowType>(LogicalType::INTEGER), "id");
    if (extra) {
      data.arrow_table.AddColumn(
        1, ArrowType::GetArrowLogicalType(*connection.context, *extra), "name");
    }
    return Scan::ArrowPushdownType(data, 0);
  };
  ArrowSchema regular{.format = "u"};
  ArrowSchema view{.format = "vu", .name = "item"};
  ArrowSchema* children[] = {&view};
  ArrowSchema nested{.format = "+s", .n_children = 1, .children = children};
  EXPECT_TRUE(supports_filter(nullptr));
  EXPECT_TRUE(supports_filter(&regular));
  EXPECT_FALSE(supports_filter(&view));
  EXPECT_FALSE(supports_filter(&nested));
  nested.format = "+l";
  EXPECT_FALSE(supports_filter(&nested));
}

}  // namespace
}  // namespace duckdb::tests
