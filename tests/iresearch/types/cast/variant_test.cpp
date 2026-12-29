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

#include <absl/strings/str_replace.h>
#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <limits>
#include <vector>

#include "iresearch/types/cast/variant/to_variant.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/variant.hpp"

namespace {

using namespace duckdb;

uint32_t BlobSize(const std::array<uint32_t, 3>& lengths) {
  Vector row{LogicalType::TUPLE(
               std::vector<LogicalType>(lengths.size(), LogicalType::VARCHAR)),
             1};
  auto& children = StructVector::GetEntries(row);
  for (size_t i = 0; i < lengths.size(); ++i) {
    FlatVector::GetDataMutable<string_t>(children[i])[0] = string_t{lengths[i]};
    FlatVector::SetSize(children[i], 1);
  }
  FlatVector::SetSize(row, 1);

  auto& allocator = Allocator::DefaultAllocator();
  DataChunk offsets;
  offsets.Initialize(allocator,
                     std::vector<LogicalType>(4, LogicalType::UINTEGER), 1);
  offsets.SetChildCardinality(1);
  variant::InitializeOffsets(offsets, 1);

  Vector result{LogicalType::VARIANT(), 1};
  auto& keys = ListVector::GetChildMutable(VariantVector::GetKeys(result));
  OrderedOwningStringMap<uint32_t> dictionary(
    StringVector::GetStringAllocator(keys));
  SelectionVector selection;
  variant::ToVariantSourceData source{row};
  VariantVectorData data{result};
  variant::JSONVariantInputs json{JSON_TYPE_READ_FLAGS, allocator};
  variant::ToVariantGlobalResultData target{data, offsets, dictionary,
                                            selection, json};
  EXPECT_TRUE(variant::ConvertToVariant<false>(source, target, 1, nullptr,
                                               nullptr, true));
  return variant::OffsetData::GetBlob(offsets)[0];
}

TEST(VariantCast, BlobBoundary) {
  constexpr std::array<uint32_t, 3> kBoundary{2'000'000'000, 2'000'000'000,
                                              294'867'278};
  EXPECT_EQ(BlobSize(kBoundary),
            std::numeric_limits<uint32_t>::max() - 100'000);
  EXPECT_THROW(BlobSize({2'000'000'000, 2'000'000'000, 295'067'278}),
               InvalidInputException);
  EXPECT_THROW(BlobSize({1'600'000'000, 1'600'000'000, 1'600'000'000}),
               InvalidInputException);
}

TEST(VariantCast, SelectedRowsOfNestedUnions) {
  const child_list_t<LogicalType> members{{"num", LogicalType::INTEGER},
                                          {"str", LogicalType::VARCHAR}};
  const auto type = LogicalType::UNION(members);
  const Value null{type};
  const auto num = Value::UNION(members, 0, Value::INTEGER(1));
  const auto str = Value::UNION(members, 1, Value{"text"});

  const auto check = [](const LogicalType& type,
                        const std::vector<Value>& rows) {
    Vector source{type, rows.size()};
    for (size_t i = 0; i < rows.size(); ++i) {
      source.SetValue(i, rows[i]);
    }
    FlatVector::SetSize(source, count_t{rows.size()});
    for (size_t first = 0; first < rows.size(); ++first) {
      const auto count = rows.size() - first;
      SelectionVector selection{count};
      for (size_t i = 0; i < count; ++i) {
        selection.set_index(i, rows.size() - 1 - i);
      }
      Vector selected{source, selection, count};
      Vector result{LogicalType::VARIANT(), count};
      VectorOperations::DefaultCast(selected, result, count);
      for (size_t i = 0; i < count; ++i) {
        EXPECT_EQ(result.GetValue(i).ToString(),
                  absl::StrReplaceAll(rows[rows.size() - 1 - i].ToString(),
                                      {{"(", "["}, {")", "]"}}));
      }
    }
  };

  const auto list = LogicalType::LIST(type);
  check(list, {Value{list}, Value::LIST(type, {null}), Value::LIST(type, {num}),
               Value::LIST(type, {str, null}),
               Value::LIST(type, std::vector<Value>{}),
               Value::LIST(type, {num, str})});
  check(LogicalType::ARRAY(type, 2),
        {Value::ARRAY(type, {null, null}), Value::ARRAY(type, {num, null}),
         Value{LogicalType::ARRAY(type, 2)}, Value::ARRAY(type, {str, num})});
  for (const auto& pair :
       {LogicalType::TUPLE({type, LogicalType::INTEGER}),
        LogicalType::STRUCT({{"u", type}, {"v", LogicalType::INTEGER}})}) {
    const Value none{pair};
    const auto first = Value::STRUCT(pair, {null, Value::INTEGER(1)});
    const auto second = Value::STRUCT(pair, {str, Value{LogicalType::INTEGER}});
    const auto third = Value::STRUCT(pair, {num, Value::INTEGER(2)});
    check(pair, {first, none, second, third});
    check(LogicalType::LIST(pair),
          {Value::LIST(pair, {none, first}), Value{LogicalType::LIST(pair)},
           Value::LIST(pair, {second}), Value::LIST(pair, {third, none})});
  }
}

}  // namespace
