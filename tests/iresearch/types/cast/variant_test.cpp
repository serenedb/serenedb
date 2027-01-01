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
#include <span>
#include <string>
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
               irs::ProgramLimitExceeded);
  EXPECT_THROW(BlobSize({1'600'000'000, 1'600'000'000, 1'600'000'000}),
               irs::ProgramLimitExceeded);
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

std::vector<std::string> TryCastTo(const LogicalType& type,
                                   std::span<const Value> rows,
                                   std::string* error = nullptr) {
  Vector source{LogicalType::VARIANT(), rows.size()};
  for (size_t i = 0; i < rows.size(); ++i) {
    source.SetValue(i, rows[i]);
  }
  FlatVector::SetSize(source, count_t{rows.size()});
  Vector result{type, rows.size()};
  std::string text;
  EXPECT_EQ(
    VectorOperations::DefaultTryCast(source, result, rows.size(), &text),
    text.empty());
  std::vector<std::string> texts;
  for (size_t i = 0; i < rows.size(); ++i) {
    texts.push_back(result.GetValue(i).ToString());
  }
  if (error) {
    *error = text;
  }
  return texts;
}

TEST(VariantCast, ToNestedTypesRowByRow) {
  const auto variant = LogicalType::VARIANT();
  const auto integer = LogicalType::INTEGER;
  const auto text = LogicalType::VARCHAR;
  const auto list = [&](std::vector<Value> values) {
    for (auto& value : values) {
      value = value.DefaultCastAs(variant);
    }
    return Value::LIST(variant, std::move(values)).DefaultCastAs(variant);
  };
  const auto object = [&](child_list_t<Value> fields) {
    return Value::STRUCT(std::move(fields)).DefaultCastAs(variant);
  };
  const auto entry = [&](Value key, Value value) {
    return object({{"key", std::move(key)}, {"value", std::move(value)}});
  };
  const std::vector<Value> rows{
    Value{variant},
    Value{7}.DefaultCastAs(variant),
    Value{"8"}.DefaultCastAs(variant),
    Value{"[9, 10]"}.DefaultCastAs(variant),
    list({}),
    list({Value{1}, Value{"2"}}),
    list({Value{1}, Value{variant}, Value::UBIGINT(3)}),
    list({Value{"x"}, Value{1}}),
    list({list({Value{1}}), Value{variant}, list({Value{"2"}, Value{3}})}),
    object({{"a", Value{1}}, {"b", Value{"x"}}}),
    object({{"a", Value{1}}}),
    object({{"b", Value{2}}, {"c", Value{3}}, {"a", Value{"1"}}}),
    object({{"a", Value{"x"}}, {"b", Value{1}}}),
    object({{"A", Value{4}}}),
    object({{"c", Value{5}}}),
    list({Value{variant}, object({{"a", Value{1}}})}),
    list({object({{"a", Value{1}}}), object({{"b", Value{2}}})}),
    list({entry(Value{"k"}, Value{1}), entry(Value{"l"}, Value{2})}),
    list({entry(Value{"k"}, Value{1}), entry(Value{"k"}, Value{2})}),
    list({entry(Value{text}, Value{1})}),
    list({Value{variant}}),
  };
  const auto structure = LogicalType::STRUCT({{"a", integer}, {"b", text}});
  for (const auto& type :
       {LogicalType{integer}, LogicalType{text},
        LogicalType{LogicalType::JSON()}, LogicalType::LIST(integer),
        LogicalType::ARRAY(integer, 2),
        LogicalType::LIST(LogicalType::LIST(LogicalType::BIGINT)), structure,
        LogicalType::LIST(structure), LogicalType::TUPLE({integer, text}),
        LogicalType::STRUCT({{"a", LogicalType::JSON()}}),
        LogicalType::LIST(LogicalType::STRUCT({{"a", LogicalType::JSON()}})),
        LogicalType::LIST(LogicalType::UNION({{"n", integer}, {"t", text}})),
        LogicalType::MAP(text, integer)}) {
    SCOPED_TRACE(type.ToString());
    const auto together = TryCastTo(type, rows);
    for (size_t i = 0; i < rows.size(); ++i) {
      SCOPED_TRACE(rows[i].ToString());
      EXPECT_EQ(together[i], TryCastTo(type, {&rows[i], 1})[0]);
    }
  }
}

TEST(VariantCast, ToNestedTypesResults) {
  const auto variant = LogicalType::VARIANT();
  const auto integer = LogicalType::INTEGER;
  const auto text = LogicalType::VARCHAR;
  const auto object = [&](child_list_t<Value> fields) {
    return Value::STRUCT(std::move(fields)).DefaultCastAs(variant);
  };
  const auto list = [&](std::vector<Value> values) {
    return Value::LIST(variant, std::move(values)).DefaultCastAs(variant);
  };
  std::string error;

  const std::vector<Value> objects{
    object({{"a", Value{1}}, {"b", Value{"x"}}}), object({{"b", Value{2}}}),
    object({{"A", Value{4}}}), object({{"c", Value{5}}}), Value{variant}};
  EXPECT_EQ(TryCastTo(LogicalType::STRUCT({{"a", integer}, {"b", text}}),
                      objects, &error),
            (std::vector<std::string>{"{'a': 1, 'b': x}", "{'a': NULL, 'b': 2}",
                                      "{'a': 4, 'b': NULL}", "NULL", "NULL"}));
  EXPECT_EQ(error,
            "VARIANT(OBJECT(c)) is missing key 'a' to "
            "'STRUCT(a INTEGER, b VARCHAR)'");

  const std::vector<Value> lists{list({Value{variant}, objects[0]})};
  EXPECT_EQ(TryCastTo(LogicalType::LIST(
                        LogicalType::STRUCT({{"b", LogicalType::JSON()}})),
                      lists),
            (std::vector<std::string>{"[NULL, {'b': '\"x\"'}]"}));

  const auto entry = [&](Value key, int value) {
    return object({{"key", std::move(key)}, {"value", Value{value}}});
  };
  const auto map = LogicalType::MAP(text, integer);
  const std::vector<Value> maps{
    list({entry(Value{"k"}, 1), entry(Value{"l"}, 2)}),
    list({entry(Value{"k"}, 1), entry(Value{"k"}, 2)}),
    list({entry(Value{text}, 1)}), list({Value{variant}})};
  EXPECT_EQ(TryCastTo(map, maps, &error),
            (std::vector<std::string>{"{k=1, l=2}", "NULL", "NULL", "NULL"}));
  EXPECT_EQ(error,
            "Map keys must be unique, can't convert VARIANT to "
            "'MAP(VARCHAR, INTEGER)'");
}

}  // namespace
