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

#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/extension_type_info.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::LogicalType;
using duckdb::LogicalTypeId;
using duckdb::RuntimeConfig;

constexpr sdb::catalog::Oid kOid = 70001;
constexpr sdb::catalog::Oid kOtherOid = 70002;

TEST(logical_type_test, naming_preserves_shared_list_and_its_child) {
  const auto base = LogicalType::LIST(LogicalType::INTEGER);
  const auto shared = base;
  ASSERT_EQ(&base.GetTypeInfo(), &shared.GetTypeInfo());

  const auto named = base.WithOid(kOid, "my_list");
  EXPECT_FALSE(base.IsNamed());
  EXPECT_FALSE(shared.IsNamed());
  EXPECT_EQ(kOid, named.Oid());
  EXPECT_EQ("my_list", named.Name());
  EXPECT_EQ(base.InternalType(), named.InternalType());
  EXPECT_EQ(LogicalType{LogicalType::INTEGER},
            duckdb::ListType::GetChildType(named));
}

TEST(logical_type_test, takes_a_type_that_is_a_part_of_it) {
  auto type = LogicalType::LIST(LogicalType::LIST(LogicalType::INTEGER));
  type = duckdb::ListType::GetChildType(type);
  EXPECT_EQ(LogicalType::LIST(LogicalType::INTEGER), type);
  type = LogicalType::INTEGER_LITERAL(duckdb::Value::INTEGER(42));
  type = duckdb::IntegerLiteral::GetType(type);
  EXPECT_EQ(LogicalType{LogicalType::INTEGER}, type);
}

TEST(logical_type_test, renaming_keeps_the_original) {
  const auto first =
    LogicalType::LIST(LogicalType::INTEGER).WithOid(kOid, "first");
  const auto second = first.WithOid(kOid, "second");
  EXPECT_EQ("first", first.Name());
  EXPECT_EQ("second", second.Name());
}

TEST(logical_type_test, named_types_are_equal_by_oid) {
  const auto list = LogicalType::LIST(LogicalType::INTEGER);
  const auto named = list.WithOid(kOid, "a");
  EXPECT_EQ(named, list.WithOid(kOid, "renamed"));
  EXPECT_NE(named, list.WithOid(kOtherOid, "a"));
  EXPECT_NE(named, list);
  EXPECT_NE(list, named);
  EXPECT_EQ(LogicalType::LIST(named),
            LogicalType::LIST(list.WithOid(kOid, "renamed")));
  EXPECT_NE(LogicalType::LIST(named), LogicalType::LIST(list));
}

TEST(logical_type_test, named_enum_keeps_its_dictionary) {
  duckdb::Vector values{LogicalType::VARCHAR, 2};
  auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(values);
  data[0] = duckdb::StringVector::AddString(values, "a");
  data[1] = duckdb::StringVector::AddString(values, "b");
  const auto base = LogicalType::ENUM(values, 2);
  const auto shared = base;

  const auto named = base.WithOid(kOid, "mood");
  EXPECT_FALSE(base.IsNamed());
  EXPECT_FALSE(shared.IsNamed());
  EXPECT_EQ("mood", named.Name());
  EXPECT_EQ(2U, duckdb::EnumType::GetSize(named));
  EXPECT_EQ(1, duckdb::EnumType::GetPos(named, "b"));
  EXPECT_EQ(-1, duckdb::EnumType::GetPos(named, "c"));
}

TEST(logical_type_test, without_a_name_the_type_is_the_one_before) {
  const LogicalType integer{LogicalTypeId::INTEGER};
  const auto unchanged = integer.WithoutName();
  EXPECT_EQ(&integer.GetTypeInfo(), &unchanged.GetTypeInfo());
  EXPECT_EQ(integer, unchanged);
  EXPECT_EQ(integer, integer.WithOid(kOid, "x").WithoutName());
}

TEST(logical_type_test, extension_modifiers_leave_shared_types_unchanged) {
  const auto base = LogicalType::LIST(LogicalType::INTEGER);
  const auto shared = base;
  auto info = std::make_unique<duckdb::ExtensionTypeInfo>();
  info->modifiers.emplace_back(duckdb::Value::INTEGER(42));

  const auto extended = base.WithExtensionInfo(std::move(info));
  EXPECT_FALSE(base.HasExtensionInfo());
  EXPECT_FALSE(shared.HasExtensionInfo());
  ASSERT_TRUE(extended.HasExtensionInfo());
  const auto& modifiers = extended.GetExtensionInfo()->modifiers;
  ASSERT_EQ(1U, modifiers.size());
  EXPECT_EQ(42, modifiers.front().value.GetValue<int32_t>());
}

TEST(logical_type_test, builtins_share_type_info_and_decimals_own_it) {
  const LogicalType integer = LogicalType::INTEGER;
  const LogicalType other{LogicalTypeId::INTEGER};
  EXPECT_EQ(&integer.GetTypeInfo(), &other.GetTypeInfo());
  EXPECT_EQ(duckdb::LogicalTypeInfoType::INVALID_TYPE_INFO,
            integer.GetTypeInfo().type);
  EXPECT_EQ(duckdb::PhysicalType::INT32, integer.InternalType());
  EXPECT_EQ(&LogicalType::JSON().GetTypeInfo(),
            &LogicalType::JSON().GetTypeInfo());
  EXPECT_EQ(&LogicalType::VARIANT().GetTypeInfo(),
            &LogicalType::VARIANT().GetTypeInfo());

  const auto first = LogicalType::DECIMAL(18, 3);
  const auto second = LogicalType::DECIMAL(18, 3);
  EXPECT_NE(&first.GetTypeInfo(), &second.GetTypeInfo());
  EXPECT_EQ(first, second);
}

TEST(logical_type_test, move_construction_leaves_the_id_without_parameters) {
  auto list = LogicalType::LIST(LogicalType::VARCHAR);
  const auto moved = std::move(list);
  EXPECT_EQ(LogicalType::LIST(LogicalType::VARCHAR), moved);
  EXPECT_EQ(LogicalTypeId::LIST, list.id());
  EXPECT_FALSE(list.HasParameters());
}

TEST(logical_type_test, names_do_not_supply_type_parameters) {
  const LogicalType list{LogicalTypeId::LIST};
  const LogicalType decimal{LogicalTypeId::DECIMAL};
  EXPECT_FALSE(list.HasParameters());
  EXPECT_FALSE(decimal.HasParameters());
  EXPECT_FALSE(LogicalType{LogicalTypeId::STRUCT}.HasParameters());
  EXPECT_TRUE(LogicalType::LIST(LogicalType::ANY).HasParameters());
  EXPECT_TRUE(LogicalType::DECIMAL(4, 1).HasParameters());
  EXPECT_FALSE(LogicalType{LogicalType::INTEGER}.HasParameters());

  const auto named = list.WithOid(kOid, "l");
  EXPECT_FALSE(named.HasParameters());
  EXPECT_EQ("l", named.ToString());
  EXPECT_EQ(duckdb::PhysicalType::INVALID,
            decimal.WithOid(kOid, "d").InternalType());
}

TEST(logical_type_test, equality_is_symmetric_across_type_info_kinds) {
  const LogicalType bare{LogicalTypeId::LIST};
  const auto generic = bare.WithExtensionInfo(nullptr);
  const auto integers = LogicalType::LIST(LogicalType::INTEGER);
  EXPECT_EQ(bare, generic);
  EXPECT_EQ(generic, bare);
  EXPECT_NE(generic, integers);
  EXPECT_NE(integers, generic);

  const LogicalType plain{LogicalType::VARCHAR};
  const auto collated = LogicalType::VARCHAR_COLLATION("nocase");
  EXPECT_EQ(plain, collated);
  EXPECT_EQ(collated, plain);
  EXPECT_FALSE(plain.EqualsIncludingCollation(collated));
}

TEST(logical_type_test, decimal_completeness_at_width_and_scale_boundaries) {
  EXPECT_TRUE(LogicalType::DECIMAL(18, 3).IsComplete());
  EXPECT_TRUE(LogicalType::DECIMAL(1, 0).IsComplete());
  EXPECT_TRUE(LogicalType::DECIMAL(10, 0).IsComplete());
  EXPECT_TRUE(LogicalType::DECIMAL(10, 10).IsComplete());
  EXPECT_TRUE(
    LogicalType::DECIMAL(duckdb::Decimal::MAX_WIDTH_DECIMAL, 0).IsComplete());
  EXPECT_TRUE(LogicalType::DECIMAL(duckdb::Decimal::MAX_WIDTH_DECIMAL,
                                   duckdb::Decimal::MAX_WIDTH_DECIMAL)
                .IsComplete());
  EXPECT_FALSE(LogicalType::DECIMAL(0, 0).IsComplete());
}

TEST(logical_type_test, decimal_completeness_propagates_through_nested_types) {
  const auto decimal = LogicalType::DECIMAL(18, 3);
  const auto list = LogicalType::LIST(decimal);
  EXPECT_TRUE(list.IsComplete());
  EXPECT_TRUE(LogicalType::ARRAY(decimal, 4).IsComplete());
  EXPECT_TRUE(LogicalType::STRUCT({{"a", decimal}}).IsComplete());
  EXPECT_TRUE(LogicalType::MAP(LogicalType::VARCHAR, decimal).IsComplete());
  EXPECT_TRUE(LogicalType::STRUCT({{"a", list}}).IsComplete());

  const auto incomplete = LogicalType::LIST(LogicalType::DECIMAL(0, 0));
  EXPECT_FALSE(LogicalType::STRUCT({{"a", incomplete}}).IsComplete());
}

TEST(logical_type_test, concrete_types_are_complete_and_placeholders_are_not) {
  const LogicalType integer{LogicalType::INTEGER};
  const LogicalType varchar{LogicalType::VARCHAR};
  EXPECT_TRUE(integer.IsComplete());
  EXPECT_TRUE(varchar.IsComplete());
  EXPECT_TRUE(
    LogicalType::STRUCT({{"a", integer}, {"b", varchar}}).IsComplete());
  EXPECT_FALSE(LogicalType{LogicalTypeId::INVALID}.IsComplete());
  EXPECT_FALSE(LogicalType{LogicalTypeId::UNKNOWN}.IsComplete());
  EXPECT_FALSE(LogicalType{LogicalTypeId::ANY}.IsComplete());
}

TEST(logical_type_test, nested_type_names_show_only_declared_fields) {
  const auto choices = LogicalType::UNION({
    {"n", LogicalType::INTEGER},
    {"A\"B", LogicalType::LIST(LogicalType::ARRAY(LogicalType::VARCHAR, 3))},
  });
  const auto type = LogicalType::STRUCT({
    {"select", LogicalType::DECIMAL(12, 2)},
    {"choices", LogicalType::MAP(LogicalType::VARCHAR, choices)},
    {"rest", LogicalType::TUPLE({LogicalType::INTEGER, LogicalType::BOOLEAN})},
  });
  EXPECT_EQ(
    "STRUCT(\"select\" DECIMAL(12,2), choices MAP(VARCHAR, UNION(n "
    "INTEGER, \"A\"\"B\" VARCHAR[3][])), rest TUPLE(INTEGER, BOOLEAN))",
    type.ToString());
}

TEST(logical_type_test, type_names_keep_unspecified_dimensions) {
  EXPECT_EQ("LIST", LogicalType{LogicalTypeId::LIST}.ToString());
  EXPECT_EQ("MAP", LogicalType{LogicalTypeId::MAP}.ToString());
  EXPECT_EQ("STRUCT", LogicalType::STRUCT({}).ToString());
  const auto any =
    LogicalType::ARRAY(LogicalType::INTEGER, duckdb::optional_idx::Invalid());
  EXPECT_EQ("INTEGER[ANY]", any.ToString());
}

TEST(logical_type_test, type_names_continue_after_deeply_nested_children) {
  auto child = LogicalType::LIST(LogicalType::INTEGER).WithOid(kOid, "keys");
  std::string expected = "STRUCT(nested keys";
  for (uint32_t i = 0; i < 32; ++i) {
    child = LogicalType::ARRAY(LogicalType::LIST(child), 3);
    expected += "[][3]";
  }
  expected += ", tail VARCHAR)";
  const auto type =
    LogicalType::STRUCT({{"nested", child}, {"tail", LogicalType::VARCHAR}});
  EXPECT_EQ(expected, type.ToString());
}

TEST(logical_type_test, parses_config_scalars_lists_and_arrays) {
  EXPECT_EQ(LogicalType{LogicalType::INTEGER},
            LogicalType::FromText("integer"));
  EXPECT_EQ(LogicalType{LogicalType::ANY}, LogicalType::FromText("any"));
  EXPECT_EQ(LogicalType::LIST(LogicalType::ANY),
            LogicalType::FromText("ANY[]"));
  EXPECT_EQ(LogicalType::LIST(LogicalType::VARCHAR),
            LogicalType::FromText("VARCHAR[]"));
  EXPECT_EQ(LogicalType::ARRAY(LogicalType::ANY, 3),
            LogicalType::FromText("ANY[3]"));
  EXPECT_EQ(LogicalType::ARRAY(LogicalType::FLOAT, 42),
            LogicalType::FromText("FLOAT[42]"));
  EXPECT_EQ(
    LogicalType::ARRAY(LogicalType::VARCHAR, duckdb::ArrayType::MAX_ARRAY_SIZE),
    LogicalType::FromText("VARCHAR[100000]"));
}

TEST(logical_type_test, parses_config_maps) {
  EXPECT_EQ(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR),
            LogicalType::FromText("MAP(VARCHAR, VARCHAR)"));
  EXPECT_EQ(LogicalType::MAP(LogicalType::ANY, LogicalType::ANY),
            LogicalType::FromText("MAP(ANY,ANY)"));
  EXPECT_EQ(LogicalType::MAP(LogicalType::INTEGER, LogicalType::ANY),
            LogicalType::FromText("MAP(INTEGER,ANY)"));
  EXPECT_EQ(LogicalType::MAP(LogicalType::ANY, LogicalType::DOUBLE),
            LogicalType::FromText("MAP(ANY, DOUBLE)"));
}

TEST(logical_type_test, parses_nested_config_types) {
  const auto date = LogicalType::STRUCT({
    {"year", LogicalType::BIGINT},
    {"month", LogicalType::BIGINT},
    {"day", LogicalType::BIGINT},
  });
  EXPECT_EQ(date, LogicalType::FromText(
                    "STRUCT(year BIGINT, month BIGINT, day BIGINT)"));
  EXPECT_EQ(
    LogicalType::LIST(date),
    LogicalType::FromText("STRUCT(year BIGINT, month BIGINT, day BIGINT)[]"));

  const auto strings = LogicalType::LIST(LogicalType::VARCHAR);
  EXPECT_EQ(LogicalType::LIST(strings), LogicalType::FromText("VARCHAR[][]"));
  EXPECT_EQ(LogicalType::ARRAY(strings, 3),
            LogicalType::FromText("VARCHAR[][3]"));
  EXPECT_EQ(LogicalType::MAP(strings, LogicalType::FLOAT),
            LogicalType::FromText("MAP(VARCHAR[],FLOAT)"));

  const auto mixed = LogicalType::STRUCT({
    {"my_list", LogicalType::LIST(LogicalType::ANY)},
    {"my_array", LogicalType::ARRAY(LogicalType::VARCHAR, 2)},
    {"my_map", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)},
  });
  EXPECT_EQ(mixed, LogicalType::FromText(
                     "STRUCT(my_list ANY[], my_array VARCHAR[2], my_map "
                     "MAP(VARCHAR,VARCHAR))"));
}

}  // namespace
