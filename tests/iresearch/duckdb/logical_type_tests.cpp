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
#include <iresearch/common/extension_type_info.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/decimal.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/main/config.hpp>
#include <memory>
#include <utility>

#include "tests_shared.hpp"

namespace {

using duckdb::DBConfig;
using duckdb::LogicalType;
using duckdb::LogicalTypeId;

TEST(logical_type_test, alias_preserves_shared_list_and_its_child) {
  const auto base = LogicalType::LIST(LogicalType::INTEGER);
  const auto shared = base;
  ASSERT_EQ(&base.GetTypeInfo(), &shared.GetTypeInfo());

  const auto aliased = base.WithAlias("MY_LIST");
  EXPECT_FALSE(base.HasAlias());
  EXPECT_FALSE(shared.HasAlias());
  EXPECT_EQ("MY_LIST", aliased.GetAlias());
  EXPECT_EQ(base.InternalType(), aliased.InternalType());
  EXPECT_EQ(LogicalType{LogicalType::INTEGER},
            duckdb::ListType::GetChildType(aliased));
}

TEST(logical_type_test, replacing_an_alias_keeps_the_original) {
  const auto first = LogicalType::LIST(LogicalType::INTEGER).WithAlias("FIRST");
  const auto second = first.WithAlias("SECOND");
  EXPECT_EQ("FIRST", first.GetAlias());
  EXPECT_EQ("SECOND", second.GetAlias());
}

TEST(logical_type_test, aliased_enum_keeps_its_dictionary) {
  duckdb::Vector values{LogicalType::VARCHAR, 2};
  auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(values);
  data[0] = duckdb::StringVector::AddString(values, "a");
  data[1] = duckdb::StringVector::AddString(values, "b");
  const auto base = LogicalType::ENUM(values, 2);
  const auto shared = base;

  const auto aliased = base.WithAlias("MOOD");
  EXPECT_FALSE(base.HasAlias());
  EXPECT_FALSE(shared.HasAlias());
  EXPECT_EQ("MOOD", aliased.GetAlias());
  EXPECT_EQ(2U, duckdb::EnumType::GetSize(aliased));
  EXPECT_EQ(1, duckdb::EnumType::GetPos(aliased, "b"));
  EXPECT_EQ(-1, duckdb::EnumType::GetPos(aliased, "c"));
}

TEST(logical_type_test, empty_alias_preserves_the_unaliased_type) {
  const LogicalType integer{LogicalTypeId::INTEGER};
  const auto unchanged = integer.WithAlias("");
  EXPECT_EQ(&integer.GetTypeInfo(), &unchanged.GetTypeInfo());
  EXPECT_EQ(integer, unchanged);
  EXPECT_EQ(integer, integer.WithAlias("x").WithAlias(""));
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

TEST(logical_type_test, aliases_do_not_supply_type_parameters) {
  const LogicalType list{LogicalTypeId::LIST};
  const LogicalType decimal{LogicalTypeId::DECIMAL};
  EXPECT_FALSE(list.HasParameters());
  EXPECT_FALSE(decimal.HasParameters());
  EXPECT_FALSE(LogicalType{LogicalTypeId::STRUCT}.HasParameters());
  EXPECT_TRUE(LogicalType::LIST(LogicalType::ANY).HasParameters());
  EXPECT_TRUE(LogicalType::DECIMAL(4, 1).HasParameters());
  EXPECT_FALSE(LogicalType{LogicalType::INTEGER}.HasParameters());

  const auto aliased = list.WithAlias("L");
  EXPECT_FALSE(aliased.HasParameters());
  EXPECT_EQ("L", aliased.ToString());
  EXPECT_EQ(duckdb::PhysicalType::INVALID,
            decimal.WithAlias("D").InternalType());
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

TEST(logical_type_test, parses_config_scalars_lists_and_arrays) {
  EXPECT_EQ(LogicalType{LogicalType::INTEGER},
            DBConfig::ParseLogicalType("integer"));
  EXPECT_EQ(LogicalType{LogicalType::ANY}, DBConfig::ParseLogicalType("any"));
  EXPECT_EQ(LogicalType::LIST(LogicalType::ANY),
            DBConfig::ParseLogicalType("ANY[]"));
  EXPECT_EQ(LogicalType::LIST(LogicalType::VARCHAR),
            DBConfig::ParseLogicalType("VARCHAR[]"));
  EXPECT_EQ(LogicalType::ARRAY(LogicalType::ANY, 3),
            DBConfig::ParseLogicalType("ANY[3]"));
  EXPECT_EQ(LogicalType::ARRAY(LogicalType::FLOAT, 42),
            DBConfig::ParseLogicalType("FLOAT[42]"));
  EXPECT_EQ(
    LogicalType::ARRAY(LogicalType::VARCHAR, duckdb::ArrayType::MAX_ARRAY_SIZE),
    DBConfig::ParseLogicalType("VARCHAR[100000]"));
}

TEST(logical_type_test, parses_config_maps_and_unions) {
  EXPECT_EQ(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR),
            DBConfig::ParseLogicalType("MAP(VARCHAR, VARCHAR)"));
  EXPECT_EQ(LogicalType::MAP(LogicalType::ANY, LogicalType::ANY),
            DBConfig::ParseLogicalType("MAP(ANY,ANY)"));
  EXPECT_EQ(LogicalType::MAP(LogicalType::INTEGER, LogicalType::ANY),
            DBConfig::ParseLogicalType("MAP(INTEGER,ANY)"));
  EXPECT_EQ(LogicalType::MAP(LogicalType::ANY, LogicalType::DOUBLE),
            DBConfig::ParseLogicalType("MAP(ANY, DOUBLE)"));
  EXPECT_EQ(
    LogicalType::UNION({
      {"num", LogicalType::INTEGER},
      {"v", LogicalType::VARCHAR},
      {"f", LogicalType::FLOAT},
    }),
    DBConfig::ParseLogicalType("UNION(num INTEGER, v VARCHAR, f FLOAT)"));
}

TEST(logical_type_test, parses_nested_config_types) {
  const auto date = LogicalType::STRUCT({
    {"year", LogicalType::BIGINT},
    {"month", LogicalType::BIGINT},
    {"day", LogicalType::BIGINT},
  });
  EXPECT_EQ(date, DBConfig::ParseLogicalType(
                    "STRUCT(year BIGINT, month BIGINT, day BIGINT)"));
  EXPECT_EQ(LogicalType::LIST(date),
            DBConfig::ParseLogicalType(
              "STRUCT(year BIGINT, month BIGINT, day BIGINT)[]"));

  const auto strings = LogicalType::LIST(LogicalType::VARCHAR);
  EXPECT_EQ(LogicalType::LIST(strings),
            DBConfig::ParseLogicalType("VARCHAR[][]"));
  EXPECT_EQ(LogicalType::ARRAY(strings, 3),
            DBConfig::ParseLogicalType("VARCHAR[][3]"));
  EXPECT_EQ(LogicalType::MAP(strings, LogicalType::FLOAT),
            DBConfig::ParseLogicalType("MAP(VARCHAR[],FLOAT)"));

  const auto mixed = LogicalType::STRUCT({
    {"my_list", LogicalType::LIST(LogicalType::ANY)},
    {"my_array", LogicalType::ARRAY(LogicalType::VARCHAR, 2)},
    {"my_map", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)},
  });
  EXPECT_EQ(mixed, DBConfig::ParseLogicalType(
                     "STRUCT(my_list ANY[], my_array VARCHAR[2], my_map "
                     "MAP(VARCHAR,VARCHAR))"));
}

}  // namespace
