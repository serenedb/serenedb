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

#include <magic_enum/magic_enum.hpp>

#include "iresearch/types/physical_type_axis.hpp"

namespace {

using duckdb::PhysicalType;

template<typename Axis>
PhysicalType Reached(PhysicalType type) {
  return irs::ResolveOr<Axis>(
    type, []<typename T> { return duckdb::GetTypeId<T>(); },
    [] { return PhysicalType::INVALID; });
}

template<typename Axis>
void ReachesItsTypesOnly() {
  for (const auto type : magic_enum::enum_values<PhysicalType>()) {
    EXPECT_EQ(Reached<Axis>(type),
              Axis::Contains(type) ? type : PhysicalType::INVALID)
      << magic_enum::enum_name(type);
  }
}

TEST(physical_type_axis_test, reaches_its_types_only) {
  ReachesItsTypesOnly<duckdb::EnumTypes>();
  ReachesItsTypesOnly<duckdb::DecimalTypes>();
  ReachesItsTypesOnly<duckdb::IntegerTypes>();
  ReachesItsTypesOnly<duckdb::IntegralTypes>();
  ReachesItsTypesOnly<duckdb::NumericTypes>();
  ReachesItsTypesOnly<duckdb::FixedWidthTypes>();
  ReachesItsTypesOnly<duckdb::PrimitiveTypes>();
  ReachesItsTypesOnly<duckdb::EnumTypes::With<bool, duckdb::string_t>>();
  EXPECT_FALSE(duckdb::PrimitiveTypes::Contains(PhysicalType::LIST));
  EXPECT_TRUE(duckdb::PrimitiveTypes::Contains(PhysicalType::VARCHAR));
}

TEST(physical_type_axis_test, bool_as_byte) {
  using Axis = duckdb::PrimitiveTypes::BoolAsByte;
  EXPECT_EQ(Reached<Axis>(PhysicalType::BOOL), PhysicalType::INT8);
  EXPECT_EQ(Reached<Axis>(PhysicalType::INT8), PhysicalType::INT8);
  EXPECT_EQ(Reached<Axis>(PhysicalType::DOUBLE), PhysicalType::DOUBLE);
}

TEST(physical_type_axis_test, other_types_throw) {
  const auto size = [](PhysicalType type) {
    return irs::Resolve<duckdb::DecimalTypes>(
      type, []<typename T> { return sizeof(T); });
  };
  EXPECT_EQ(size(PhysicalType::INT16), 2);
  EXPECT_EQ(size(PhysicalType::INT128), 16);
  EXPECT_ANY_THROW(size(PhysicalType::DOUBLE));
}

}  // namespace
