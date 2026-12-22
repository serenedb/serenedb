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

#include "iresearch/utils/meta/enum_util.hpp"
#include "server/parser/parsed_data/alter_table_info.hpp"
#include <magic_enum/magic_enum.hpp>
#include <string_view>

namespace duckdb {
namespace {

TEST(AlterTableTypeTest, SetColumnCompressionRoundTrips) {
  constexpr auto kType = AlterTableType::SET_COLUMN_COMPRESSION;
  const std::string_view name = magic_enum::enum_name(kType);
  EXPECT_EQ(name, "SET_COLUMN_COMPRESSION");
  EXPECT_EQ(EnumFromString<AlterTableType>(name), kType);
}

}  // namespace
}  // namespace duckdb
