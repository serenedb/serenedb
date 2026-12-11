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

#pragma once

#include <cstdint>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace duckdb {

enum class ClickHouseRange : uint8_t {
  None,
  Date,
  Date32,
  DateTime,
  DateTime64,
};

struct ClickHouseType {
  LogicalType type;
  std::string wire;
  ClickHouseRange range = ClickHouseRange::None;
  std::vector<ClickHouseType> children;
};

std::optional<ClickHouseType> ParseClickHouseType(std::string_view text);

struct ClickHouseColumns {
  vector<std::string> names;
  vector<LogicalType> types;
  vector<std::string> selects;
  vector<bool> text;
  vector<std::string> clickhouse_types;

  void Add(std::string name, std::string type, bool binary_as_blob);
  bool PushdownUnsafe(idx_t column) const;
};

LogicalType ClickHouseSendType(const LogicalType& type);

void CheckClickHouseRange(const ClickHouseType& type, Vector& vector,
                          idx_t count);

std::string ClickHouseQuoteIdentifier(std::string_view name);

std::string ClickHouseStringLiteral(std::string_view value);

std::string ClickHouseValueLiteral(const Value& value);

std::string LogicalTypeToClickHouseType(const LogicalType& type, bool nullable);

bool ClickHouseComparisonUnsafe(const LogicalType& type,
                                std::string_view clickhouse_type);

}  // namespace duckdb
