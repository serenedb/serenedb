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
#include <iresearch/database_connector/sql_session.hpp>
#include <iresearch/main/client_context.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/source.hpp"

namespace sdb::remote {

enum class ClickHouseTime : uint8_t {
  None,
  Date,
  Date32,
  DateTime,
  DateTime64,
};

struct ClickHouseEnum {
  static constexpr int32_t kUnknown = -1;

  struct Entry {
    int16_t value;
    std::string label;
  };

  explicit ClickHouseEnum(std::span<const Entry> entries);

  int32_t first = 0;
  std::vector<int32_t> positions;
  duckdb::Vector labels;
};

struct ClickHouseType {
  duckdb::LogicalType type;
  std::string wire;
  ClickHouseTime time = ClickHouseTime::None;
  uint32_t column = 0;
  bool checked = false;
  std::unique_ptr<const ClickHouseEnum> labels;
  std::vector<ClickHouseType> children;
};

struct ClickHouseOwn final : SqlOwn {
  const ClickHouseType* TypeOf(uint32_t column) const noexcept {
    return types[column] ? &*types[column] : nullptr;
  }

  std::vector<std::optional<ClickHouseType>> types;
  std::string split_key;
  uint32_t row_id = 0;
  std::string row_id_select;
  SqlVirtualColumn row_id_column;
  bool lags = false;
};

std::string ClickHouseTypeCheck(const ClickHouseOwn& own,
                                const catalog::RemoteObject& object,
                                uint32_t column);
std::optional<uint32_t> ClickHouseChangedColumn(std::string_view error);

void AddClickHouseColumn(catalog::RemoteObject& object, ClickHouseOwn& own,
                         std::string name, std::string type,
                         bool binary_as_blob);

void ClickHouseConvert(duckdb::ClientContext& context,
                       const ClickHouseType* type, duckdb::Vector& source,
                       duckdb::Vector& target, duckdb::idx_t count);
void ClickHouseConvert(duckdb::ClientContext& context,
                       duckdb::DataChunk& source, duckdb::DataChunk& target,
                       duckdb::idx_t count,
                       std::span<const ClickHouseType* const> types);

bool HasTime(const ClickHouseType& type);
void CheckClickHouseRange(const ClickHouseType& type, duckdb::Vector& vector,
                          duckdb::idx_t count);

duckdb::LogicalType ClickHouseSendType(const duckdb::LogicalType& type);
duckdb::LogicalType ClickHouseStoredType(const duckdb::LogicalType& type);
std::string ClickHouseTypeName(const duckdb::LogicalType& type, bool nullable);
std::string ClickHouseLiteral(const duckdb::Value& value);

}  // namespace sdb::remote
