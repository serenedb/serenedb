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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "server/formats/values/serialize.hpp"
#include "server/network/pg/client.hpp"
#include "server/remote/source.hpp"
#include "server/remote/sql/session.hpp"

namespace sdb::remote {

struct PostgresType {
  enum class Read : uint8_t {
    AsIs,
    AsText,
    Trimmed,
  };

  uint32_t oid = 0;
  Read read = Read::AsIs;
  std::vector<PostgresType> children;
};

struct PostgresTypeRow {
  std::string_view schema;
  std::string_view name;
  uint32_t oid = 0;
  int32_t modifier = -1;
  uint32_t dimensions = 0;
  char kind = 0;
  char element_kind = 0;
};

struct PostgresOwn final : SqlOwn {
  std::vector<PostgresType> types;
  std::vector<uint32_t> parameter_types;
  uint64_t pages = 0;
  bool plain_table = false;
};

using FindPostgresType = absl::FunctionRef<const catalog::RemoteObject*(
  std::string_view schema, std::string_view name)>;

duckdb::LogicalType FromPostgres(const PostgresTypeRow& row, PostgresType& type,
                                 FindPostgresType find);
duckdb::LogicalType ToPostgres(const duckdb::LogicalType& type);
int32_t SridOf(const duckdb::LogicalType& type);
std::string PostgresTypeName(const duckdb::LogicalType& type);
std::string_view PostgresTypeName(std::string_view sql_name) noexcept;

std::optional<std::string_view> PostgresReadCast(
  const duckdb::LogicalType& type, const PostgresType& remote);
bool ComparesAsText(uint32_t oid) noexcept;
bool KeyIsSentAsText(const duckdb::LogicalType& type) noexcept;
bool WritesAsText(const duckdb::LogicalType& type, const PostgresType& remote);
irs::pg::RemoteType WireType(const PostgresType& type);
irs::pg::SerializationContext RemoteText(duckdb::ClientContext* context);
void CheckColumn(const catalog::RemoteObject& object, duckdb::column_t column,
                 const irs::pg::Field& field);

}  // namespace sdb::remote
