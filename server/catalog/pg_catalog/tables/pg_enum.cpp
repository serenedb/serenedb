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

#include "server/catalog/names.hpp"
#include "server/catalog/system/array_table.hpp"

using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr SystemIndex kEnumIndexes[] = {
  {kPgEnumSql["enumtypid"], SystemLookup::Object},
};

struct EnumLabel {
  int64_t type = 0;
  duckdb::idx_t index = 0;
  duckdb::string_t label;
};

class PgEnum final : public SystemTableScan<kPgEnumSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kTypes,
    .indexes = kEnumIndexes,
  }};

  static constexpr auto kLabel = Shape<kSql, const EnumLabel>(
    Col<"oid">(
      [](const auto& row) { return row.type * 10000 + row.index + 1; }),
    Col<"enumtypid">(&EnumLabel::type),
    Col<"enumsortorder">([](const auto& row) { return row.index + 1; }),
    Col<"enumlabel">([](const auto& row) { return row.label.AsView(); }));

  void Row(const Object& object, const catalog::TypeDefinition& definition) {
    const auto& type = definition.type;
    if (HasBaseType(object) || type.id() != duckdb::LogicalTypeId::ENUM) {
      return;
    }
    const auto size = duckdb::EnumType::GetSize(type);
    for (duckdb::idx_t i = 0; i < size; ++i) {
      Emit<kLabel>(
        {object.header.oid, i, duckdb::EnumType::GetString(type, i)});
    }
  }
};

}  // namespace

constinit const SystemTable gPgEnum = SystemTableOf<PgEnum>();

}  // namespace sdb::pg
