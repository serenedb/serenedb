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

#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/columns.hpp"

using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr SystemIndex kIndexes[] = {
  {kPgAttrdefSql["adrelid"], SystemLookup::Object},
};

struct AttrdefRow {
  const Object& table;
  const catalog::Column& column;
  int16_t attnum = 0;
};

class PgAttrdef final : public SystemTableScan<kPgAttrdefSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10000;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kTables,
    .indexes = kIndexes,
  }};

  static constexpr auto kAttrdef = Shape<kSql, const AttrdefRow>(
    Col<"oid">([](const auto& row) { return row.column.oid; }),
    Col<"adrelid">([](const auto& row) { return row.table.header.oid; }),
    Col<"adnum">(&AttrdefRow::attnum),
    Col<"adbin">([](const auto& row, SystemScan& scan) {
      return DefaultText(scan.PrinterForReader(), row.column);
    }));

  void Row(const Object& object, const catalog::TableDefinition& table) {
    int16_t attnum = 0;
    for (const auto& column : table.columns) {
      ++attnum;
      if (HasAttrdef(column)) {
        Emit<kAttrdef>({object, column, attnum});
      }
    }
  }
};

}  // namespace

constinit const SystemTable gPgAttrdef = SystemTableOf<PgAttrdef>();

}  // namespace sdb::pg
