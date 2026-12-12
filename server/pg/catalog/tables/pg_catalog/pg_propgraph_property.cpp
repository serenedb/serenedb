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

#include <iresearch/catalog/catalog_entry/property_graph_catalog_entry.hpp>

#include "pg/catalog/tables/tables.h"
#include "pg/catalog/utils/lookup.h"

namespace sdb::pg {
namespace {

constexpr SystemIndex kIndexes[] = {
  {kPgPropgraphPropertySql["oid"], SystemLookup::Object},
  {kPgPropgraphPropertySql["pgppgid"], SystemLookup::Object},
};

struct PropertyRow {
  const duckdb::PropertyGraphCatalogEntry& graph;
  const duckdb::PropertyGraphName& property;
  ColumnType described;
};

const duckdb::LogicalType* PropertyType(
  const duckdb::PropertyGraphCatalogEntry& graph,
  const duckdb::Identifier& name) {
  for (const auto& element : graph.Elements()) {
    for (const auto& label : element.labels) {
      for (const auto& property : label.properties) {
        if (property.name == name) {
          return &property.type;
        }
      }
    }
  }
  return nullptr;
}

class PgPropgraphProperty final
  : public SystemTableScan<kPgPropgraphPropertySql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    CatalogSource{kPropertyGraphTypes, SystemSchemas::Skip, kIndexes}};

  static constexpr auto kProperty = Shape<kSql, const PropertyRow>(
    Col<"oid">([](const auto& row) { return row.property.oid; }),
    Col<"pgppgid">([](const auto& row) { return row.graph.oid; }),
    Col<"pgpname">(
      [](const auto& row) -> const auto& { return row.property.name; }),
    Col<"pgptypid">([](const auto& row) { return row.described.oid; }),
    Col<"pgptypmod">([](const auto& row) { return row.described.typmod; }),
    Col<"pgpcollation">(
      [](const auto& row) { return row.described.collation; }));

  void Row(const duckdb::PropertyGraphCatalogEntry& graph) {
    if (!Allows<"pgppgid">(graph.oid)) {
      return;
    }
    for (const auto& property : graph.Properties()) {
      const auto* type = PropertyType(graph, property.name);
      SDB_ASSERT(type);
      Emit<kProperty>({graph, property, DescribeColumn(*type, nullptr)});
    }
  }
};

}  // namespace

SystemTable gPgPropgraphProperty = SystemTableOf<PgPropgraphProperty>();

}  // namespace sdb::pg
