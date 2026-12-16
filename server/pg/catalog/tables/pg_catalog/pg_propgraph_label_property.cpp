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
#include "pg/catalog/utils/property_graph.h"

namespace sdb::pg {
namespace {

constexpr SystemIndex kIndexes[] = {
  {kPgPropgraphLabelPropertySql["oid"], SystemLookup::Object},
  {kPgPropgraphLabelPropertySql["plppropid"], SystemLookup::Object},
  {kPgPropgraphLabelPropertySql["plpellabelid"], SystemLookup::Object},
};

struct LabelPropertyRow {
  const duckdb::PropertyGraphCatalogEntry& graph;
  const duckdb::PropertyGraphLabel& label;
  const duckdb::PropertyGraphProperty& property;
};

class PgPropgraphLabelProperty final
  : public SystemTableScan<kPgPropgraphLabelPropertySql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    CatalogSource{kPropertyGraphTypes, SystemSchemas::Skip, kIndexes}};

  static constexpr auto kLabelProperty = Shape<kSql, const LabelPropertyRow>(
    Col<"oid">([](const auto& row) { return row.property.oid; }),
    Col<"plppropid">([](const auto& row) {
      return GraphNameOid(row.graph.Properties(), row.property.name);
    }),
    Col<"plpellabelid">([](const auto& row) { return row.label.oid; }),
    Col<"plpexpr">(
      [](const auto& row) { return row.property.expression->ToString(); }));

  void Row(const duckdb::PropertyGraphCatalogEntry& graph) {
    for (const auto& element : graph.Elements()) {
      for (const auto& label : element.labels) {
        for (const auto& property : label.properties) {
          Emit<kLabelProperty>({graph, label, property});
        }
      }
    }
  }
};

}  // namespace

SystemTable gPgPropgraphLabelProperty =
  SystemTableOf<PgPropgraphLabelProperty>();

}  // namespace sdb::pg
