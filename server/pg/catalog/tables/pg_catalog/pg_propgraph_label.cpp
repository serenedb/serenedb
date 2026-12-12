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
  {kPgPropgraphLabelSql["oid"], SystemLookup::Object},
  {kPgPropgraphLabelSql["pglpgid"], SystemLookup::Object},
};

struct LabelRow {
  const duckdb::PropertyGraphCatalogEntry& graph;
  const duckdb::PropertyGraphName& label;
};

class PgPropgraphLabel final : public SystemTableScan<kPgPropgraphLabelSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    CatalogSource{kPropertyGraphTypes, SystemSchemas::Skip, kIndexes}};

  static constexpr auto kLabel = Shape<kSql, const LabelRow>(
    Col<"oid">([](const auto& row) { return row.label.oid; }),
    Col<"pglpgid">([](const auto& row) { return row.graph.oid; }),
    Col<"pgllabel">(
      [](const auto& row) -> const auto& { return row.label.name; }));

  void Row(const duckdb::PropertyGraphCatalogEntry& graph) {
    if (!Allows<"pglpgid">(graph.oid)) {
      return;
    }
    for (const auto& label : graph.Labels()) {
      Emit<kLabel>({graph, label});
    }
  }
};

}  // namespace

SystemTable gPgPropgraphLabel = SystemTableOf<PgPropgraphLabel>();

}  // namespace sdb::pg
