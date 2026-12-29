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

using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr SystemIndex kIndexes[] = {
  {kPgPropgraphLabelPropertySql["oid"], SystemLookup::Object},
  {kPgPropgraphLabelPropertySql["plppropid"], SystemLookup::Object},
  {kPgPropgraphLabelPropertySql["plpellabelid"], SystemLookup::Object},
};

struct LabelPropertyRow {
  const catalog::GraphElementLabel& label;
  const catalog::GraphLabelProperty& property;
};

class PgPropgraphLabelProperty final
  : public SystemTableScan<kPgPropgraphLabelPropertySql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kPropertyGraphs,
    .indexes = kIndexes,
  }};

  static constexpr auto kLabelProperty = Shape<kSql, const LabelPropertyRow>(
    Col<"oid">([](const auto& row) { return row.property.oid; }),
    Col<"plppropid">([](const auto& row) { return row.property.property; }),
    Col<"plpellabelid">([](const auto& row) { return row.label.oid; }),
    Col<"plpexpr">([](const auto& row, SystemScan& scan) {
      return scan.PrinterForReader().Expression(*row.property.expression);
    }));

  void Row(const Object&, const catalog::PropertyGraphDefinition& graph) {
    for (const auto& element : graph.elements) {
      for (const auto& label : element.labels) {
        for (const auto& property : label.properties) {
          Emit<kLabelProperty>({label, property});
        }
      }
    }
  }
};

}  // namespace

constinit const SystemTable gPgPropgraphLabelProperty =
  SystemTableOf<PgPropgraphLabelProperty>();

}  // namespace sdb::pg
