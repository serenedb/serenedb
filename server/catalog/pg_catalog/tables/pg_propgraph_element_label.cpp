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
  {kPgPropgraphElementLabelSql["oid"], SystemLookup::Object},
  {kPgPropgraphElementLabelSql["pgellabelid"], SystemLookup::Object},
  {kPgPropgraphElementLabelSql["pgelelid"], SystemLookup::Object},
};

struct ElementLabelRow {
  const catalog::GraphElement& element;
  const catalog::GraphElementLabel& label;
};

class PgPropgraphElementLabel final
  : public SystemTableScan<kPgPropgraphElementLabelSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kPropertyGraphs,
    .indexes = kIndexes,
  }};

  static constexpr auto kElementLabel = Shape<kSql, const ElementLabelRow>(
    Col<"oid">([](const auto& row) { return row.label.oid; }),
    Col<"pgellabelid">([](const auto& row) { return row.label.label; }),
    Col<"pgelelid">([](const auto& row) { return row.element.oid; }));

  void Row(const Object&, const catalog::PropertyGraphDefinition& graph) {
    for (const auto& element : graph.elements) {
      for (const auto& label : element.labels) {
        Emit<kElementLabel>({element, label});
      }
    }
  }
};

}  // namespace

constinit const SystemTable gPgPropgraphElementLabel =
  SystemTableOf<PgPropgraphElementLabel>();

}  // namespace sdb::pg
