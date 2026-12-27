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
  {kPgPropgraphLabelSql["oid"], SystemLookup::Object},
  {kPgPropgraphLabelSql["pglpgid"], SystemLookup::Object},
};

struct LabelRow {
  const Object& graph;
  const catalog::GraphLabel& label;
};

class PgPropgraphLabel final : public SystemTableScan<kPgPropgraphLabelSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kPropertyGraphs,
    .indexes = kIndexes,
  }};

  static constexpr auto kLabel = Shape<kSql, const LabelRow>(
    Col<"oid">([](const auto& row) { return row.label.oid; }),
    Col<"pglpgid">([](const auto& row) { return row.graph.header.oid; }),
    Col<"pgllabel">(
      [](const auto& row) { return SystemStableText{row.label.name}; }));

  void Row(const Object& object,
           const catalog::PropertyGraphDefinition& graph) {
    if (!Allows<"pglpgid">(object.header.oid)) {
      return;
    }
    for (const auto& label : graph.labels) {
      Emit<kLabel>({object, label});
    }
  }
};

}  // namespace

constinit const SystemTable gPgPropgraphLabel =
  SystemTableOf<PgPropgraphLabel>();

}  // namespace sdb::pg
