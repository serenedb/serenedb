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
#include "server/catalog/system/types.hpp"

using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr SystemIndex kIndexes[] = {
  {kPgPropgraphPropertySql["oid"], SystemLookup::Object},
  {kPgPropgraphPropertySql["pgppgid"], SystemLookup::Object},
};

struct PropertyRow {
  const Object& graph;
  const catalog::GraphProperty& property;
  ColumnType described;
};

class PgPropgraphProperty final
  : public SystemTableScan<kPgPropgraphPropertySql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kPropertyGraphs,
    .indexes = kIndexes,
  }};

  static constexpr auto kProperty = Shape<kSql, const PropertyRow>(
    Col<"oid">([](const auto& row) { return row.property.oid; }),
    Col<"pgppgid">([](const auto& row) { return row.graph.header.oid; }),
    Col<"pgpname">(
      [](const auto& row) { return SystemStableText{row.property.name}; }),
    Col<"pgptypid">([](const auto& row) { return row.described.oid; }),
    Col<"pgptypmod">([](const auto& row) { return row.described.typmod; }),
    Col<"pgpcollation">(
      [](const auto& row) { return row.described.collation; }));

  void Row(const Object& object,
           const catalog::PropertyGraphDefinition& graph) {
    if (!Allows<"pgppgid">(object.header.oid)) {
      return;
    }
    for (const auto& property : graph.properties) {
      Emit<kProperty>({object, property, DescribeColumnType(property.type)});
    }
  }
};

}  // namespace

constinit const SystemTable gPgPropgraphProperty =
  SystemTableOf<PgPropgraphProperty>();

}  // namespace sdb::pg
