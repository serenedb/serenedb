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
  {kPgPropgraphElementSql["oid"], SystemLookup::Object},
  {kPgPropgraphElementSql["pgepgid"], SystemLookup::Object},
};

struct ElementRow {
  const duckdb::PropertyGraphCatalogEntry& graph;
  const duckdb::PropertyGraphElement& element;

  bool IsEdge() const {
    return element.kind == duckdb::PropertyGraphElementKind::EDGE;
  }

  duckdb::idx_t Vertex(const duckdb::PropertyGraphEndpoint& endpoint) const {
    const auto* vertex = FindGraphElement(graph, endpoint.vertex);
    return IsEdge() && vertex ? vertex->oid : duckdb::idx_t{0};
  }

  static std::vector<int16_t> Key(SystemScan& scan,
                                  std::span<const duckdb::Identifier> columns,
                                  const duckdb::PropertyGraphElement& owner) {
    auto table = ElementTable(scan.Context(), owner);
    if (!table) {
      return {};
    }
    return ElementAttnums(scan.Context(), *table, columns);
  }

  std::optional<std::vector<int16_t>> EdgeKey(
    SystemScan& scan, const duckdb::PropertyGraphEndpoint& endpoint) const {
    if (!IsEdge()) {
      return std::nullopt;
    }
    return Key(scan, endpoint.key, element);
  }

  std::optional<std::vector<int16_t>> Reference(
    SystemScan& scan, const duckdb::PropertyGraphEndpoint& endpoint) const {
    const auto* vertex = FindGraphElement(graph, endpoint.vertex);
    if (!IsEdge() || !vertex) {
      return std::nullopt;
    }
    return Key(scan, endpoint.references, *vertex);
  }
};

class PgPropgraphElement final
  : public SystemTableScan<kPgPropgraphElementSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{
    CatalogSource{kPropertyGraphTypes, SystemSchemas::Skip, kIndexes}};

  static constexpr auto kElement = Shape<kSql, const ElementRow>(
    Col<"oid">([](const auto& row) { return row.element.oid; }),
    Col<"pgepgid">([](const auto& row) { return row.graph.oid; }),
    Col<"pgerelid">([](const auto& row, SystemScan& scan) {
      auto table = ElementTable(scan.Context(), row.element);
      return table ? table->oid : duckdb::idx_t{0};
    }),
    Col<"pgealias">(
      [](const auto& row) -> const auto& { return row.element.alias; }),
    Col<"pgekind">([](const auto& row) { return row.IsEdge() ? 'e' : 'v'; }),
    Col<"pgesrcvertexid">(
      [](const auto& row) { return row.Vertex(row.element.source); }),
    Col<"pgedestvertexid">(
      [](const auto& row) { return row.Vertex(row.element.destination); }),
    Col<"pgekey">([](const auto& row, SystemScan& scan) {
      return ElementRow::Key(scan, row.element.key, row.element);
    }),
    Col<"pgesrckey">([](const auto& row, SystemScan& scan) {
      return row.EdgeKey(scan, row.element.source);
    }),
    Col<"pgesrcref">([](const auto& row, SystemScan& scan) {
      return row.Reference(scan, row.element.source);
    }),
    Col<"pgedestkey">([](const auto& row, SystemScan& scan) {
      return row.EdgeKey(scan, row.element.destination);
    }),
    Col<"pgedestref">([](const auto& row, SystemScan& scan) {
      return row.Reference(scan, row.element.destination);
    }));

  void Row(const duckdb::PropertyGraphCatalogEntry& graph) {
    if (!Allows<"pgepgid">(graph.oid)) {
      return;
    }
    for (const auto& element : graph.Elements()) {
      Emit<kElement>({graph, element});
    }
  }
};

}  // namespace

SystemTable gPgPropgraphElement = SystemTableOf<PgPropgraphElement>();

}  // namespace sdb::pg
