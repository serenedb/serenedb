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

#include <optional>
#include <ranges>
#include <span>
#include <vector>

#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/system/types.hpp"

using sdb::catalog::GraphElement;
using sdb::catalog::GraphEndpoint;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr SystemIndex kIndexes[] = {
  {kPgPropgraphElementSql["oid"], SystemLookup::Object},
  {kPgPropgraphElementSql["pgepgid"], SystemLookup::Object},
};

struct Endpoint {
  const GraphEndpoint& endpoint;
  const Object* vertex_table = nullptr;
};

struct ElementRow {
  const Object& graph;
  const GraphElement& element;
  const Object* table = nullptr;
  Endpoint source;
  Endpoint destination;
};

std::vector<int16_t> Attnums(const Object* relation,
                             std::span<const Oid> columns) {
  return relation ? std::ranges::to<std::vector>(AttnumsOf(*relation, columns))
                  : std::vector<int16_t>{};
}

std::vector<int16_t> Key(const ElementRow& row, const Endpoint& end) {
  return Attnums(row.table, end.endpoint.key);
}

std::vector<int16_t> Referenced(const Endpoint& end) {
  return Attnums(end.vertex_table, end.endpoint.references);
}

std::vector<int64_t> Operators(const ElementRow& row, const Endpoint& end) {
  const auto& endpoint = end.endpoint;
  std::vector<int64_t> operators;
  if (!row.table || !end.vertex_table) {
    return operators;
  }
  operators.reserve(endpoint.key.size());
  for (size_t i = 0; i < endpoint.key.size(); ++i) {
    const auto* own = ColumnTypeOf(*row.table, endpoint.key[i]);
    const auto* other = ColumnTypeOf(*end.vertex_table, endpoint.references[i]);
    operators.push_back(own && other ? KeyOperatorsOf(*other, *own).between
                                     : 0);
  }
  return operators;
}

template<typename Get>
auto EdgeOnly(const ElementRow& row, const Get& get)
  -> std::optional<decltype(get())> {
  return row.element.edge ? std::optional{get()} : std::nullopt;
}

class PgPropgraphElement final
  : public SystemTableScan<kPgPropgraphElementSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kPropertyGraphs,
    .indexes = kIndexes,
  }};

  static constexpr auto kElement = Shape<kSql, const ElementRow>(
    Col<"oid">([](const auto& row) { return row.element.oid; }),
    Col<"pgepgid">([](const auto& row) { return row.graph.header.oid; }),
    Col<"pgerelid">([](const auto& row) { return row.element.table; }),
    Col<"pgealias">(
      [](const auto& row) { return SystemStableText{row.element.alias}; }),
    Col<"pgekind">(
      [](const auto& row) { return row.element.edge ? 'e' : 'v'; }),
    Col<"pgesrcvertexid">([](const auto& row) {
      return row.element.edge ? row.element.source.element : Oid{0};
    }),
    Col<"pgedestvertexid">([](const auto& row) {
      return row.element.edge ? row.element.destination.element : Oid{0};
    }),
    Col<"pgekey">(
      [](const auto& row) { return Attnums(row.table, row.element.key); }),
    Col<"pgesrckey">([](const auto& row) {
      return EdgeOnly(row, [&] { return Key(row, row.source); });
    }),
    Col<"pgesrcref">([](const auto& row) {
      return EdgeOnly(row, [&] { return Referenced(row.source); });
    }),
    Col<"pgesrceqop">([](const auto& row) {
      return EdgeOnly(row, [&] { return Operators(row, row.source); });
    }),
    Col<"pgedestkey">([](const auto& row) {
      return EdgeOnly(row, [&] { return Key(row, row.destination); });
    }),
    Col<"pgedestref">([](const auto& row) {
      return EdgeOnly(row, [&] { return Referenced(row.destination); });
    }),
    Col<"pgedesteqop">([](const auto& row) {
      return EdgeOnly(row, [&] { return Operators(row, row.destination); });
    }));

  void Row(const Object& object,
           const catalog::PropertyGraphDefinition& graph) {
    if (!Allows<"pgepgid">(object.header.oid)) {
      return;
    }
    for (const auto& element : graph.elements) {
      Emit<kElement>({object, element, TableOf(element),
                      EndpointOf(graph, element, element.source),
                      EndpointOf(graph, element, element.destination)});
    }
  }

 private:
  const Object* TableOf(const GraphElement& element) const {
    return View().Find(element.table).get();
  }

  Endpoint EndpointOf(const catalog::PropertyGraphDefinition& graph,
                      const GraphElement& element,
                      const GraphEndpoint& endpoint) const {
    return {endpoint, element.edge ? TableOf(ElementOf(graph, endpoint.element))
                                   : nullptr};
  }
};

}  // namespace

constinit const SystemTable gPgPropgraphElement =
  SystemTableOf<PgPropgraphElement>();

}  // namespace sdb::pg
