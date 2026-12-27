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

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/catalog/oid.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/reference.hpp"
#include "server/parser/tableref.hpp"

namespace duckdb {

enum class GraphElementPatternKind : uint8_t {
  VERTEX = 1,
  EDGE_LEFT = 2,
  EDGE_RIGHT = 3,
  EDGE_ANY = 4,
  NESTED_PATH = 5,
};

constexpr bool IsEdge(GraphElementPatternKind kind) noexcept {
  return kind == GraphElementPatternKind::EDGE_LEFT ||
         kind == GraphElementPatternKind::EDGE_RIGHT ||
         kind == GraphElementPatternKind::EDGE_ANY;
}

enum class GraphPathSearch : uint8_t {
  ALL = 0,
  ANY = 1,
  ANY_SHORTEST = 2,
  ALL_SHORTEST = 3,
  SHORTEST = 4,
  SHORTEST_GROUP = 5,
  ANY_CHEAPEST = 6,
};

enum class GraphPathMode : uint8_t {
  WALK = 0,
  TRAIL = 1,
  ACYCLIC = 2,
  SIMPLE = 3,
};

struct GraphPathPrefix {
  GraphPathSearch search = GraphPathSearch::ALL;
  GraphPathMode mode = GraphPathMode::WALK;
  idx_t count = 1;
};

struct GraphPatternQuantifier {
  optional_idx min_count;
  optional_idx max_count;
  bool questioned = false;
};

struct GraphElementPattern {
  bool IsEdge() const noexcept { return duckdb::IsEdge(kind); }
  bool IsQuantified() const noexcept { return min_count.IsValid(); }

  GraphElementPattern Copy() const;
  bool Equals(const GraphElementPattern& other) const;
  void Serialize(Serializer& serializer) const;
  static GraphElementPattern Deserialize(Deserializer& deserializer);

  GraphElementPatternKind kind = GraphElementPatternKind::VERTEX;
  bool questioned = false;
  Identifier variable;
  std::vector<Identifier> labels;
  std::unique_ptr<ParsedExpression> where_clause;
  std::unique_ptr<ParsedExpression> cost;
  optional_idx min_count;
  optional_idx max_count;
  std::vector<GraphElementPattern> path;
};

struct GraphPathPattern {
  GraphPathPattern Copy() const;
  bool Equals(const GraphPathPattern& other) const;
  void Serialize(Serializer& serializer) const;
  static GraphPathPattern Deserialize(Deserializer& deserializer);

  Identifier variable;
  GraphPathSearch search = GraphPathSearch::ALL;
  GraphPathMode mode = GraphPathMode::WALK;
  idx_t search_count = 1;
  std::vector<GraphElementPattern> elements;
};

class GraphTableRef final : public TableRef {
 public:
  static constexpr auto TYPE = TableReferenceType::GRAPH_TABLE;

  GraphTableRef() : TableRef{TYPE} {}

  std::string ToString() const final;
  bool Equals(const TableRef& other) const final;
  std::unique_ptr<TableRef> Copy() final;
  void Serialize(Serializer& serializer) const final;
  static std::unique_ptr<TableRef> Deserialize(Deserializer& deserializer);

  QualifiedName graph_name;
  std::vector<GraphPathPattern> path_patterns;
  std::unique_ptr<ParsedExpression> where_clause;
  std::vector<std::unique_ptr<ParsedExpression>> columns;
  Reference reference;
  std::vector<sdb::catalog::Oid> parts;
};

}  // namespace duckdb
