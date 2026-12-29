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

#include <absl/algorithm/container.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/catalog/oid.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/reference.hpp"
#include "server/parser/tableref.hpp"
#include "server/parser/tableref/table_function.hpp"

namespace duckdb {

class ColumnRefExpression;
class FunctionExpression;

constexpr std::string_view kIsLabeled = "__is_labeled";
constexpr std::string_view kIsSourceOf = "__is_source_of";
constexpr std::string_view kIsDestinationOf = "__is_destination_of";
constexpr std::string_view kPropertyExists = "property_exists";
constexpr std::string_view kGraphArgument = "graph";
constexpr std::string_view kVertexLabelsArgument = "vertex_labels";
constexpr std::string_view kEdgeLabelsArgument = "edge_labels";
constexpr std::string_view kWeightArgument = "weight";
constexpr std::string_view kResultArgument = "result";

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

enum class GraphMatchMode : uint8_t {
  REPEATABLE_ELEMENTS = 0,
  DIFFERENT_EDGES = 1,
};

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
  SIMPLE = 2,
  ACYCLIC = 3,
};

struct GraphPathPrefix {
  bool operator==(const GraphPathPrefix& other) const = default;

  std::string ToString() const;
  void Serialize(Serializer& serializer) const;
  static GraphPathPrefix Deserialize(Deserializer& deserializer);

  GraphPathSearch search = GraphPathSearch::ALL;
  GraphPathMode mode = GraphPathMode::WALK;
  idx_t count = 1;
};

struct GraphPatternQuantifier {
  optional_idx min_count;
  optional_idx max_count;
  bool questioned = false;
};

enum class GraphLabelExpressionKind : uint8_t {
  NAME = 1,
  WILDCARD = 2,
  NEGATION = 3,
  CONJUNCTION = 4,
  DISJUNCTION = 5,
};

struct GraphLabelExpression {
  bool operator==(const GraphLabelExpression& other) const = default;

  template<typename Visitor>
  void VisitNames(this auto& self, const Visitor& visitor) {
    if (self.kind == GraphLabelExpressionKind::NAME) {
      visitor(self.name);
    }
    for (auto& child : self.children) {
      child.VisitNames(visitor);
    }
  }

  template<typename HasLabel>
  bool Accepts(const HasLabel& has_label) const {
    const auto accepts = [&](const GraphLabelExpression& child) {
      return child.Accepts(has_label);
    };
    switch (kind) {
      case GraphLabelExpressionKind::NAME:
        return has_label(name);
      case GraphLabelExpressionKind::WILDCARD:
        return true;
      case GraphLabelExpressionKind::NEGATION:
        return !accepts(children.front());
      case GraphLabelExpressionKind::CONJUNCTION:
        return absl::c_all_of(children, accepts);
      case GraphLabelExpressionKind::DISJUNCTION:
        return absl::c_any_of(children, accepts);
    }
  }

  std::string ToString() const;
  void Serialize(Serializer& serializer) const;
  static GraphLabelExpression Deserialize(Deserializer& deserializer);

  GraphLabelExpressionKind kind = GraphLabelExpressionKind::NAME;
  Identifier name;
  std::vector<GraphLabelExpression> children;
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
  std::optional<GraphLabelExpression> labels;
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
  GraphPathPrefix prefix;
  std::vector<GraphElementPattern> elements;
};

enum class GraphRowKind : uint8_t {
  MATCH = 0,
  VERTEX = 1,
  STEP = 2,
};

struct GraphTableRows {
  bool operator==(const GraphTableRows& other) const = default;

  std::string ToString() const;
  void Serialize(Serializer& serializer) const;
  static GraphTableRows Deserialize(Deserializer& deserializer);

  GraphRowKind kind = GraphRowKind::MATCH;
  std::vector<Identifier> variables;
  std::vector<Identifier> paths;
};

class GraphTableRef final : public TableRef {
 public:
  static constexpr auto TYPE = TableReferenceType::GRAPH_TABLE;

  GraphTableRef() : TableRef{TYPE} {}

  static const ColumnRefExpression* FindGraphName(
    const FunctionExpression& call);
  static std::unique_ptr<GraphTableRef> OfCall(const TableFunctionRef& call);

  void SetSource(std::unique_ptr<ParsedExpression> source);
  bool IsCall() const noexcept { return path_patterns.empty(); }
  Identifier AliasOrDefault() const;

  std::string ToString() const final;
  bool Equals(const TableRef& other) const final;
  std::unique_ptr<TableRef> Copy() final;
  void Serialize(Serializer& serializer) const final;
  static std::unique_ptr<TableRef> Deserialize(Deserializer& deserializer);

  QualifiedName graph_name;
  std::vector<std::unique_ptr<ParsedExpression>> functions;
  GraphMatchMode match_mode = GraphMatchMode::REPEATABLE_ELEMENTS;
  std::vector<GraphPathPattern> path_patterns;
  GraphPathPrefix keep;
  std::unique_ptr<ParsedExpression> where_clause;
  GraphTableRows rows;
  std::vector<std::unique_ptr<ParsedExpression>> columns;
  Reference reference;
  std::vector<sdb::catalog::Oid> parts;
};

}  // namespace duckdb
