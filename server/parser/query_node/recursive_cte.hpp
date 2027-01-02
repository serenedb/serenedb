////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/types/name/identifier.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"

namespace duckdb {

class RecursiveCTENode : public QueryNode {
 public:
  static constexpr const QueryNodeType TYPE = QueryNodeType::RECURSIVE_CTE_NODE;

 public:
  RecursiveCTENode() : QueryNode(QueryNodeType::RECURSIVE_CTE_NODE) {}

  Identifier ctename;
  bool union_all;
  //! The left side of the set operation
  std::unique_ptr<QueryNode> left;
  //! The right side of the set operation
  std::unique_ptr<QueryNode> right;
  //! Aliases of the recursive CTE node
  std::vector<Identifier> aliases;
  //! targets for key variants
  std::vector<std::unique_ptr<ParsedExpression>> key_targets;

 public:
  //! Convert the query node to a string
  std::string ToString() const override;

  bool Equals(const QueryNode& other) const override;
  //! Create a copy of this SelectNode
  std::unique_ptr<QueryNode> Copy() const override;

  //! Serializes a QueryNode to a stand-alone binary blob
  //! Deserializes a blob back into a QueryNode

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<QueryNode> Deserialize(Deserializer& source);
};

}  // namespace duckdb
