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

#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/query_node/set_operation_type.hpp"

namespace duckdb {

class SetOperationNode : public QueryNode {
 public:
  static constexpr const QueryNodeType TYPE = QueryNodeType::SET_OPERATION_NODE;

 public:
  SetOperationNode() : QueryNode(QueryNodeType::SET_OPERATION_NODE) {}
  SetOperationNode(SetOperationType setop_type,
                   std::vector<std::unique_ptr<QueryNode>> children,
                   bool setop_all)
    : QueryNode(QueryNodeType::SET_OPERATION_NODE),
      setop_type(setop_type),
      setop_all(setop_all),
      children(std::move(children)) {}

  //! The type of set operation
  SetOperationType setop_type = SetOperationType::NONE;
  //! whether the ALL modifier was used or not
  bool setop_all = false;
  //! The children of the set operation
  std::vector<std::unique_ptr<QueryNode>> children;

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

 private:
  void VerifyChildren(const Deserializer& deserializer) const;
};

}  // namespace duckdb
