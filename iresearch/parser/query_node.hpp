////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/exception.hpp"
#include "iresearch/common/insertion_order_preserving_map.hpp"
#include "iresearch/common/tree_delete.hpp"
#include "iresearch/parser/common_table_expression_info.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/result_modifier.hpp"

namespace duckdb {

class Deserializer;
class Serializer;

enum class QueryNodeType : uint8_t {
  SELECT_NODE = 1,
  SET_OPERATION_NODE = 2,
  BOUND_SUBQUERY_NODE = 3,
  RECURSIVE_CTE_NODE = 4,
  UPDATE_QUERY_NODE = 7,
  DELETE_QUERY_NODE = 8,
  INSERT_QUERY_NODE = 9,
  MERGE_QUERY_NODE = 10,
  COPY_QUERY_NODE = 11,
};

struct CommonTableExpressionInfo;

class CommonTableExpressionMap {
 public:
  InsertionOrderPreservingMap<std::unique_ptr<CommonTableExpressionInfo>,
                              Identifier>
    map;

 public:
  void PutFirst(CommonTableExpressionMap others);
  std::string ToString() const;

  void Serialize(Serializer& serializer) const;
  static CommonTableExpressionMap Deserialize(Deserializer& deserializer);
};

class QueryNode {
 public:
  explicit QueryNode(QueryNodeType type) : type(type) {}
  QueryNode(QueryNode&&) = default;
  virtual ~QueryNode() {}

  //! The type of the query node, either SetOperation or Select
  QueryNodeType type;
  //! The set of result modifiers associated with this query node
  std::vector<std::unique_ptr<ResultModifier>> modifiers;
  //! CTEs (used by SelectNode and SetOperationNode)
  CommonTableExpressionMap cte_map;

 public:
  //! Convert the query node to a string
  virtual std::string ToString() const = 0;

  virtual bool Equals(const QueryNode* other) const;

  //! Create a copy of this QueryNode
  virtual std::unique_ptr<QueryNode> Copy() const = 0;

  std::string WithResultModifiers(std::string text) const;
  static std::string SelectListToString(
    const std::vector<std::unique_ptr<ParsedExpression>>& select_list);

  virtual void Serialize(Serializer& serializer) const;
  static std::unique_ptr<QueryNode> Deserialize(Deserializer& deserializer);

 protected:
  //! Copy base QueryNode properties from another expression to this one,
  //! used in Copy method
  void CopyProperties(QueryNode& other) const;

 public:
  template<typename TARGET>
  TARGET& Cast() {
    if (type != TARGET::TYPE) {
      throw InternalException(
        "Failed to cast query node to type - query node type mismatch");
    }
    return reinterpret_cast<TARGET&>(*this);
  }

  template<typename TARGET>
  const TARGET& Cast() const {
    if (type != TARGET::TYPE) {
      throw InternalException(
        "Failed to cast query node to type - query node type mismatch");
    }
    return reinterpret_cast<const TARGET&>(*this);
  }
};

}  // namespace duckdb
