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
#include "server/parser/query_node/returning.hpp"
#include "server/parser/tableref.hpp"

namespace duckdb {

class Serializer;
class Deserializer;

//! DeleteQueryNode represents a DELETE DML statement as a QueryNode,
//! enabling serialization and use as a CTE body.
class DeleteQueryNode : public QueryNode {
 public:
  static constexpr const QueryNodeType TYPE = QueryNodeType::DELETE_QUERY_NODE;

 public:
  DeleteQueryNode() : QueryNode(QueryNodeType::DELETE_QUERY_NODE) {}

  //! The condition for the DELETE (WHERE clause)
  std::unique_ptr<ParsedExpression> condition;
  //! The table to delete from
  std::unique_ptr<TableRef> table;
  //! USING clauses
  std::vector<std::unique_ptr<TableRef>> using_clauses;
  //! keep track of optional returningList if statement contains a RETURNING
  //! keyword
  std::vector<std::unique_ptr<ParsedExpression>> returning_list;
  ReturningNames returning_names;

 public:
  std::string ToString() const override;
  bool Equals(const QueryNode& other) const override;
  std::unique_ptr<QueryNode> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<QueryNode> Deserialize(Deserializer& deserializer);
};

}  // namespace duckdb
