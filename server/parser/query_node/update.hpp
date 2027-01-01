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

#include "server/parser/info/write.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/query_node/returning.hpp"
#include "server/parser/tableref.hpp"

namespace duckdb {

class Serializer;
class Deserializer;

//! UpdateQueryNode represents an UPDATE DML statement as a QueryNode,
//! enabling serialization and use as a CTE body.
class UpdateQueryNode : public QueryNode {
 public:
  static constexpr const QueryNodeType TYPE = QueryNodeType::UPDATE_QUERY_NODE;

 public:
  UpdateQueryNode() : QueryNode(QueryNodeType::UPDATE_QUERY_NODE) {}

  //! The table to update
  std::unique_ptr<TableRef> table;
  //! Optional FROM clause
  std::unique_ptr<TableRef> from_table;
  //! keep track of optional returningList if statement contains a RETURNING
  //! keyword
  std::vector<std::unique_ptr<ParsedExpression>> returning_list;
  ReturningNames returning_names;
  //! The SET clause
  std::unique_ptr<UpdateSetInfo> set_info;

 public:
  std::string ToString() const override;
  bool Equals(const QueryNode& other) const override;
  std::unique_ptr<QueryNode> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<QueryNode> Deserialize(Deserializer& deserializer);
};

}  // namespace duckdb
