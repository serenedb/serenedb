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
#include "server/parser/info/write.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/query_node/returning.hpp"
#include "server/parser/reference.hpp"

namespace duckdb {

class Serializer;
class Deserializer;
class OnConflictInfo;
class ExpressionListRef;
class SelectStatement;

//! InsertQueryNode represents an INSERT DML statement as a QueryNode,
//! enabling serialization and use as a CTE body.
class InsertQueryNode : public QueryNode {
 public:
  static constexpr const QueryNodeType TYPE = QueryNodeType::INSERT_QUERY_NODE;

 public:
  InsertQueryNode();

  //! The select statement to insert from
  std::unique_ptr<SelectStatement> select_statement;
  //! Column names to insert into
  std::vector<Identifier> columns;

  QualifiedName qualified_name;
  Identifier alias;
  Reference reference;
  SeenRelation seen;
  uint32_t node = 0;

  //! Whether or not this a DEFAULT VALUES
  bool default_values = false;

  //! INSERT BY POSITION or INSERT BY NAME
  InsertColumnOrder column_order;
  InsertOverriding overriding = InsertOverriding::NONE;
  //! keep track of optional returningList if statement contains a RETURNING
  //! keyword
  std::vector<std::unique_ptr<ParsedExpression>> returning_list;
  ReturningNames returning_names;
  std::unique_ptr<OnConflictInfo> on_conflict_info;

 public:
  std::string ToString() const override;
  bool Equals(const QueryNode& other) const override;
  std::unique_ptr<QueryNode> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<QueryNode> Deserialize(Deserializer& deserializer);

  //! If the INSERT statement is inserted DIRECTLY from a values list (i.e.
  //! INSERT INTO tbl VALUES (...)) this returns the expression list Otherwise,
  //! this returns NULL
  optional_ptr<ExpressionListRef> GetValuesList() const;
};

}  // namespace duckdb
