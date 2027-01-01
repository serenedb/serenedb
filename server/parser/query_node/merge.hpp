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

#include <map>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/query_node/merge_action_type.hpp"
#include "server/parser/query_node/returning.hpp"
#include "server/parser/tableref.hpp"

namespace duckdb {

class Serializer;
class Deserializer;
class MergeIntoAction;

//! MergeQueryNode represents a MERGE INTO statement
class MergeQueryNode : public QueryNode {
 public:
  static constexpr const QueryNodeType TYPE = QueryNodeType::MERGE_QUERY_NODE;

 public:
  MergeQueryNode();

  //! The table to merge into
  std::unique_ptr<TableRef> target;
  //! The source of the merge
  std::unique_ptr<TableRef> source;
  //! The join condition (ON clause) - or NULL if a USING column list is used
  std::unique_ptr<ParsedExpression> join_condition;
  //! The columns used in the USING clause (if join_condition is NULL)
  std::vector<Identifier> using_columns;
  //! The merge actions, grouped by their condition
  std::map<MergeActionCondition, std::vector<std::unique_ptr<MergeIntoAction>>>
    actions;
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

  static std::string_view ActionConditionToString(
    MergeActionCondition condition);
};

}  // namespace duckdb
