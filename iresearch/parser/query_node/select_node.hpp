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

#include "iresearch/common/enums/aggregate_handling.hpp"
#include "iresearch/parser/group_by_node.hpp"
#include "iresearch/parser/parsed_data/sample_options.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/tableref.hpp"
#include "iresearch/parser/tableref/expressionlistref.hpp"

namespace duckdb {

//! SelectNode represents a standard SELECT statement
class SelectNode : public QueryNode {
 public:
  static constexpr const QueryNodeType TYPE = QueryNodeType::SELECT_NODE;

 public:
  SelectNode();
  static std::unique_ptr<SelectNode> Of(std::unique_ptr<ParsedExpression> item,
                                        std::unique_ptr<TableRef> from);
  static std::unique_ptr<SelectNode> AllOf(std::unique_ptr<TableRef> from);

  optional_ptr<ExpressionListRef> GetValuesList() const;

  //! The projection list
  std::vector<std::unique_ptr<ParsedExpression>> select_list;
  //! The FROM clause
  std::unique_ptr<TableRef> from_table;
  //! The WHERE clause
  std::unique_ptr<ParsedExpression> where_clause;
  //! list of groups
  GroupByNode groups;
  //! HAVING clause
  std::unique_ptr<ParsedExpression> having;
  //! QUALIFY clause
  std::unique_ptr<ParsedExpression> qualify;
  //! Aggregate handling during binding
  AggregateHandling aggregate_handling;
  //! The SAMPLE clause
  std::unique_ptr<SampleOptions> sample;

 public:
  //! Convert the query node to a string
  std::string ToString() const override;

  bool Equals(const QueryNode* other) const override;

  //! Create a copy of this SelectNode
  std::unique_ptr<QueryNode> Copy() const override;

  //! Serializes a QueryNode to a stand-alone binary blob

  //! Deserializes a blob back into a QueryNode

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<QueryNode> Deserialize(Deserializer& deserializer);

 private:
  void VerifyGroups(const Deserializer& deserializer) const;
};

}  // namespace duckdb
