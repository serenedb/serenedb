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

#include "server/parser/group_by_node.hpp"
#include "server/parser/info/sample_options.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/query_node/aggregate_handling.hpp"
#include "server/parser/tableref.hpp"
#include "server/parser/tableref/expression_list.hpp"

namespace duckdb {

//! SelectNode represents a standard SELECT statement
class SelectNode : public QueryNode {
 public:
  static constexpr const QueryNodeType TYPE = QueryNodeType::SELECT_NODE;

 public:
  SelectNode() : QueryNode(QueryNodeType::SELECT_NODE) {}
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
  AggregateHandling aggregate_handling{AggregateHandling::STANDARD_HANDLING};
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
  void FinishDeserialize(const Deserializer& deserializer);
};

}  // namespace duckdb
