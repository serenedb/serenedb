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

#include "iresearch/parser/common_table_expression_info.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/parser/statement/select_statement.hpp"

namespace duckdb {

CommonTableExpressionInfo::~CommonTableExpressionInfo() = default;

std::unique_ptr<CommonTableExpressionInfo> CommonTableExpressionInfo::Copy()
  const {
  auto result = std::make_unique<CommonTableExpressionInfo>();
  result->aliases = aliases;
  if (query_node) {
    result->query_node = query_node->Copy();
  }
  for (auto& key : key_targets) {
    result->key_targets.push_back(key->Copy());
  }
  for (auto& agg : payload_aggregates) {
    result->payload_aggregates.push_back(agg->Copy());
  }
  result->materialized = materialized;
  result->is_trigger_generated = is_trigger_generated;
  result->is_at_top_of_body = is_at_top_of_body;
  result->rows_of = rows_of;
  result->trigger = trigger;
  return result;
}

bool CommonTableExpressionInfo::Equals(
  const CommonTableExpressionInfo& other) const {
  return aliases == other.aliases && materialized == other.materialized &&
         ParsedExpression::ListEquals(key_targets, other.key_targets) &&
         ParsedExpression::NamedListEquals(payload_aggregates,
                                           other.payload_aggregates) &&
         query_node && query_node->Equals(other.query_node.get());
}

}  // namespace duckdb
