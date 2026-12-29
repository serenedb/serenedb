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

#include "server/parser/common_table_expression_info.hpp"

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/parser/statement/select.hpp"

namespace duckdb {

CommonTableExpressionInfo::~CommonTableExpressionInfo() = default;

std::unique_ptr<CommonTableExpressionInfo> CommonTableExpressionInfo::Copy()
  const {
  auto result = std::make_unique<CommonTableExpressionInfo>();
  result->aliases = aliases;
  if (query_node) {
    result->query_node = query_node->Copy();
  }
  for (auto& agg : payload_aggregates) {
    result->payload_aggregates.push_back(agg->Copy());
  }
  result->materialized = materialized;
  result->is_trigger_generated = is_trigger_generated;
  result->is_at_top_of_body = is_at_top_of_body;
  result->is_recursive = is_recursive;
  result->rows_of = rows_of;
  result->trigger = trigger;
  return result;
}

bool CommonTableExpressionInfo::Equals(
  const CommonTableExpressionInfo& other) const {
  return aliases == other.aliases && materialized == other.materialized &&
         ParsedExpression::NamedListEquals(payload_aggregates,
                                           other.payload_aggregates) &&
         query_node && query_node->Equals(other.query_node.get());
}

}  // namespace duckdb
