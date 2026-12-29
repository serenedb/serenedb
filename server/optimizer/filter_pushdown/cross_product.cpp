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

#include "server/planner/operator/cross_product.hpp"

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/in_clause_rewriter.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/filter.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownCrossProduct(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->children.size() > 1);
  FilterPushdown left_pushdown(optimizer, options);
  FilterPushdown right_pushdown(optimizer, options);
  std::vector<std::unique_ptr<Expression>> join_expressions;
  std::vector<std::unique_ptr<Expression>> deferred_filters;
  auto join_ref_type = JoinRefType::REGULAR;
  switch (op->type) {
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unsupported join type for cross product push down"));
  }
  irs::containers::FlatHashSet<TableIndex> left_bindings, right_bindings;
  if (!filters.empty()) {
    // check to see into which side we should push the filters
    // first get the LHS and RHS bindings
    LogicalJoin::GetTableReferences(*op->children[0], left_bindings);
    LogicalJoin::GetTableReferences(*op->children[1], right_bindings);
    // now check the set of filters
    for (auto& f : filters) {
      auto side =
        JoinSide::GetJoinSide(f->bindings, left_bindings, right_bindings);
      if (side == JoinSide::LEFT) {
        // bindings match left side: push into left
        left_pushdown.filters.push_back(std::move(f));
      } else if (side == JoinSide::RIGHT) {
        right_pushdown.filters.push_back(std::move(f));
      } else {
        D_ASSERT(side == JoinSide::BOTH || side == JoinSide::NONE);
        if (InClauseRewriter::HasRewritableInClause(*f->filter)) {
          deferred_filters.push_back(std::move(f->filter));
        } else {
          // bindings match both: turn into join condition
          join_expressions.push_back(std::move(f->filter));
        }
      }
    }
  }

  op->children[0] = left_pushdown.Rewrite(std::move(op->children[0]));
  op->children[1] = right_pushdown.Rewrite(std::move(op->children[1]));

  std::unique_ptr<LogicalOperator> result;
  if (!join_expressions.empty()) {
    // join conditions found: turn into inner join
    // extract join conditions
    std::vector<JoinCondition> conditions;
    const auto join_type = JoinType::INNER;
    LogicalComparisonJoin::ExtractJoinConditions(
      GetContext(), join_type, join_ref_type, op->children[0], op->children[1],
      left_bindings, right_bindings, join_expressions, conditions);
    // create the join from the join conditions
    result = LogicalComparisonJoin::CreateJoin(
      join_type, join_ref_type, std::move(op->children[0]),
      std::move(op->children[1]), std::move(conditions));

    if (op->has_estimated_cardinality) {
      // set the estimated cardinality of the new operator
      result->SetEstimatedCardinality(op->estimated_cardinality);
    }
  } else {
    // no join conditions found: keep as cross product
    D_ASSERT(op->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT);
    result = std::move(op);
  }
  if (deferred_filters.empty()) {
    return result;
  }
  auto filter = std::make_unique<LogicalFilter>();
  filter->expressions = std::move(deferred_filters);
  filter->children.push_back(std::move(result));
  if (filter->children[0]->has_estimated_cardinality) {
    filter->SetEstimatedCardinality(filter->children[0]->estimated_cardinality);
  }
  return std::move(filter);
}

}  // namespace duckdb
