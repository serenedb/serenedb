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

#include "iresearch/planner/logical_operator_repeatability.hpp"

#include "iresearch/function/window_function.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/operator/logical_cte.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_lookup_join.hpp"
#include "iresearch/planner/operator/logical_sample.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool ExpressionIsRepeatable(std::unique_ptr<Expression>& expression) {
  if (expression->IsVolatile()) {
    return false;
  }
  bool repeatable = true;
  ExpressionIterator::VisitExpression<BoundAggregateExpression>(
    *expression, [&](const auto& aggregate) {
      repeatable = repeatable && aggregate.Function().GetStability() !=
                                   FunctionStability::VOLATILE;
    });
  ExpressionIterator::VisitExpression<BoundWindowExpression>(
    *expression, [&](const auto& window) {
      repeatable =
        repeatable &&
        (!window.AggregateFunction() ||
         window.AggregateFunction()->GetStability() !=
           FunctionStability::VOLATILE) &&
        (!window.WindowFunction() || window.WindowFunction()->GetStability() !=
                                       FunctionStability::VOLATILE);
    });
  return repeatable;
}

static bool SampleIsRepeatable(const optional_ptr<SampleOptions> sample) {
  return !sample || sample->repeatable;
}

static LogicalOperatorRepeatability ClassifyOperatorType(LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
    case LogicalOperatorType::LOGICAL_UNNEST:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_WINDOW:
    case LogicalOperatorType::LOGICAL_PIVOT:
    case LogicalOperatorType::LOGICAL_CHUNK_GET:
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
    case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
    case LogicalOperatorType::LOGICAL_CTE_REF:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
      return LogicalOperatorRepeatability::REPEATABLE;
    case LogicalOperatorType::LOGICAL_GET: {
      auto& get = downCast<LogicalGet>(op);
      if (!SampleIsRepeatable(get.extra_info.sample_options.get()) ||
          get.dynamic_filters) {
        return LogicalOperatorRepeatability::NON_REPEATABLE;
      }
      if (get.GetTable()) {
        return LogicalOperatorRepeatability::REPEATABLE;
      }
      if (!get.function.stability) {
        return LogicalOperatorRepeatability::UNKNOWN;
      }
      return *get.function.stability == FunctionStability::VOLATILE
               ? LogicalOperatorRepeatability::NON_REPEATABLE
               : LogicalOperatorRepeatability::REPEATABLE;
    }
    case LogicalOperatorType::LOGICAL_LOOKUP_JOIN:
      return ClassifyOperatorType(downCast<LogicalLookupJoin>(op).GetSource());
    case LogicalOperatorType::LOGICAL_SAMPLE: {
      auto& sample = downCast<LogicalSample>(op);
      return SampleIsRepeatable(sample.sample_options.get())
               ? LogicalOperatorRepeatability::REPEATABLE
               : LogicalOperatorRepeatability::NON_REPEATABLE;
    }
    default:
      return LogicalOperatorRepeatability::NON_REPEATABLE;
  }
}

LogicalOperatorRepeatability ClassifyLogicalOperatorRepeatability(
  LogicalOperator& op) {
  auto classification = ClassifyOperatorType(op);
  if (classification != LogicalOperatorRepeatability::REPEATABLE) {
    return classification;
  }
  bool expressions_repeatable = true;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* expression) {
      expressions_repeatable =
        expressions_repeatable && ExpressionIsRepeatable(*expression);
    });
  return expressions_repeatable ? LogicalOperatorRepeatability::REPEATABLE
                                : LogicalOperatorRepeatability::NON_REPEATABLE;
}

bool LogicalSubtreeIsRepeatable(LogicalOperator& op) {
  if (ClassifyLogicalOperatorRepeatability(op) !=
      LogicalOperatorRepeatability::REPEATABLE) {
    return false;
  }
  for (auto& child : op.children) {
    if (!LogicalSubtreeIsRepeatable(*child)) {
      return false;
    }
  }
  return true;
}

static void GatherLocalCTEInfo(
  const LogicalOperator& op,
  irs::containers::NodeHashSet<TableIndex>& definitions,
  irs::containers::NodeHashSet<TableIndex>& references) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
      definitions.insert(downCast<LogicalCTE>(op).table_index);
      break;
    case LogicalOperatorType::LOGICAL_CTE_REF:
      references.insert(downCast<LogicalCTERef>(op).cte_index);
      break;
    default:
      break;
  }
  for (const auto& child : op.children) {
    GatherLocalCTEInfo(*child, definitions, references);
  }
}

bool HasExternalCTEReferences(const LogicalOperator& op) {
  irs::containers::NodeHashSet<TableIndex> definitions;
  irs::containers::NodeHashSet<TableIndex> references;
  GatherLocalCTEInfo(op, definitions, references);
  for (const auto& cte_index : references) {
    if (!definitions.count(cte_index)) {
      return true;
    }
  }
  return false;
}

}  // namespace duckdb
