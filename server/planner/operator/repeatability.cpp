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

#include "server/planner/operator/repeatability.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <string_view>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/window_function.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/cte.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/lookup_join.hpp"
#include "server/planner/operator/sample.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

static bool ExpressionIsRepeatable(const Expression& expression) {
  if (expression.IsVolatile()) {
    return false;
  }
  return ExpressionIterator::AllExpression<BoundAggregateExpression>(
           expression,
           [](const auto& aggregate) {
             return aggregate.Function().GetStability() !=
                    FunctionStability::VOLATILE;
           }) &&
         ExpressionIterator::AllExpression<BoundWindowExpression>(
           expression, [](const auto& window) {
             return (!window.AggregateFunction() ||
                     window.AggregateFunction()->GetStability() !=
                       FunctionStability::VOLATILE) &&
                    (!window.WindowFunction() ||
                     window.WindowFunction()->GetStability() !=
                       FunctionStability::VOLATILE);
           });
}

static bool SampleIsRepeatable(const optional_ptr<SampleOptions> sample) {
  return !sample || sample->repeatable;
}

static LogicalOperatorRepeatability ClassifyOperatorType(
  const LogicalOperator& op) {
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
    case LogicalOperatorType::LOGICAL_SPATIAL_JOIN:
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
  const LogicalOperator& op) {
  auto classification = ClassifyOperatorType(op);
  if (classification != LogicalOperatorRepeatability::REPEATABLE) {
    return classification;
  }
  return LogicalOperatorVisitor::AllExpressions(op, ExpressionIsRepeatable)
           ? LogicalOperatorRepeatability::REPEATABLE
           : LogicalOperatorRepeatability::NON_REPEATABLE;
}

bool LogicalSubtreeIsRepeatable(const LogicalOperator& op) {
  return LogicalOperatorVisitor::AllOperators(
    op, [](const LogicalOperator& op) {
      return ClassifyLogicalOperatorRepeatability(op) ==
             LogicalOperatorRepeatability::REPEATABLE;
    });
}

static bool CanThrowByItself(const BoundAggregateExpression& aggregate) {
  static constexpr std::array<std::string_view, 10> NEVER_THROW = {
    "any_value", "bool_and", "bool_or", "count", "count_star",
    "first",     "last",     "max",     "min",   "sum_no_overflow"};
  const auto name = aggregate.Function().GetPrimaryName();
  if (aggregate.GetChildren().size() < 2 &&
      absl::c_linear_search(NEVER_THROW, name)) {
    return false;
  }
  if ((name != "sum" && name != "avg") || aggregate.GetChildren().size() != 1) {
    return true;
  }
  const auto& type = aggregate.GetChildren()[0]->GetReturnType();
  const bool is_decimal_average =
    name == "avg" && type.id() == LogicalTypeId::DECIMAL;
  return is_decimal_average || !TypeIsNumeric(type.InternalType()) ||
         GetTypeIdSize(type.InternalType()) > sizeof(int64_t);
}

static bool ScanFilterCanThrow(const LogicalGet& get) {
  const auto can_throw = [](const TableFilter& filter) {
    return downCast<ExpressionFilter>(filter).expr->CanThrow();
  };
  for (const auto& entry : get.table_filters) {
    if (can_throw(entry.Filter())) {
      return true;
    }
  }
  return absl::c_any_of(get.table_filters.GetMultiColumnFilters(),
                        [&](const auto& filter) { return can_throw(*filter); });
}

bool HasOwnThrowingExpressions(const LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_GET &&
      ScanFilterCanThrow(downCast<LogicalGet>(op))) {
    return true;
  }
  return LogicalOperatorVisitor::AnyExpression(
    op, [](const Expression& expression) {
      return expression.CanThrow() ||
             (expression.GetExpressionClass() ==
                ExpressionClass::BOUND_AGGREGATE &&
              CanThrowByItself(downCast<BoundAggregateExpression>(expression)));
    });
}

bool HasThrowingExpressions(const LogicalOperator& op) {
  return LogicalOperatorVisitor::AnyOperator(op, HasOwnThrowingExpressions);
}

static void GatherLocalCTEInfo(
  const LogicalOperator& plan,
  irs::containers::FlatHashSet<TableIndex>& definitions,
  irs::containers::FlatHashSet<TableIndex>& references) {
  LogicalOperatorVisitor::EnumerateOperators(
    plan, [&](const LogicalOperator& op) {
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
    });
}

bool HasExternalCTEReferences(const LogicalOperator& op) {
  irs::containers::FlatHashSet<TableIndex> definitions;
  irs::containers::FlatHashSet<TableIndex> references;
  GatherLocalCTEInfo(op, definitions, references);
  for (const auto& cte_index : references) {
    if (!definitions.count(cte_index)) {
      return true;
    }
  }
  return false;
}

}  // namespace duckdb
