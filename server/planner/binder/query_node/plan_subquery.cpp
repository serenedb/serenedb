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

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <iterator>
#include <optional>

#include "iresearch/runtime/client_config.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/indexes.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/comparison/row_comparison.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/function/search/search.hpp"
#include "server/optimizer/expression_heuristics.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/subquery.hpp"
#include "server/planner/expression/subquery_value.hpp"
#include "server/planner/expression/unnest.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/expression_binder/lateral.hpp"
#include "server/planner/expression_nullability.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/cte.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/dependent_join.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/join_side.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/type.hpp"
#include "server/planner/operator/unnest.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/operator/window.hpp"
#include "server/planner/query_node/select.hpp"
#include "server/planner/subquery/flatten_dependent_join.hpp"
#include "server/planner/subquery/has_volatile_expressions.hpp"
#include "server/planner/subquery/recursive_dependent_join_planner.hpp"
#include "server/planner/unique_keys.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

using Expressions = std::vector<std::unique_ptr<Expression>>;

std::unique_ptr<Expression> Constant(Value value) {
  return std::make_unique<BoundConstantExpression>(std::move(value));
}

bool HoldsUnion(const std::vector<LogicalType>& types) {
  return absl::c_any_of(types, [](const LogicalType& type) {
    return type.id() == LogicalTypeId::UNION;
  });
}

struct ComparedValues {
  Expressions outer;
  Expressions inner;
};

//! What `x op ANY (subquery)` compares: the fields of a written row with the
//! columns, or both as one value
ComparedValues ValuesToCompare(Binder& binder,
                               const BoundSubqueryExpression& expr,
                               LogicalOperator& plan, bool as_one_value) {
  const auto columns = plan.GetColumnBindings();
  const auto& types = expr.GetChildTypes();
  const auto& targets = expr.GetChildTargets();
  ComparedValues values;
  for (const auto& child : expr.GetChildren()) {
    values.outer.push_back(child->Copy());
  }
  for (idx_t i = 0; i < types.size(); i++) {
    values.inner.push_back(BoundCastExpression::AddCastToType(
      binder, std::make_unique<BoundColumnRefExpression>(types[i], columns[i]),
      targets[i]));
  }
  if (as_one_value) {
    for (auto* side : {&values.outer, &values.inner}) {
      if (side->size() > 1) {
        auto row = BindBuiltinScalarFunction(binder.context, RowFun::Name,
                                             std::move(*side));
        side->clear();
        side->push_back(std::move(row));
      }
    }
  }
  const auto collations =
    ExpressionBinder::ComparisonCollationType(expr.ComparisonType());
  for (idx_t i = 0; i < values.outer.size(); i++) {
    for (auto* value : {&values.outer[i], &values.inner[i]}) {
      const auto type = as_one_value ? (*value)->GetReturnType() : targets[i];
      ExpressionBinder::PushCollation(binder.context, *value, type, collations);
    }
  }
  return values;
}

bool IsVolatileRow(const BoundSubqueryExpression& expr) {
  return absl::c_any_of(expr.GetChildren(),
                        [](const auto& field) { return field->IsVolatile(); });
}

bool ComparesAsOneValue(const BoundSubqueryExpression& expr) {
  const auto comparison = expr.ComparisonType();
  const auto count = expr.GetChildTypes().size();
  return expr.GetChildren().size() != count ||
         (count > 1 && comparison != ExpressionType::COMPARE_EQUAL &&
          !ComparisonAcceptsNulls(comparison));
}

class SubqueryAggregates {
 public:
  explicit SubqueryAggregates(Binder& binder)
    : _binder(binder), _index(binder.GenerateTableIndex()) {}

  std::unique_ptr<Expression> Add(
    std::string_view function, std::unique_ptr<Expression> argument = nullptr) {
    Expressions arguments;
    if (argument) {
      arguments.push_back(std::move(argument));
    }
    _aggregates.push_back(
      BindBuiltinAggregate(_binder.context, function, std::move(arguments)));
    return std::make_unique<BoundColumnRefExpression>(
      _aggregates.back()->GetReturnType(),
      ColumnBinding(_index, ProjectionIndex(_aggregates.size() - 1)));
  }

  void PlaceAbove(std::unique_ptr<LogicalOperator>& plan) && {
    auto aggregate = std::make_unique<LogicalAggregate>(
      _binder.GenerateTableIndex(), _index, std::move(_aggregates));
    aggregate->AddChild(std::move(plan));
    plan = std::move(aggregate);
  }

 private:
  Binder& _binder;
  const TableIndex _index;
  Expressions _aggregates;
};

std::unique_ptr<Expression> Compare(ExpressionType comparison,
                                    const Expression& left,
                                    std::unique_ptr<Expression> right) {
  return BoundComparisonExpression::Create(comparison, left.Copy(),
                                           std::move(right));
}

std::unique_ptr<Expression> When(std::unique_ptr<Expression> condition,
                                 std::unique_ptr<Expression> value,
                                 std::unique_ptr<Expression> otherwise) {
  return std::make_unique<BoundCaseExpression>(
    std::move(condition), std::move(value), std::move(otherwise));
}

//! ANY is the OR of its comparisons, false over no rows
std::unique_ptr<Expression> AnswerOfAny(const Expression& row_count,
                                        std::unique_ptr<Expression> is_true,
                                        std::unique_ptr<Expression> has_null,
                                        std::unique_ptr<Expression> if_null) {
  auto with_null =
    When(is_true->Copy(), Constant(Value::BOOLEAN(true)), std::move(if_null));
  return When(
    Compare(ExpressionType::COMPARE_GREATERTHAN, row_count,
            Constant(Value::BIGINT(0))),
    When(std::move(has_null), std::move(with_null), std::move(is_true)),
    Constant(Value::BOOLEAN(false)));
}

bool ComparesWithExtremes(const BoundSubqueryExpression& expr) {
  const auto& types = expr.GetChildTargets();
  const bool is_row = types.size() > 1;
  const auto comparison = expr.ComparisonType();
  // A condition that reads nothing of the outer row runs once for all rows
  if (IsVolatileRow(expr) && !expr.IsCorrelated() &&
      expr.GetNullAnswer() != NullAnswer::Kept) {
    return false;
  }
  return expr.GetChildren().size() == types.size() &&
         (IsOrderingComparison(comparison) ||
          (is_row && comparison == ExpressionType::COMPARE_NOTEQUAL)) &&
         !((is_row || !expr.IsCorrelated()) && HoldsUnion(types));
}

//! Aggregates of a subquery that answer `x op ANY (subquery)` for every op but
//! =: some row differs from a row, is smaller or is greater exactly when the
//! smallest or the greatest one is
class Extremes {
 public:
  Extremes(Binder& binder, const BoundSubqueryExpression& expr,
           LogicalOperator& plan)
    : _context(binder.context),
      _comparison(expr.ComparisonType()),
      _values(ValuesToCompare(binder, expr, plan, false)),
      _aggregates(binder) {}

  //! Whether a comparison is true. Where none is, this can be false or NULL
  std::unique_ptr<Expression> AnyIsTrue() {
    std::unique_ptr<Expression> answer;
    if (_comparison == ExpressionType::COMPARE_NOTEQUAL) {
      for (idx_t i = 0; i < _values.outer.size(); i++) {
        answer = BoundConjunctionExpression::Combine(
          ExpressionType::CONJUNCTION_OR, std::move(answer),
          std::make_unique<BoundOperatorExpression>(
            ExpressionType::OPERATOR_NOT, IsOnlyValue(i)));
      }
      return answer;
    }
    return CompareWithExtreme(_comparison, false);
  }

  //! Whether all comparisons are false. Where one isn't, this can be false or
  //! NULL
  std::unique_ptr<Expression> AllAreFalse(const Expression& row_count) {
    std::unique_ptr<Expression> answer;
    if (_comparison == ExpressionType::COMPARE_NOTEQUAL) {
      for (idx_t i = 0; i < _values.outer.size(); i++) {
        answer = BoundConjunctionExpression::Combine(
          ExpressionType::CONJUNCTION_AND, std::move(answer), IsOnlyValue(i));
      }
    } else {
      answer =
        CompareWithExtreme(NegateComparisonExpression(_comparison), true);
      if (IsRow()) {
        return answer;
      }
    }
    return BoundConjunctionExpression::Combine(
      ExpressionType::CONJUNCTION_AND, std::move(answer),
      CompareCounts(ExpressionType::COMPARE_EQUAL,
                    ExpressionType::CONJUNCTION_AND, row_count));
  }

  //! What the rows with a NULL say where no comparison is true
  std::unique_ptr<Expression> AnyOfNulls() {
    return IsRow() && _comparison != ExpressionType::COMPARE_NOTEQUAL
             ? CompareWithExtreme(_comparison, true)
             : Constant(Value(LogicalType::BOOLEAN));
  }

  std::unique_ptr<Expression> HasNull(const Expression& row_count) {
    return CompareCounts(ExpressionType::COMPARE_GREATERTHAN,
                         ExpressionType::CONJUNCTION_OR, row_count);
  }

  std::unique_ptr<Expression> RowCount() {
    return _aggregates.Add(CountStarFun::Name);
  }

  void PlaceAbove(std::unique_ptr<LogicalOperator>& plan) && {
    std::move(_aggregates).PlaceAbove(plan);
  }

 private:
  bool IsRow() const { return _values.outer.size() > 1; }

  std::unique_ptr<Expression> IsOnlyValue(idx_t i) {
    const auto& column = *_values.inner[i];
    return BoundBetweenExpression::Create(
      _values.outer[i]->Copy(), _aggregates.Add(MaxFun::Name, column.Copy()),
      _aggregates.Add(MinFun::Name, column.Copy()), true, true);
  }

  std::unique_ptr<Expression> CompareCounts(ExpressionType comparison,
                                            ExpressionType conjunction,
                                            const Expression& row_count) {
    std::unique_ptr<Expression> answer;
    for (const auto& column : _values.inner) {
      answer = BoundConjunctionExpression::Combine(
        conjunction, std::move(answer),
        Compare(comparison, row_count,
                _aggregates.Add(CountFun::Name, column->Copy())));
    }
    return answer;
  }

  //! With the smallest or the greatest row, the one that makes `_comparison`
  //! true if any does. Where NULL wins against all values, it is the one that
  //! makes it false only if all do
  std::unique_ptr<Expression> CompareWithExtreme(ExpressionType comparison,
                                                 bool null_wins) {
    const bool is_max =
      _comparison == ExpressionType::COMPARE_LESSTHAN ||
      _comparison == ExpressionType::COMPARE_LESSTHANOREQUALTO;
    const std::string_view function = is_max ? MaxFun::Name : MinFun::Name;
    if (!IsRow()) {
      return Compare(comparison, *_values.outer[0],
                     _aggregates.Add(function, _values.inner[0]->Copy()));
    }
    const bool nulls_first = is_max != null_wins;
    Expressions entries;
    for (const auto& column : _values.inner) {
      if (nulls_first) {
        entries.push_back(std::make_unique<BoundOperatorExpression>(
          ExpressionType::OPERATOR_IS_NOT_NULL, column->Copy()));
      }
      entries.push_back(column->Copy());
    }
    const auto row = _aggregates.Add(
      function,
      BindBuiltinScalarFunction(_context, RowFun::Name, std::move(entries)));
    Expressions fields;
    Expressions columns;
    for (idx_t i = 0; i < _values.outer.size(); i++) {
      fields.push_back(_values.outer[i]->Copy());
      Expressions position;
      position.push_back(row->Copy());
      position.push_back(
        Constant(Value::BIGINT(nulls_first ? 2 * i + 2 : i + 1)));
      columns.push_back(BindBuiltinScalarExpression(
        _context, StructExtractFun::Name, std::move(position)));
    }
    return RowComparison::Create(comparison, std::move(fields),
                                 std::move(columns));
  }

  ClientContext& _context;
  const ExpressionType _comparison;
  const ComparedValues _values;
  SubqueryAggregates _aggregates;
};

std::unique_ptr<Expression> PlanAgainstExtremes(
  Binder& binder, const BoundSubqueryExpression& expr,
  std::unique_ptr<LogicalOperator>& plan) {
  Extremes extremes(binder, expr, *plan);
  auto answer = [&] -> std::unique_ptr<Expression> {
    if (expr.GetNullAnswer() == NullAnswer::ReadAsFalse) {
      return extremes.AnyIsTrue();
    }
    const auto row_count = extremes.RowCount();
    if (expr.GetNullAnswer() == NullAnswer::ReadAsTrue) {
      auto has_no_rows =
        Compare(ExpressionType::COMPARE_DISTINCT_FROM,
                *Compare(ExpressionType::COMPARE_GREATERTHAN, *row_count,
                         Constant(Value::BIGINT(0))),
                Constant(Value::BOOLEAN(true)));
      return std::make_unique<BoundOperatorExpression>(
        ExpressionType::OPERATOR_NOT,
        BoundConjunctionExpression::Combine(ExpressionType::CONJUNCTION_OR,
                                            extremes.AllAreFalse(*row_count),
                                            std::move(has_no_rows)));
    }
    return AnswerOfAny(
      *row_count, extremes.AnyIsTrue(), extremes.HasNull(*row_count),
      IsVolatileRow(expr) ? Constant(Value(LogicalType::BOOLEAN))
                          : extremes.AnyOfNulls());
  }();
  std::move(extremes).PlaceAbove(plan);
  return answer;
}

}  // namespace

static bool IsMultiColumnTuple(const LogicalType& type) {
  return type.id() == LogicalTypeId::TUPLE &&
         StructType::GetChildCount(type) > 1;
}

static bool IsMultiColumnComparison(const BoundSubqueryExpression& expr) {
  if (expr.GetChildren().size() > 1 || expr.GetChildTypes().size() > 1) {
    return true;
  }
  for (auto& child : expr.GetChildren()) {
    if (IsMultiColumnTuple(child->GetReturnType())) {
      return true;
    }
  }
  for (auto& child_type : expr.GetChildTypes()) {
    if (IsMultiColumnTuple(child_type)) {
      return true;
    }
  }
  return false;
}

static std::unique_ptr<Expression> CheckSingleRow(
  ClientContext& context, std::unique_ptr<Expression> row_count,
  std::unique_ptr<Expression> value) {
  auto several_rows = BoundComparisonExpression::Create(
    ExpressionType::COMPARE_GREATERTHAN, std::move(row_count),
    std::make_unique<BoundConstantExpression>(Value::BIGINT(1)));
  std::vector<std::unique_ptr<Expression>> message;
  message.push_back(std::make_unique<BoundConstantExpression>(
    Value("More than one row returned by a subquery used as an expression - "
          "scalar subqueries can only "
          "return a single row.")));
  auto error =
    BindBuiltinScalarFunction(context, ErrorFun::Name, std::move(message));
  ErrorFun::SetErrcode(downCast<BoundFunctionExpression>(*error),
                       ERRCODE_CARDINALITY_VIOLATION);
  error->SetReturnType(value->GetReturnType());
  return std::make_unique<BoundCaseExpression>(
    std::move(several_rows), std::move(error), std::move(value));
}

static void ForgetVolatileValues(LogicalOperator& plan) {
  if (plan.type != LogicalOperatorType::LOGICAL_PROJECTION) {
    return;
  }
  for (auto& expr : plan.expressions) {
    if (expr->IsVolatile()) {
      expr =
        std::make_unique<BoundConstantExpression>(Value(expr->GetReturnType()));
    }
  }
}

static bool HasRowsIfItsChildHas(const LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      return true;
    case LogicalOperatorType::LOGICAL_LIMIT: {
      const auto& limit = downCast<LogicalLimit>(op);
      return limit.offset_val.Type() == LimitNodeType::UNSET &&
             limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE &&
             limit.limit_val.GetConstantValue() > 0;
    }
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      const auto& aggregate = downCast<LogicalAggregate>(op);
      return !aggregate.groups.empty() && aggregate.grouping_sets.size() <= 1 &&
             (aggregate.expressions.empty() || aggregate.removes_duplicates);
    }
    default:
      return false;
  }
}

static void KeepOnlyRows(std::unique_ptr<LogicalOperator>& plan) {
  auto* rows = &plan;
  while (HasRowsIfItsChildHas(**rows)) {
    const auto type = (*rows)->type;
    rows = &(*rows)->children[0];
    if (type != LogicalOperatorType::LOGICAL_PROJECTION) {
      plan = std::move(*rows);
      rows = &plan;
    }
  }
  ForgetVolatileValues(*plan);
}

static std::unique_ptr<Expression> PlanUncorrelatedSubquery(
  Binder& binder, BoundSubqueryExpression& expr,
  std::unique_ptr<LogicalOperator>& root,
  std::unique_ptr<LogicalOperator> plan) {
  D_ASSERT(!expr.IsCorrelated());
  switch (expr.GetSubqueryType()) {
    case SubqueryType::EXISTS: {
      // uncorrelated EXISTS
      // we only care about existence, hence we push a LIMIT 1 operator
      auto limit = std::make_unique<LogicalLimit>(
        BoundLimitNode::ConstantValue(1), BoundLimitNode());
      limit->AddChild(std::move(plan));
      plan = std::move(limit);

      // now we push a COUNT(*) aggregate onto the limit, this will be either 0
      // or 1 (EXISTS or NOT EXISTS)
      auto count_star_fun =
        GetBuiltinAggregateFunction(binder.context, CountStarFun::Name, {});

      FunctionBinder function_binder(binder);
      auto count_star = function_binder.BindAggregateFunction(
        std::move(count_star_fun), {}, nullptr, AggregateType::NON_DISTINCT);
      auto idx_type = count_star->GetReturnType();
      std::vector<std::unique_ptr<Expression>> aggregate_list;
      aggregate_list.push_back(std::move(count_star));
      auto aggregate_index = binder.GenerateTableIndex();
      auto aggregate = std::make_unique<LogicalAggregate>(
        binder.GenerateTableIndex(), aggregate_index,
        std::move(aggregate_list));
      aggregate->AddChild(std::move(plan));
      plan = std::move(aggregate);

      // now we push a projection with a comparison to 1
      auto left_child = std::make_unique<BoundColumnRefExpression>(
        idx_type, ColumnBinding(aggregate_index, ProjectionIndex(0)));
      auto right_child =
        std::make_unique<BoundConstantExpression>(Value::Numeric(idx_type, 1));
      auto comparison = BoundComparisonExpression::Create(
        ExpressionType::COMPARE_EQUAL, std::move(left_child),
        std::move(right_child));

      std::vector<std::unique_ptr<Expression>> projection_list;
      projection_list.push_back(std::move(comparison));
      auto projection_index = binder.GenerateTableIndex();
      auto projection = std::make_unique<LogicalProjection>(
        projection_index, std::move(projection_list));
      projection->AddChild(std::move(plan));
      plan = std::move(projection);

      // we add it to the main query by adding a cross product
      // FIXME: should use something else besides cross product as we always add
      // only one scalar constant
      root = LogicalCrossProduct::Create(std::move(root), std::move(plan));

      // we replace the original subquery with a ColumnRefExpression referring
      // to the result of the projection (either TRUE or FALSE)
      return std::make_unique<BoundColumnRefExpression>(
        Identifier(expr.GetName()), LogicalType::BOOLEAN,
        ColumnBinding(projection_index, ProjectionIndex(0)));
    }
    case SubqueryType::SCALAR: {
      // uncorrelated scalar, we want to return the first entry
      // figure out the table index of the bound table of the entry which we
      // want to return
      auto bindings = plan->GetColumnBindings();
      D_ASSERT(bindings.size() == 1);
      if (expr.GetReturnType().id() != LogicalTypeId::SQLNULL &&
          plan->ReturnsOneRow()) {
        auto result = std::make_unique<BoundColumnRefExpression>(
          expr.GetName(), expr.GetReturnType(), bindings[0]);
        root = LogicalCrossProduct::Create(std::move(root), std::move(plan));
        return std::move(result);
      }
      auto table_idx = bindings[0].table_index;

      // we push an aggregate that returns the FIRST element
      std::vector<std::unique_ptr<Expression>> expressions;
      auto bound = std::make_unique<BoundColumnRefExpression>(
        expr.GetReturnType(), ColumnBinding(table_idx, ProjectionIndex(0)));
      std::vector<std::unique_ptr<Expression>> first_children;
      first_children.push_back(std::move(bound));

      FunctionBinder function_binder(binder);
      auto first_fun = GetBuiltinAggregateFunction(
        binder.context, FirstFun::Name, {expr.GetReturnType()});
      auto first_agg = function_binder.BindAggregateFunction(
        std::move(first_fun), std::move(first_children), nullptr,
        AggregateType::NON_DISTINCT);

      expressions.push_back(std::move(first_agg));
      std::vector<std::unique_ptr<Expression>> count_children;
      auto count_agg = function_binder.BindAggregateFunction(
        GetBuiltinAggregateFunction(binder.context, CountStarFun::Name, {}),
        std::move(count_children), nullptr, AggregateType::NON_DISTINCT);
      expressions.push_back(std::move(count_agg));
      auto aggr_index = binder.GenerateTableIndex();

      auto aggr = std::make_unique<LogicalAggregate>(
        binder.GenerateTableIndex(), aggr_index, std::move(expressions));
      aggr->AddChild(std::move(plan));
      plan = std::move(aggr);

      // CASE WHEN count > 1 THEN error('Scalar subquery can only return a
      // single row') ELSE first_agg END
      auto proj_index = binder.GenerateTableIndex();

      auto first_ref = std::make_unique<BoundColumnRefExpression>(
        plan->expressions[0]->GetReturnType(),
        ColumnBinding(aggr_index, ProjectionIndex(0)));
      auto count_ref = std::make_unique<BoundColumnRefExpression>(
        plan->expressions[1]->GetReturnType(),
        ColumnBinding(aggr_index, ProjectionIndex(1)));

      std::vector<std::unique_ptr<Expression>> proj_expressions;
      proj_expressions.push_back(CheckSingleRow(
        binder.context, std::move(count_ref), std::move(first_ref)));

      auto proj = std::make_unique<LogicalProjection>(
        proj_index, std::move(proj_expressions));
      proj->AddChild(std::move(plan));
      plan = std::move(proj);

      aggr_index = proj_index;

      // in the uncorrelated case, we add the value to the main query through a
      // cross product
      // FIXME: should use something else besides cross product as we always add
      // only one scalar constant and cross product is not optimized for this.
      D_ASSERT(root);
      root = LogicalCrossProduct::Create(std::move(root), std::move(plan));

      // we replace the original subquery with a BoundColumnRefExpression
      // referring to the first result of the aggregation
      return std::make_unique<BoundColumnRefExpression>(
        Identifier(expr.GetName()), expr.GetReturnType(),
        ColumnBinding(aggr_index, ProjectionIndex(0)));
    }
    default: {
      D_ASSERT(expr.GetSubqueryType() == SubqueryType::ANY);
      if (ComparesWithExtremes(expr)) {
        auto result = PlanAgainstExtremes(binder, expr, plan);
        root = LogicalCrossProduct::Create(std::move(root), std::move(plan));
        return result;
      }

      // we generate a MARK join that results in either (TRUE, FALSE or NULL)
      // subquery has NULL values -> result is (TRUE or NULL)
      // subquery has no NULL values -> result is (TRUE, FALSE or NULL [if input
      // is NULL])
      auto values =
        ValuesToCompare(binder, expr, *plan, ComparesAsOneValue(expr));
      auto mark_index = binder.GenerateTableIndex();
      auto join = std::make_unique<LogicalComparisonJoin>(JoinType::MARK);
      join->mark_index = mark_index;
      join->AddChild(std::move(root));
      join->AddChild(std::move(plan));
      for (idx_t i = 0; i < values.outer.size(); i++) {
        join->conditions.emplace_back(std::move(values.outer[i]),
                                      std::move(values.inner[i]),
                                      expr.ComparisonType());
      }
      root = std::move(join);

      // we replace the original subquery with a BoundColumnRefExpression
      // referring to the mark column
      return std::make_unique<BoundColumnRefExpression>(
        Identifier(expr.GetName()), expr.GetReturnType(),
        ColumnBinding(mark_index, ProjectionIndex(0)));
    }
  }
}

static std::unique_ptr<LogicalDependentJoin> CreateDependentJoin(
  const CorrelatedColumns& correlated_columns, JoinType join_type,
  std::unique_ptr<LogicalOperator> original_plan, bool deduplicate,
  bool per_outer_row = true) {
  auto dependent_join = std::make_unique<LogicalDependentJoin>(join_type);
  dependent_join->right_per_outer_row = per_outer_row;
  dependent_join->correlated_columns = correlated_columns;
  dependent_join->deduplicate = deduplicate;
  dependent_join->AddChild(std::move(original_plan));
  return dependent_join;
}

static bool DeduplicateCorrelatedColumns(Binder& binder,
                                         CorrelatedColumns& correlated_columns,
                                         bool dependent_plan_is_volatile) {
  if (!dependent_plan_is_volatile &&
      (!Settings::Get<EnableOptimizerSetting>(binder.context) ||
       absl::c_all_of(correlated_columns,
                      [](const CorrelatedColumnInfo& column) {
                        return !TypeVisitor::HoldsLists(column.type);
                      }))) {
    return true;
  }
  const auto binding =
    ColumnBinding(binder.GenerateTableIndex(), ProjectionIndex(0));
  correlated_columns.AddRowNumber(
    CorrelatedColumnInfo(binding, LogicalType::BIGINT, "row_number", 0));
  return false;
}

namespace {

class OuterColumnCollector : public LogicalOperatorVisitor {
 public:
  void VisitOperator(LogicalOperator& op) override {
    switch (op.type) {
      case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
      case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
      case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
        is_complete = false;
        break;
      case LogicalOperatorType::LOGICAL_CTE_REF:
        is_complete =
          is_complete && downCast<LogicalCTERef>(op).correlated_columns == 0;
        break;
      default:
        break;
    }
    LogicalOperatorVisitor::VisitOperator(op);
  }

  void VisitExpression(std::unique_ptr<Expression>* expression) override {
    is_complete = is_complete && !(*expression)->HasSubquery();
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      **expression, [&](const BoundColumnRefExpression& colref) {
        if (colref.Depth() > 0) {
          columns.insert(colref.Binding());
        }
      });
  }

  column_binding_set_t columns;
  bool is_complete = true;
};

bool IsNullWithoutRow(ClientContext& context, const Expression& expr) {
  const auto is_missing = [](const BoundColumnRefExpression& column) {
    return column.Depth() == 0;
  };
  return ExpressionBecomesNull(expr, is_missing) &&
         !ExpressionCanThrow(context, expr, is_missing);
}

bool CallsSearchFunction(const Expression& expr) {
  return (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
          sdb::connector::IsSearchStub(
            downCast<BoundFunctionExpression>(expr))) ||
         ExpressionIterator::AnyChild(expr, CallsSearchFunction);
}

struct PulledUpValue {
  std::unique_ptr<Expression> value;
  std::unique_ptr<Expression> unguarded;
};

PulledUpValue PullUpValue(ClientContext& context,
                          const BoundSubqueryExpression& expr,
                          LogicalOperator& plan,
                          CorrelatedColumns& correlated_columns) {
  if (plan.type != LogicalOperatorType::LOGICAL_PROJECTION ||
      plan.expressions.size() != 1) {
    return {};
  }
  auto& projected = *plan.expressions[0];
  if (projected.GetReturnType() != expr.GetReturnType() ||
      projected.HasSubquery() || projected.IsVolatile() ||
      ExpressionBarrier::Contains(projected) ||
      CallsSearchFunction(projected) || ReadsText(projected) ||
      ExpressionHeuristics::Cost(projected) >=
        ExpressionHeuristics::EXPENSIVE) {
    return {};
  }
  OuterColumnCollector outer;
  outer.VisitOperator(*plan.children[0]);
  const bool has_rows =
    plan.children[0]->type != LogicalOperatorType::LOGICAL_DUMMY_SCAN;
  bool frees_keys = false;
  bool reads_rows = false;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    projected, [&](const BoundColumnRefExpression& colref) {
      reads_rows |= colref.Depth() == 0;
      frees_keys |=
        colref.Depth() > 0 && !outer.columns.contains(colref.Binding());
    });
  if (!frees_keys || !outer.is_complete ||
      (has_rows &&
       (outer.columns.empty() || (!reads_rows && projected.CanThrow())))) {
    return {};
  }
  CorrelatedColumns keys;
  for (auto& column : correlated_columns) {
    if (outer.columns.contains(column.binding)) {
      keys.AddColumnToBack(column);
    }
  }
  correlated_columns = std::move(keys);

  auto value = std::move(plan.expressions[0]);
  plan.expressions.clear();
  const bool is_null_without_row =
    plan.children[0]->ReturnsOneRow() || IsNullWithoutRow(context, *value);
  const auto table_index = downCast<LogicalProjection>(plan).table_index;
  const auto project = [&](std::unique_ptr<Expression> column) {
    plan.expressions.push_back(std::move(column));
    return ColumnBinding(table_index,
                         ProjectionIndex(plan.expressions.size() - 1));
  };
  column_binding_map_t<ColumnBinding> projected_columns;
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    value, [&](BoundColumnRefExpression& colref, std::unique_ptr<Expression>&) {
      if (colref.Depth() > 0) {
        colref.DepthMutable()--;
        return;
      }
      const auto [entry, is_new] =
        projected_columns.try_emplace(colref.Binding());
      if (is_new) {
        entry->second = project(colref.Copy());
      }
      colref.BindingMutable() = entry->second;
    });
  auto unguarded = value->Copy();
  if (!is_null_without_row || plan.expressions.empty()) {
    const auto found =
      project(std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true)));
    if (!is_null_without_row) {
      auto otherwise = std::make_unique<BoundConstantExpression>(
        Value(value->GetReturnType()));
      value = std::make_unique<BoundCaseExpression>(
        std::make_unique<BoundColumnRefExpression>(LogicalType::BOOLEAN, found),
        std::move(value), std::move(otherwise));
    }
  }
  plan.ResolveOperatorTypes();
  return {std::move(value), std::move(unguarded)};
}

}  // namespace

//! The conditions of a join that answers `row = ANY (subquery)`, or none if
//! that needs to tell false from NULL
static std::unique_ptr<Expression> MatchFields(
  Binder& binder, const BoundSubqueryExpression& expr, LogicalOperator& root,
  LogicalOperator& plan) {
  const auto answer = expr.GetNullAnswer();
  auto values = ValuesToCompare(binder, expr, plan, false);
  NotNullExpressionAnalyzer analyzer(binder.context);
  std::unique_ptr<Expression> conditions;
  for (idx_t i = 0; i < values.outer.size(); i++) {
    auto& field = values.outer[i];
    auto& column = values.inner[i];
    const bool can_be_null =
      answer != NullAnswer::ReadAsFalse &&
      !(analyzer.IsNotNull(root, *field) && analyzer.IsNotNull(plan, *column));
    if (can_be_null && (answer == NullAnswer::Kept || IsVolatileRow(expr))) {
      return nullptr;
    }
    const bool rejects_null = can_be_null || answer == NullAnswer::ReadAsFalse;
    auto condition = BoundComparisonExpression::Create(
      rejects_null ? ExpressionType::COMPARE_EQUAL
                   : ExpressionType::COMPARE_NOT_DISTINCT_FROM,
      std::move(field), std::move(column));
    if (can_be_null) {
      condition = std::make_unique<BoundOperatorExpression>(
        ExpressionType::OPERATOR_COALESCE, LogicalType::BOOLEAN,
        std::move(condition), Constant(Value::BOOLEAN(true)));
    }
    conditions = BoundConjunctionExpression::Combine(
      ExpressionType::CONJUNCTION_AND, std::move(conditions),
      std::move(condition));
  }
  return conditions;
}

//! Makes `row = ANY (subquery)` a scalar subquery that compares the row with
//! all of its rows
static void CompareInside(Binder& binder, BoundSubqueryExpression& expr,
                          std::unique_ptr<LogicalOperator>& plan) {
  auto values = ValuesToCompare(binder, expr, *plan, false);
  for (auto& field : values.outer) {
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      field,
      [&](BoundColumnRefExpression& column, std::unique_ptr<Expression>&) {
        column.DepthMutable()++;
        expr.GetBinder()->AddCorrelatedColumn(CorrelatedColumnInfo(column));
      });
  }
  auto comparison = RowComparison::Create(
    expr.ComparisonType(), std::move(values.outer), std::move(values.inner));
  SubqueryAggregates aggregates(binder);
  auto has_null = aggregates.Add(
    BoolOrFun::Name, std::make_unique<BoundOperatorExpression>(
                       ExpressionType::OPERATOR_IS_NULL, comparison->Copy()));
  auto is_true = aggregates.Add(BoolOrFun::Name, std::move(comparison));
  Expressions answer;
  answer.push_back(AnswerOfAny(*aggregates.Add(CountStarFun::Name),
                               std::move(is_true), std::move(has_null),
                               Constant(Value(LogicalType::BOOLEAN))));
  std::move(aggregates).PlaceAbove(plan);
  auto projection = std::make_unique<LogicalProjection>(
    binder.GenerateTableIndex(), std::move(answer));
  projection->AddChild(std::move(plan));
  plan = std::move(projection);
  expr.SubqueryTypeMutable() = SubqueryType::SCALAR;
}

static std::unique_ptr<Expression> PlanCorrelatedSubquery(
  Binder& binder, BoundSubqueryExpression& expr,
  std::unique_ptr<LogicalOperator>& root,
  std::unique_ptr<LogicalOperator> plan) {
  std::unique_ptr<Expression> condition;
  if (expr.GetSubqueryType() == SubqueryType::ANY &&
      expr.GetChildTypes().size() > 1 && !ComparesAsOneValue(expr) &&
      !HoldsUnion(expr.GetChildTargets())) {
    condition = MatchFields(binder, expr, *root, *plan);
    if (!condition && !IsVolatileRow(expr)) {
      CompareInside(binder, expr, plan);
    }
  }
  auto& correlated_columns = expr.GetBinder()->correlated_columns;
  const auto read_columns = correlated_columns.size();
  auto [value, unguarded] =
    expr.GetSubqueryType() == SubqueryType::SCALAR
      ? PullUpValue(binder.context, expr, *plan, correlated_columns)
      : PulledUpValue();
  const bool reads_unkeyed_columns = correlated_columns.size() != read_columns;
  if (value &&
      plan->children[0]->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
    return std::move(value);
  }
  // Deterministic ANY queries run once per distinct outer key. Volatile ANY
  // queries require row identity for the same reason as other correlated
  // subqueries: sharing one result between equal outer values changes their
  // evaluation cardinality.
  const bool plan_is_volatile =
    !expr.IsCorrelated() || HasVolatileExpressionsIgnoringError(*plan);
  bool deduplicate =
    expr.GetSubqueryType() == SubqueryType::ANY && !plan_is_volatile
      ? true
      : DeduplicateCorrelatedColumns(binder, correlated_columns,
                                     plan_is_volatile);
  D_ASSERT(expr.IsCorrelated());
  // correlated subquery
  // for a more in-depth explanation of this code, read the paper "Unnesting
  // Arbitrary Subqueries" also read "Improving Unnesting of Complex Queries" we
  // handle three types of correlated subqueries: Scalar, EXISTS and ANY all
  // three cases are very similar with some minor changes (mainly the type of
  // join performed at the end)
  switch (expr.GetSubqueryType()) {
    case SubqueryType::SCALAR: {
      // correlated SCALAR query
      // in the SCALAR case, we create a SINGLE join (because we are only
      // interested in obtaining the value) NULL values are equal in this join
      // because we join on the correlated columns ONLY and e.g. in the query:
      // SELECT (SELECT 42 FROM integers WHERE i1.i IS NULL LIMIT 1) FROM
      // integers i1; the input value NULL will generate the value 42, and we
      // need to join NULL on the LHS with NULL on the RHS
      auto dependent_join = CreateDependentJoin(
        correlated_columns, JoinType::SINGLE, std::move(root), deduplicate);

      // We have to store all information required to perform UNNESTING later.
      dependent_join->any_join = false;
      dependent_join->reads_unkeyed_columns = reads_unkeyed_columns;

      // finally push the BoundColumnRefExpression referring to the data element
      // returned by the join
      if (!value) {
        value = std::make_unique<BoundColumnRefExpression>(
          Identifier(expr.GetName()), expr.GetReturnType(),
          plan->GetColumnBindings().back());
        unguarded = value->Copy();
      }
      dependent_join->value = std::move(unguarded);
      dependent_join->AddChild(std::move(plan));
      root = std::move(dependent_join);
      return reads_unkeyed_columns ? SubqueryValue::Wrap(std::move(value))
                                   : std::move(value);
    }
    case SubqueryType::EXISTS: {
      // correlated EXISTS query
      // this query is similar to the correlated SCALAR query, except we use a
      // MARK join here
      auto mark_index = binder.GenerateTableIndex();
      auto dependent_join = CreateDependentJoin(
        correlated_columns, JoinType::MARK, std::move(root), deduplicate);

      dependent_join->mark_index = mark_index;
      dependent_join->any_join = true;
      dependent_join->AddChild(std::move(plan));
      root = std::move(dependent_join);
      // finally push the BoundColumnRefExpression referring to the marker
      return std::make_unique<BoundColumnRefExpression>(
        Identifier(expr.GetName()), expr.GetReturnType(),
        ColumnBinding(mark_index, ProjectionIndex(0)));
    }
    default: {
      D_ASSERT(expr.GetSubqueryType() == SubqueryType::ANY);

      if (ComparesWithExtremes(expr)) {
        auto result = PlanAgainstExtremes(binder, expr, plan);
        // We treat the correlated subquery just like a SCALAR query. It
        // produces a single aggregated result per RHS execution.
        auto dependent_join = CreateDependentJoin(
          correlated_columns, JoinType::SINGLE, std::move(root), deduplicate);
        dependent_join->any_join = false;
        dependent_join->AddChild(std::move(plan));
        root = std::move(dependent_join);
        return result;
      }

      // correlated ANY query
      // this query is similar to the correlated SCALAR query
      // however, in this case we push a correlated MARK join
      // note that in this join null values are NOT equal for ALL columns, but
      // ONLY for the correlated columns the correlated mark join handles this
      // case by itself as the MARK join has one extra join condition (the
      // original condition, of the ANY expression, e.g. [i=ANY(...)])
      auto mark_index = binder.GenerateTableIndex();
      auto dependent_join = CreateDependentJoin(
        correlated_columns, JoinType::MARK, std::move(root), deduplicate);

      dependent_join->mark_index = mark_index;
      dependent_join->any_join = true;

      if (!condition) {
        if (IsMultiColumnComparison(expr)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG(
              "Correlated IN/ANY/ALL with multiple columns not yet supported"),
            CURSOR_POS(expr));
        }
        auto values = ValuesToCompare(binder, expr, *plan, false);
        condition = BoundComparisonExpression::Create(
          expr.ComparisonType(), std::move(values.outer[0]),
          std::move(values.inner[0]));
      }
      dependent_join->condition = std::move(condition);

      dependent_join->AddChild(std::move(plan));
      root = std::move(dependent_join);
      // finally push the BoundColumnRefExpression referring to the marker
      return std::make_unique<BoundColumnRefExpression>(
        Identifier(expr.GetName()), expr.GetReturnType(),
        ColumnBinding(mark_index, ProjectionIndex(0)));
    }
  }
}

static JoinSide GetCurrentJoinSide(LogicalJoin& join, const Expression& expr) {
  const JoinTables tables{*join.children[0], *join.children[1]};
  return JoinSide::GetCurrentJoinSide(expr, tables.left, tables.right);
}

static std::unique_ptr<LogicalOperator>& GetJoinSideRoot(LogicalJoin& join,
                                                         JoinSide side) {
  if (side == JoinSide::LEFT) {
    return join.children[0];
  }
  if (side == JoinSide::RIGHT) {
    return join.children[1];
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Correlated subquery in a non-inner join condition "
                          "cannot reference both sides of the join"));
}

namespace {

class OutputValidation {
 public:
  explicit OutputValidation([[maybe_unused]] LogicalOperator& op) {
#ifdef DEBUG
    old_output = op.GetColumnBindings();
#endif
  }

  void Validate(
    [[maybe_unused]] LogicalOperator& op,
    [[maybe_unused]] const BindingReplacementGraph& replacements) const {
#ifdef DEBUG
    ColumnBindingRewrite::ValidateOutput(old_output, op.GetColumnBindings(),
                                         replacements);
#endif
  }

 private:
  std::vector<ColumnBinding> old_output;
};

template<typename PLAN_EXPRESSION>
bool PlanSubqueryConjunctsSeparately(LogicalFilter& filter,
                                     PLAN_EXPRESSION&& plan_expression) {
  if (!filter.projection_map.empty() ||
      absl::c_count_if(filter.expressions,
                       [](const std::unique_ptr<Expression>& expr) {
                         return expr->HasSubquery();
                       }) < 2) {
    return false;
  }
  auto child = std::move(filter.children[0]);
  const auto input_bindings = child->GetColumnBindings();
  std::vector<std::unique_ptr<Expression>> remaining;
  for (auto& expr : filter.expressions) {
    if (!expr->HasSubquery()) {
      remaining.push_back(std::move(expr));
      continue;
    }
    plan_expression(expr, child);
#ifdef DEBUG
    const auto planned_bindings = child->GetColumnBindings();
    D_ASSERT(planned_bindings.size() >= input_bindings.size());
    D_ASSERT(std::ranges::starts_with(planned_bindings, input_bindings));
#endif
    auto conjunct_filter = std::make_unique<LogicalFilter>();
    conjunct_filter->projection_map =
      irs::Indexes<ProjectionIndex>(input_bindings.size());
    conjunct_filter->expressions.push_back(std::move(expr));
    conjunct_filter->children.push_back(std::move(child));
    child = std::move(conjunct_filter);
  }
  if (remaining.empty()) {
    auto& top = downCast<LogicalFilter>(*child);
    filter.expressions = std::move(top.expressions);
    filter.projection_map = std::move(top.projection_map);
    filter.children[0] = std::move(top.children[0]);
  } else {
    filter.expressions = std::move(remaining);
    filter.children[0] = std::move(child);
  }
  return true;
}

}  // namespace

static bool HasJoinConditionExpressions(LogicalOperatorType type) {
  switch (type) {
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
      return true;
    default:
      return false;
  }
}

void RecursiveDependentJoinPlanner::PlanJoinSubqueries(
  LogicalJoin& join, std::unique_ptr<Expression>& expr,
  JoinSide uncorrelated_side) {
  if (!expr) {
    return;
  }
  const bool is_subquery =
    expr->GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY;
  auto side =
    is_subquery ? GetCurrentJoinSide(join, *expr) : JoinSide{JoinSide::NONE};
  if (side == JoinSide::NONE) {
    side = uncorrelated_side;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      PlanJoinSubqueries(join, child, side);
    });
  if (is_subquery) {
    auto& subquery = downCast<BoundSubqueryExpression>(*expr);
    expr = binder.PlanSubquery(subquery, GetJoinSideRoot(join, side));
  }
}

void RecursiveDependentJoinPlanner::PlanJoinExpressions(LogicalOperator& op) {
  if (!HasJoinConditionExpressions(op.type)) {
    return;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& join = downCast<LogicalComparisonJoin>(op);
      for (auto& cond : join.conditions) {
        if (cond.IsComparison()) {
          PlanJoinSubqueries(join, cond.LeftReference(), JoinSide::LEFT);
          PlanJoinSubqueries(join, cond.RightReference(), JoinSide::RIGHT);
        } else {
          PlanJoinSubqueries(join, cond.JoinExpressionReference(),
                             JoinSide::LEFT);
        }
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_ANY_JOIN: {
      auto& join = downCast<LogicalAnyJoin>(op);
      PlanJoinSubqueries(join, join.condition, JoinSide::LEFT);
      break;
    }
    default:
      break;
  }
}

static bool HasCorrelatedOperand(const LogicalOperator& op) {
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
      op.type != LogicalOperatorType::LOGICAL_ASOF_JOIN) {
    return false;
  }
  return absl::c_any_of(
    downCast<LogicalComparisonJoin>(op).conditions,
    [](const JoinCondition& condition) {
      return condition.IsComparison() &&
             (ExpressionIterator::IsCorrelated(condition.GetLHS()) ||
              ExpressionIterator::IsCorrelated(condition.GetRHS()));
    });
}

static void CollectDummyScanBindings(LogicalOperator& plan,
                                     column_binding_set_t& bindings) {
  LogicalOperatorVisitor::EnumerateOperators(plan, [&](LogicalOperator& op) {
    if (op.type == LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
      for (auto& binding : op.GetColumnBindings()) {
        bindings.insert(binding);
      }
    }
  });
}

BindingReplacementGraph
RecursiveDependentJoinPlanner::NormalizeJoinConditionOperands(
  std::unique_ptr<LogicalOperator>& op) {
  BindingReplacementGraph result;
  if (op->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
      op->type != LogicalOperatorType::LOGICAL_ASOF_JOIN) {
    return result;
  }
  auto& join = downCast<LogicalComparisonJoin>(*op);
  for (idx_t side = 0; side < 2; side++) {
    // a comparison condition operand evaluates in its owning child's scope, but
    // ownership does not imply permission to evaluate eagerly: joins may skip
    // either operand entirely (an empty build short-circuits the probe, input
    // swapping exchanges the roles, and the blockwise join evaluates nothing
    // without candidate pairs), so operands always keep their computation at
    // the join and only their outer references move into the child, where
    // decorrelation rewrites them in the owning child's domain
    std::vector<optional_ptr<std::unique_ptr<Expression>>> operands;
    for (auto& cond : join.conditions) {
      if (!cond.IsComparison()) {
        continue;
      }
      auto& operand = side == 0 ? cond.LeftReference() : cond.RightReference();
      if (ExpressionIterator::IsCorrelated(*operand)) {
        operands.emplace_back(&operand);
      }
    }
    if (operands.empty()) {
      continue;
    }
    auto& child = op->children[side];
    child->ResolveOperatorTypes();
    auto child_bindings = child->GetColumnBindings();
    auto child_types = child->types;
    auto projection_index = binder.GenerateTableIndex();
    std::vector<std::unique_ptr<Expression>> expressions;
    expressions.reserve(child_bindings.size() + operands.size());
    column_binding_set_t dummy_bindings;
    CollectDummyScanBindings(*child, dummy_bindings);
    for (idx_t i = 0; i < child_bindings.size(); i++) {
      if (dummy_bindings.find(child_bindings[i]) != dummy_bindings.end()) {
        expressions.push_back(
          std::make_unique<BoundConstantExpression>(Value(child_types[i])));
      } else {
        expressions.push_back(std::make_unique<BoundColumnRefExpression>(
          child_types[i], child_bindings[i]));
      }
    }
    for (auto& operand_ptr : operands) {
      // hoist each outer reference into the projection and keep the operand in
      // place
      std::function<void(std::unique_ptr<Expression>&)> hoist =
        [&](std::unique_ptr<Expression>& expr) {
          if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
            auto& colref = downCast<BoundColumnRefExpression>(*expr);
            if (colref.Depth() > 0) {
              auto hoisted_binding = ColumnBinding(
                projection_index, ProjectionIndex(expressions.size()));
              auto local = std::make_unique<BoundColumnRefExpression>(
                colref.GetReturnType(), hoisted_binding);
              expressions.push_back(std::move(expr));
              expr = std::move(local);
            }
            return;
          }
          ExpressionIterator::EnumerateChildren(*expr, hoist);
        };
      hoist(*operand_ptr);
    }
    child = std::make_unique<LogicalProjection>(
      projection_index, std::move(expressions), std::move(child));

    // rewrite the join's remaining references to the child's columns
    CorrelatedColumnBindingReplacer replacer;
    for (idx_t i = 0; i < child_bindings.size(); i++) {
      auto new_binding = ColumnBinding(projection_index, ProjectionIndex(i));
      replacer.replacement_bindings.emplace_back(child_bindings[i],
                                                 new_binding);
      result.Add(child_bindings[i], new_binding);
    }
    replacer.VisitOperatorBindings(*op);

    // the hoisted columns are internal to the condition and must not join the
    // output
    if (OutputsSide(join.join_type, side)) {
      auto& projection_map =
        side == 0 ? join.left_projection_map : join.right_projection_map;
      if (projection_map.empty()) {
        projection_map = irs::Indexes<ProjectionIndex>(child_bindings.size());
      }
    }
  }
  return result;
}

void RecursiveDependentJoinPlanner::PlanJoinChildFilters(LogicalOperator& op) {
  if (!HasJoinConditionExpressions(op.type)) {
    return;
  }

  auto& join = downCast<LogicalJoin>(op);
  for (auto& child : join.children) {
    if (child->type != LogicalOperatorType::LOGICAL_FILTER) {
      continue;
    }
    auto& filter = downCast<LogicalFilter>(*child);
    D_ASSERT(filter.children.size() == 1);
    if (PlanSubqueryConjunctsSeparately(
          filter, [&](std::unique_ptr<Expression>& expr,
                      std::unique_ptr<LogicalOperator>& filter_child) {
            binder.PlanSubqueries(expr, filter_child);
          })) {
      continue;
    }
    for (auto& expr : filter.expressions) {
      binder.PlanSubqueries(expr, filter.children[0]);
    }
  }
}

//! Whether an expression on the right side of a lateral join can be evaluated
//! over the left rows: it has no subquery, and every correlated column it reads
//! is a column of the left side
static bool ReadsOnlyLateralInput(
  const Expression& expr, const column_binding_map_t<idx_t>& left_columns) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_SUBQUERY:
      return false;
    case ExpressionClass::BOUND_COLUMN_REF: {
      auto& colref = downCast<BoundColumnRefExpression>(expr);
      return colref.Depth() == 0 ||
             (colref.Depth() == 1 &&
              left_columns.find(colref.Binding()) != left_columns.end());
    }
    default:
      break;
  }
  return ExpressionIterator::AllChild(expr, [&](const Expression& child) {
    return ReadsOnlyLateralInput(child, left_columns);
  });
}

//! Replaces the references of the given depth to the columns of the left side
//! by references to the bindings under which the operator below provides these
//! columns
static void BindToLateralInput(std::unique_ptr<Expression>& expr,
                               const column_binding_map_t<idx_t>& left_columns,
                               const std::vector<ColumnBinding>& left_bindings,
                               idx_t depth) {
  if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    auto& colref = downCast<BoundColumnRefExpression>(*expr);
    auto entry = left_columns.find(colref.Binding());
    if (colref.Depth() == depth && entry != left_columns.end()) {
      auto column_index = entry->second;
      auto& column = downCast<BoundColumnRefExpression>(*expr);
      column.BindingMutable() = left_bindings[column_index];
      column.DepthMutable() = 0;
    }
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      BindToLateralInput(child, left_columns, left_bindings, depth);
    });
}

//! The unnest table function over one list that is computed in a projection
//! over a DUMMY_SCAN
static bool IsLateralUnnestFunction(LogicalOperator& op) {
  if (op.type != LogicalOperatorType::LOGICAL_GET || op.children.size() != 1) {
    return false;
  }
  auto& get = downCast<LogicalGet>(op);
  if (!ExpressionBinder::IsUnnestFunction(get.function.GetName()) ||
      get.ordinality_idx.IsValid() || !get.named_parameters.empty() ||
      !get.projected_input.empty() || get.returned_types.size() != 1) {
    return false;
  }
  auto& projection = *get.children[0];
  if (projection.type != LogicalOperatorType::LOGICAL_PROJECTION ||
      projection.expressions.size() != 1 ||
      projection.children[0]->type != LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
    return false;
  }
  auto& list_type = projection.expressions[0]->GetReturnType();
  return list_type.id() == LogicalTypeId::LIST ||
         list_type.id() == LogicalTypeId::ARRAY;
}

static bool ComputesExpensively(const Expression& list) {
  const bool only_collects =
    list.GetExpressionClass() == ExpressionClass::BOUND_UNNEST ||
    (list.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
     downCast<BoundFunctionExpression>(list).Function().GetPrimaryName() ==
       "list_value");
  return only_collects ? ExpressionIterator::AnyChild(list, ComputesExpensively)
                       : ExpressionHeuristics::Cost(list) >=
                           ExpressionHeuristics::EXPENSIVE;
}

//! An inner lateral join whose right side unnests a list that is computed from
//! the left row alone
//!     DEPENDENT_JOIN(left, GET unnest -> PROJECTION(list) -> DUMMY_SCAN)
//! is the UNNEST of that list over the left rows: the UNNEST passes the columns
//! of the left side through and takes over the table index of the function, so
//! the join keeps its column bindings. The same holds for a lateral subquery
//! around the unnest, as long as its operators map every row on its own
//! (PROJECTION, FILTER, UNNEST): the operators then run over the left rows
//! instead of the single row of the DUMMY_SCAN, and the projections pass the
//! columns of the left side through. These columns get new bindings, which are
//! returned as replacements. Any other join is left to the general
//! decorrelation.
static BindingReplacementGraph PlanLateralUnnest(
  Binder& binder, std::unique_ptr<LogicalOperator>& op,
  const conditions_t& throwing_conditions) {
  BindingReplacementGraph replacements;
  if (op->type != LogicalOperatorType::LOGICAL_DEPENDENT_JOIN ||
      ConditionsCross(throwing_conditions, *op)) {
    return replacements;
  }
  auto& join = downCast<LogicalDependentJoin>(*op);
  if (join.join_type != JoinType::INNER || join.any_join ||
      Optimizer::OptimizerDisabled(binder.context,
                                   OptimizerType::UNNEST_REWRITER)) {
    return replacements;
  }
  if (Optimizer::OptimizerDisabled(binder.context,
                                   OptimizerType::FILTER_PUSHDOWN)) {
    // a filter on the left columns above the join guards the list: the join
    // does not unnest the rows that the filter removes. Above an UNNEST that
    // takes the filter pushdown
    return replacements;
  }
  const auto original_bindings = join.children[0]->GetColumnBindings();
  column_binding_map_t<idx_t> left_columns;
  for (idx_t i = 0; i < original_bindings.size(); i++) {
    left_columns[original_bindings[i]] = i;
  }

  // the right side, from the top down to the DUMMY_SCAN
  bool has_unnest = false;
  bool has_projection = false;
  bool can_throw = false;
  bool is_expensive = false;
  std::vector<ColumnBinding> read_columns;
  idx_t operator_count = 0;
  std::reference_wrapper<LogicalOperator> current = *join.children[1];
  while (current.get().type != LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
    std::reference_wrapper<LogicalOperator> expression_operator = current;
    switch (current.get().type) {
      case LogicalOperatorType::LOGICAL_PROJECTION:
        has_projection = true;
        break;
      case LogicalOperatorType::LOGICAL_FILTER:
        if (current.get().HasProjectionMap()) {
          return replacements;
        }
        break;
      case LogicalOperatorType::LOGICAL_UNNEST:
        has_unnest = true;
        break;
      case LogicalOperatorType::LOGICAL_GET:
        if (!IsLateralUnnestFunction(current)) {
          return replacements;
        }
        has_unnest = true;
        // the list is computed in the projection below the function, which
        // becomes part of the UNNEST
        expression_operator = *current.get().children[0];
        break;
      default:
        return replacements;
    }
    for (auto& expr : expression_operator.get().expressions) {
      // a volatile expression is evaluated for every left row by the join, also
      // for rows that a LIMIT above does not need; a subquery or a column of an
      // enclosing query needs the general decorrelation
      if (expr->IsVolatile() || !ReadsOnlyLateralInput(*expr, left_columns)) {
        return replacements;
      }
      can_throw = can_throw || expr->CanThrow();
      is_expensive = is_expensive || ComputesExpensively(*expr);
      ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
        *expr, [&](const BoundColumnRefExpression& column) {
          if (column.Depth() == 1) {
            read_columns.push_back(column.Binding());
          }
        });
    }
    operator_count++;
    current = *expression_operator.get().children[0];
  }
  if (!has_unnest) {
    return replacements;
  }
  if (has_projection && can_throw) {
    // a filter on the left columns above the join guards the expressions of the
    // right side: the join evaluates them for the left rows that pass it. Such
    // a filter does not always move below a projection
    return replacements;
  }
  if (join.condition &&
      (join.condition->IsVolatile() || join.condition->CanThrow() ||
       join.condition->HasSubquery())) {
    // the ON condition becomes a filter over the joined rows. The join does not
    // evaluate its condition once for every one of them, so only a condition
    // that gives the same result however often and on whichever of these rows
    // it is evaluated can move there
    return replacements;
  }

  if (is_expensive && join.deduplicate &&
      !KeysAreUnique(*join.children[0], std::move(read_columns))) {
    return replacements;
  }

  std::vector<std::unique_ptr<LogicalOperator>> operators;
  operators.reserve(operator_count);
  auto right = std::move(join.children[1]);
  for (idx_t i = 0; i < operator_count; i++) {
    auto child = std::move(right->children[0]);
    operators.push_back(std::move(right));
    right = std::move(child);
  }

  // rebuild the right side over the left side, bottom-up
  auto result = std::move(join.children[0]);
  result->ResolveOperatorTypes();
  const auto left_types = result->types;
  auto left_bindings = original_bindings;
  while (!operators.empty()) {
    auto right_operator = std::move(operators.back());
    operators.pop_back();
    if (right_operator->type == LogicalOperatorType::LOGICAL_GET) {
      auto& get = downCast<LogicalGet>(*right_operator);
      auto list = std::move(right->expressions[0]);
      BindToLateralInput(list, left_columns, left_bindings, 1);
      auto unnest_expr =
        std::make_unique<BoundUnnestExpression>(get.returned_types[0]);
      unnest_expr->ChildMutable() = BoundCastExpression::AddArrayCastToList(
        binder.context, std::move(list));
      auto unnest = std::make_unique<LogicalUnnest>(get.table_index);
      unnest->expressions.push_back(std::move(unnest_expr));
      unnest->AddChild(std::move(result));
      result = std::move(unnest);
      continue;
    }
    for (auto& expr : right_operator->expressions) {
      BindToLateralInput(expr, left_columns, left_bindings, 1);
    }
    right_operator->children[0] = std::move(result);
    if (right_operator->type == LogicalOperatorType::LOGICAL_PROJECTION) {
      auto& projection = downCast<LogicalProjection>(*right_operator);
      for (idx_t i = 0; i < left_bindings.size(); i++) {
        auto left_column = std::make_unique<BoundColumnRefExpression>(
          left_types[i], left_bindings[i]);
        auto column_index = ColumnBinding::PushExpression(
          projection.expressions, std::move(left_column));
        left_bindings[i] = ColumnBinding(projection.table_index, column_index);
      }
    }
    result = std::move(right_operator);
  }
  if (join.condition) {
    // the ON condition of an inner join filters the joined rows
    BindToLateralInput(join.condition, left_columns, left_bindings, 0);
    auto filter = std::make_unique<LogicalFilter>(std::move(join.condition));
    filter->AddChild(std::move(result));
    result = std::move(filter);
  }
  for (idx_t i = 0; i < left_bindings.size(); i++) {
    if (left_bindings[i] != original_bindings[i]) {
      replacements.Add(original_bindings[i], left_bindings[i]);
    }
  }
  op = std::move(result);
  return replacements;
}

void RecursiveDependentJoinPlanner::PlanChildren(
  std::unique_ptr<LogicalOperator>& op, BindingReplacementGraph& replacements) {
  auto conditions_above = std::exchange(
    throwing_conditions, ThrowingConditionsBelow(throwing_conditions, *op));
  for (idx_t i = 0; i < op->children.size(); i++) {
    D_ASSERT(op->children[i]);
    if (!NeedsPlanning(*op->children[i])) {
      RegisterCTEs(*op->children[i]);
      continue;
    }
    ColumnBindingRewrite::RewriteChild(
      op, i,
      [&](std::unique_ptr<LogicalOperator>& child,
          BindingReplacementGraph& child_replacements) {
        child_replacements = PlanOperator(child);
        replacements.Merge(
          child_replacements.ScopedToBoundary(child->GetColumnBindings()));
      });
  }
  throwing_conditions = std::move(conditions_above);
}

BindingReplacementGraph RecursiveDependentJoinPlanner::PlanOperator(
  std::unique_ptr<LogicalOperator>& op_ptr) {
  StackDepth::Check();
  PlanJoinChildFilters(*op_ptr);
  if (op_ptr->type == LogicalOperatorType::LOGICAL_ANY_JOIN &&
      downCast<LogicalAnyJoin>(*op_ptr).condition->HasSubquery()) {
    return PlanAnyJoinCondition(op_ptr);
  }
  const OutputValidation output_validation(*op_ptr);
  BindingReplacementGraph operator_replacements;
  if (!op_ptr->children.empty()) {
    // Collect all recursive CTEs during recursive descend
    if (op_ptr->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE ||
        op_ptr->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
      auto& rec_cte = downCast<LogicalCTE>(*op_ptr);
      binder.recursive_ctes[rec_cte.table_index] = op_ptr.get();
    }
    auto plan_conjunct = [&](std::unique_ptr<Expression>& expr,
                             std::unique_ptr<LogicalOperator>& filter_child) {
      root = std::move(filter_child);
      VisitExpression(&expr);
      filter_child = std::move(root);
    };
    if (HasJoinConditionExpressions(op_ptr->type)) {
      PlanJoinExpressions(*op_ptr);
    } else if (op_ptr->type != LogicalOperatorType::LOGICAL_FILTER ||
               !PlanSubqueryConjunctsSeparately(
                 downCast<LogicalFilter>(*op_ptr), plan_conjunct)) {
      for (idx_t i = 0; i < op_ptr->children.size(); i++) {
        root = std::move(op_ptr->children[i]);
        D_ASSERT(root);
        VisitOperatorExpressions(*op_ptr);
        op_ptr->children[i] = std::move(root);
      }
    }

    PlanChildren(op_ptr, operator_replacements);
    operator_replacements.Merge(NormalizeJoinConditionOperands(op_ptr));
  }
  const auto* before_unnest = op_ptr.get();
  operator_replacements.Merge(
    PlanLateralUnnest(binder, op_ptr, throwing_conditions));
  if (op_ptr.get() != before_unnest) {
    needs_planning.clear();
  }
  output_validation.Validate(*op_ptr, operator_replacements);
  return operator_replacements;
}

static bool OwnExpressionsHaveSubqueries(LogicalOperator& op) {
  return LogicalOperatorVisitor::AnyExpression(
    op, [](const Expression& expr) { return expr.HasSubquery(); });
}

static bool OperatorNeedsPlanning(LogicalOperator& op) {
  return OwnExpressionsHaveSubqueries(op) ||
         op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN ||
         HasCorrelatedOperand(op);
}

#ifdef DEBUG
static bool SubtreeNeedsPlanning(LogicalOperator& op) {
  StackDepth::Check();
  return OperatorNeedsPlanning(op) ||
         absl::c_any_of(op.children,
                        [](const std::unique_ptr<LogicalOperator>& child) {
                          return SubtreeNeedsPlanning(*child);
                        });
}
#endif

bool RecursiveDependentJoinPlanner::NeedsPlanning(LogicalOperator& op) {
  StackDepth::Check();
  const auto [entry, is_new] = needs_planning.try_emplace(op);
  auto& result = entry->second;
  if (!is_new) {
    D_ASSERT_V(result || !SubtreeNeedsPlanning(op));
    return result;
  }
  result = OperatorNeedsPlanning(op) ||
           absl::c_any_of(op.children,
                          [&](const std::unique_ptr<LogicalOperator>& child) {
                            return NeedsPlanning(*child);
                          });
  return result;
}

void RecursiveDependentJoinPlanner::RegisterCTEs(LogicalOperator& plan) {
  LogicalOperatorVisitor::EnumerateOperators(plan, [&](LogicalOperator& op) {
    if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE ||
        op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
      binder.recursive_ctes[downCast<LogicalCTE>(op).table_index] = &op;
    }
  });
}

BindingReplacementGraph RecursiveDependentJoinPlanner::PlanAnyJoinCondition(
  std::unique_ptr<LogicalOperator>& op_ptr) {
  const OutputValidation output_validation(*op_ptr);
  BindingReplacementGraph operator_replacements;
  PlanChildren(op_ptr, operator_replacements);

  BindingReplacementGraph pair_replacements;
  if (TryRewritePairDependentJoinCondition(binder, op_ptr, pair_replacements)) {
    needs_planning.clear();
    operator_replacements.Merge(pair_replacements);
    const auto recursive_replacements = PlanOperator(op_ptr);
    operator_replacements.Merge(
      recursive_replacements.ScopedToBoundary(op_ptr->GetColumnBindings()));
    output_validation.Validate(*op_ptr, operator_replacements);
    return operator_replacements;
  }

  auto& join = downCast<LogicalAnyJoin>(*op_ptr);
  D_ASSERT(join.condition);
  PlanJoinSubqueries(join, join.condition, JoinSide::LEFT);
  PlanChildren(op_ptr, operator_replacements);
  output_validation.Validate(*op_ptr, operator_replacements);
  return operator_replacements;
}

void RecursiveDependentJoinPlanner::Plan(Binder& binder,
                                         std::unique_ptr<LogicalOperator>& op) {
  RecursiveDependentJoinPlanner planner(binder);
  planner.PlanOperator(op);
}

static bool ModifiesData(const LogicalOperator& op) {
  return LogicalOperatorVisitor::AnyOperator(
    op, [](const LogicalOperator& op) { return op.IsDML(); });
}

std::unique_ptr<Expression> Binder::PlanSubquery(
  BoundSubqueryExpression& expr, std::unique_ptr<LogicalOperator>& root) {
  D_ASSERT(root);
  // first we translate the QueryNode of the subquery into a logical plan
  auto subquery_root = std::move(expr.SubqueryMutable().plan);
  D_ASSERT(subquery_root);

  // now we actually flatten the subquery
  auto plan = std::move(subquery_root);
  if (expr.GetSubqueryType() == SubqueryType::EXISTS) {
    KeepOnlyRows(plan);
  }
  const bool is_once = !expr.IsCorrelated() && root->ReturnsOneRow();
  if (ModifiesData(*plan) && !is_once) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("A function whose body modifies data cannot be "
                            "called for each row of a query"));
  }

  std::unique_ptr<Expression> result_expression;
  if (is_once || (!expr.IsCorrelated() &&
                  !(expr.IsPerCall() && plan->HasVolatileExpressions()))) {
    result_expression =
      PlanUncorrelatedSubquery(*this, expr, root, std::move(plan));
  } else {
    result_expression =
      PlanCorrelatedSubquery(*this, expr, root, std::move(plan));
  }
  return result_expression;
}

namespace {

struct EarlierAnswer {
  const Expression* expression;
  ExpressionType comparison;
  std::optional<bool> value;

  std::unique_ptr<Expression> Test() const {
    return BoundComparisonExpression::Create(
      comparison, expression->Copy(),
      std::make_unique<BoundConstantExpression>(
        value ? Value::BOOLEAN(*value) : Value{expression->GetReturnType()}));
  }
};

}  // namespace

class SubqueryPlanner final {
 public:
  SubqueryPlanner(Binder& binder, std::unique_ptr<LogicalOperator>& root,
                  const BoundSelectNode* select)
    : _binder{binder}, _root{root}, _select{select} {}

  void Plan(std::unique_ptr<Expression>& expr) {
    using enum ExpressionType;
    switch (expr->GetExpressionType()) {
      case CONJUNCTION_AND:
        PlanInTurn(
          downCast<BoundConjunctionExpression>(*expr).GetChildrenMutable(),
          COMPARE_DISTINCT_FROM, false);
        return;
      case CONJUNCTION_OR:
        PlanInTurn(
          downCast<BoundConjunctionExpression>(*expr).GetChildrenMutable(),
          COMPARE_DISTINCT_FROM, true);
        return;
      case OPERATOR_COALESCE:
        PlanInTurn(
          downCast<BoundOperatorExpression>(*expr).GetChildrenMutable(),
          COMPARE_NOT_DISTINCT_FROM, std::nullopt);
        return;
      case CASE_EXPR:
        PlanCase(downCast<BoundCaseExpression>(*expr));
        return;
      default:
        ExpressionIterator::EnumerateChildren(
          *expr, [&](std::unique_ptr<Expression>& child) { Plan(child); });
    }
    if (expr->GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
      auto& subquery = downCast<BoundSubqueryExpression>(*expr);
      GuardOperands(subquery);
      if (_select) {
        for (auto& operand : subquery.GetChildrenMutable()) {
          InlineLateralAliases(operand, *_select);
        }
      }
      expr = _binder.PlanSubquery(subquery, _root);
    }
  }

 private:
  void PlanInTurn(std::vector<std::unique_ptr<Expression>>& children,
                  ExpressionType comparison, std::optional<bool> value) {
    const auto outer = _answers.size();
    for (auto& child : children) {
      Plan(child);
      _answers.push_back({child.get(), comparison, value});
    }
    _answers.resize(outer);
  }

  void PlanCase(BoundCaseExpression& expr) {
    const auto outer = _answers.size();
    for (auto& check : expr.CaseChecksMutable()) {
      Plan(check.when_expr);
      _answers.push_back({check.when_expr.get(),
                          ExpressionType::COMPARE_NOT_DISTINCT_FROM, true});
      Plan(check.then_expr);
      _answers.back().comparison = ExpressionType::COMPARE_DISTINCT_FROM;
    }
    Plan(expr.ElseMutable());
    _answers.resize(outer);
  }

  bool IsVolatile(const Expression& expr) const {
    bool is_volatile = expr.IsVolatile();
    if (_select) {
      ExpressionIterator::VisitExpressionClass(
        expr, ExpressionClass::BOUND_COLUMN_REF, [&](const Expression& column) {
          const auto* source = _select->AliasedBy(column);
          is_volatile = is_volatile || (source && IsVolatile(*source));
        });
    }
    return is_volatile;
  }

  void GuardOperands(BoundSubqueryExpression& subquery) const {
    if (_answers.empty()) {
      return;
    }
    for (auto& operand : subquery.GetChildrenMutable()) {
      if (!operand->IsObservable()) {
        continue;
      }
      std::vector<std::unique_ptr<Expression>> tests;
      for (const auto& answer : _answers) {
        if (!IsVolatile(*answer.expression)) {
          tests.push_back(answer.Test());
        }
      }
      if (tests.empty()) {
        return;
      }
      auto unknown = std::make_unique<BoundConstantExpression>(
        Value{operand->GetReturnType()});
      operand = std::make_unique<BoundCaseExpression>(
        BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND,
                                           std::move(tests)),
        std::move(operand), std::move(unknown));
    }
  }

  Binder& _binder;
  std::unique_ptr<LogicalOperator>& _root;
  const BoundSelectNode* _select;
  absl::InlinedVector<EarlierAnswer, 8> _answers;
};

void Binder::PlanSubqueries(std::unique_ptr<Expression>& expr,
                            std::unique_ptr<LogicalOperator>& root,
                            const BoundSelectNode* select) {
  if (expr) {
    SubqueryPlanner{*this, root, select}.Plan(expr);
  }
}

static std::unique_ptr<Expression> PushSubqueryConjuncts(
  LogicalOperator& left, std::unique_ptr<LogicalOperator>& right,
  CorrelatedColumns& correlated, std::unique_ptr<Expression> condition) {
  auto filter = std::make_unique<LogicalFilter>(std::move(condition));
  auto& conjuncts = filter->expressions;
  const auto rest = absl::c_stable_partition(
    conjuncts, [](const auto& conjunct) { return conjunct->HasSubquery(); });
  std::vector<std::unique_ptr<Expression>> remaining{
    std::make_move_iterator(rest), std::make_move_iterator(conjuncts.end())};
  conjuncts.erase(rest, conjuncts.end());
  filter->AddChild(std::move(right));

  irs::containers::FlatHashSet<TableIndex> left_bindings;
  LogicalJoin::GetTableReferences(left, left_bindings);
  LateralBinder::ExtendLateralScope(*filter, left_bindings, correlated);
  right = std::move(filter);
  return remaining.empty()
           ? nullptr
           : BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND,
                                                std::move(remaining));
}

std::unique_ptr<LogicalOperator> Binder::PlanLateralJoin(
  std::unique_ptr<LogicalOperator> left, std::unique_ptr<LogicalOperator> right,
  CorrelatedColumns& correlated, JoinType join_type,
  std::unique_ptr<Expression> condition) {
  // scan the right operator for correlated columns
  // correlated LATERAL JOIN
  if (condition && condition->HasSubquery()) {
    condition =
      PushSubqueryConjuncts(*left, right, correlated, std::move(condition));
  }
  if (ModifiesData(*right)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("A function whose body modifies data cannot be "
                            "called for each row of a query"));
  }

  auto deduplicate =
    DeduplicateCorrelatedColumns(*this, correlated,
                                 HasVolatileExpressionsIgnoringError(*right) ||
                                   (condition && condition->IsVolatile()));
  auto dependent_join = CreateDependentJoin(
    correlated, join_type, std::move(left), deduplicate, false);

  // Store all information required to perform UNNESTING later.
  dependent_join->deduplicate = deduplicate;
  dependent_join->any_join = false;
  dependent_join->condition = std::move(condition);
  dependent_join->AddChild(std::move(right));
  return std::move(dependent_join);
}

}  // namespace duckdb
