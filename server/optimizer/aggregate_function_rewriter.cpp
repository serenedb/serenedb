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

#include "server/optimizer/aggregate_function_rewriter.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/optimizer/aggregate_rewrite.hpp"
#include "server/optimizer/expression_pattern.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/projection.hpp"

namespace duckdb {

static std::unique_ptr<Expression>& FilterOf(
  const std::unique_ptr<Expression>& aggregate) {
  return downCast<BoundAggregateExpression>(*aggregate).GetFilterMutable();
}

static void FilterInput(LogicalAggregate& aggr) {
  if (!aggr.groups.empty() || !aggr.GroupsByAll() || aggr.expressions.empty()) {
    return;
  }
  auto& filter = FilterOf(aggr.expressions[0]);
  if (!filter || filter->IsVolatile() ||
      !absl::c_all_of(aggr.expressions, [&](const auto& aggregate) {
        return Expression::Equals(FilterOf(aggregate), filter);
      })) {
    return;
  }
  aggr.children[0] = std::make_unique<LogicalFilter>(
    std::move(filter), std::move(aggr.children[0]));
  for (const auto& aggregate : aggr.expressions) {
    FilterOf(aggregate).reset();
  }
}

static bool RewriteAggregateCallbacks(Optimizer& optimizer,
                                      std::unique_ptr<LogicalOperator>& op) {
  bool has_aggregates =
    op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;
  if (has_aggregates) {
    auto& aggregate_op = downCast<LogicalAggregate>(*op);
    FilterInput(aggregate_op);
    for (auto& expr : aggregate_op.expressions) {
      auto& aggregate = downCast<BoundAggregateExpression>(*expr);
      AggregateRewriteInput input(optimizer, aggregate_op, aggregate);
      auto rewrite = TryDirectAggregateRewrite(input);
      if (!rewrite) {
        continue;
      }
      expr = std::move(rewrite);
    }
  }
  for (auto& child : op->children) {
    has_aggregates |= RewriteAggregateCallbacks(optimizer, child);
  }
  return has_aggregates;
}

class AggregateRewriteRule {
 public:
  constexpr virtual ~AggregateRewriteRule() = default;

  virtual bool Takes(const BoundAggregateExpression& aggregate) const {
    return !aggregate.GetFilter() && !aggregate.GetOrderBys() &&
           aggregate.GetAggregateType() == AggregateType::NON_DISTINCT;
  }
  virtual bool ShouldSkip(const LogicalAggregate& aggr) const = 0;
  virtual std::unique_ptr<Expression> Rewrite(
    Optimizer& optimizer, std::unique_ptr<Expression>& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    std::vector<std::unique_ptr<Expression>>& additional_expressions) const = 0;
  virtual std::unique_ptr<Expression> CreateProjectionExpression(
    Optimizer& optimizer, const LogicalType& aggr_type,
    std::unique_ptr<Expression> aggr_ref,
    std::vector<std::unique_ptr<Expression>> additional_expressions) const = 0;

  const ExpressionPattern& pattern;

 protected:
  constexpr explicit AggregateRewriteRule(
    const ExpressionPattern& pattern) noexcept
    : pattern{pattern} {}
};

//! AVG(x) -> SUM(x) / COUNT(x)
class AvgRewriteRule final : public AggregateRewriteRule {
 public:
  constexpr AvgRewriteRule() : AggregateRewriteRule{kPattern} {}

  bool ShouldSkip(const LogicalAggregate& aggr) const final {
    // AVG -> SUM/COUNT is correct under any grouping (both ignore NULLs
    // identically), so ROLLUP/CUBE/GROUPING SETS are safe to rewrite.
    // Decomposing here is also the prerequisite for partial-aggregate
    // pushdown to fire on AVG queries. The remaining guard is for
    // grouping_functions: their per-row grouping-set bitmasks reference
    // the original AVG column directly, and the rewrite has no way to
    // translate those references.
    return !aggr.grouping_functions.empty();
  }

  std::unique_ptr<Expression> Rewrite(
    Optimizer& optimizer, std::unique_ptr<Expression>& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    std::vector<std::unique_ptr<Expression>>& additional_expressions)
    const final {
    FunctionBinder function_binder(optimizer.context);

    // Move the child out of AVG(x)
    auto avg_child =
      std::move(downCast<BoundAggregateExpression>(bindings[0].get())
                  .GetChildrenMutable()[0]);

    // Replace AVG(x) with SUM(x)
    auto sum_fun = GetBuiltinAggregateFunction(optimizer.context, "sum",
                                               {avg_child->GetReturnType()});
    std::vector<std::unique_ptr<Expression>> args;
    args.push_back(std::move(avg_child));
    auto count_arg = args.back()->Copy();
    expr = function_binder.BindAggregateFunction(std::move(sum_fun),
                                                 std::move(args));

    return count_arg;
  }

  std::unique_ptr<Expression> CreateProjectionExpression(
    Optimizer& optimizer, const LogicalType& return_type,
    std::unique_ptr<Expression> aggr_ref,
    std::vector<std::unique_ptr<Expression>> additional_expressions)
    const final {
    return optimizer.BindScalarFunction("/", std::move(aggr_ref),
                                        std::move(additional_expressions[0]));
  }

 private:
  static constexpr std::string_view kFunctions[] = {"avg"};
  static constexpr ExpressionPattern kArgument[] = {
    {.is = ExpressionPattern::Is::Stable},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_AGGREGATE),
    .functions = kFunctions,
    .children = kArgument,
    .match = ExpressionPattern::Children::All,
    .type = {.is = TypePattern::Is::Numeric},
  };
};

//! SUM(x + C) -> SUM(x) + C * COUNT(x)
class SumRewriteRule final : public AggregateRewriteRule {
 public:
  constexpr SumRewriteRule() : AggregateRewriteRule{kPattern} {}

  bool ShouldSkip(const LogicalAggregate& aggr) const final {
    // This can probably be relaxed to be the same check as AvgRewriteRule,
    // but behaviour (for now) is the same as the old SumRewriterOptimizer
    return !aggr.groups.empty();
  }

  std::unique_ptr<Expression> Rewrite(
    Optimizer& optimizer, std::unique_ptr<Expression>&,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    std::vector<std::unique_ptr<Expression>>& additional_expressions)
    const final {
    auto& sum = downCast<BoundAggregateExpression>(bindings[0].get());
    auto& addition = downCast<BoundFunctionExpression>(bindings[1].get());
    idx_t const_idx = addition.GetChildren()[0]->GetExpressionType() ==
                          ExpressionType::VALUE_CONSTANT
                        ? 0
                        : 1;
    auto const_expr = std::move(addition.GetChildrenMutable()[const_idx]);
    auto main_expr = std::move(addition.GetChildrenMutable()[1 - const_idx]);

    // Turn SUM(x + C) into SUM(x)
    sum.GetChildrenMutable()[0] = main_expr->Copy();

    additional_expressions.push_back(std::move(const_expr));
    return main_expr;
  }

  std::unique_ptr<Expression> CreateProjectionExpression(
    Optimizer& optimizer, const LogicalType& aggr_type,
    std::unique_ptr<Expression> aggr_ref,
    std::vector<std::unique_ptr<Expression>> additional_expressions)
    const final {
    // SUM(x) + C * COUNT(x): additional_expressions[0] is the const,
    // additional_expressions[1] is COUNT(x) ref
    auto cast_const = BoundCastExpression::AddCastToType(
      optimizer.context, std::move(additional_expressions[0]), aggr_type);
    auto cast_count = BoundCastExpression::AddCastToType(
      optimizer.context, std::move(additional_expressions[1]), aggr_type);
    auto multiply = optimizer.BindScalarFunction("*", std::move(cast_count),
                                                 std::move(cast_const));
    return optimizer.BindScalarFunction("+", std::move(aggr_ref),
                                        std::move(multiply));
  }

 private:
  static constexpr std::string_view kFunctions[] = {"sum"};
  static constexpr std::string_view kPlus[] = {"+"};
  static constexpr ExpressionPattern kOperands[] = {
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT),
     .type = {.is = TypePattern::Is::PlainInteger64}},
    {.is = ExpressionPattern::Is::Stable},
  };
  static constexpr ExpressionPattern kArgument[] = {
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION),
     .functions = kPlus,
     .children = kOperands,
     .match = ExpressionPattern::Children::SomeInAnyOrder,
     .type = {.is = TypePattern::Is::Integral}},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_AGGREGATE),
    .functions = kFunctions,
    .children = kArgument,
    .match = ExpressionPattern::Children::All,
  };
};

//! list(expr ORDER BY expr <sense> <nulls>) => list_sort(list(expr), <sense>,
//! <nulls>)
class ListRewriteRule final : public AggregateRewriteRule {
 public:
  constexpr ListRewriteRule() : AggregateRewriteRule{kPattern} {}

  bool Takes(const BoundAggregateExpression& aggregate) const final {
    const auto& order_bys = aggregate.GetOrderBys();
    const auto& arguments = aggregate.GetChildren();
    if (!order_bys || order_bys->orders.size() != 1 || arguments.size() != 1) {
      return false;
    }
    const auto& key = *order_bys->orders[0].expression;
    return key.Equals(*arguments[0]) &&
           key.GetReturnType().EqualsIncludingCollation(
             arguments[0]->GetReturnType());
  }

  bool ShouldSkip(const LogicalAggregate& aggr) const final { return false; }

  std::unique_ptr<Expression> Rewrite(
    Optimizer& optimizer, std::unique_ptr<Expression>& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    std::vector<std::unique_ptr<Expression>>& additional_expressions)
    const final;

  std::unique_ptr<Expression> CreateProjectionExpression(
    Optimizer& optimizer, const LogicalType&,
    std::unique_ptr<Expression> aggr_ref,
    std::vector<std::unique_ptr<Expression>> addnl) const final {
    return optimizer.BindScalarFunction("list_sort", std::move(aggr_ref),
                                        std::move(addnl[0]),
                                        std::move(addnl[1]));
  }

 private:
  static constexpr std::string_view kFunctions[] = {"list"};
  static constexpr ExpressionPattern kArgument[] = {
    {.is = ExpressionPattern::Is::Stable},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_AGGREGATE),
    .functions = kFunctions,
    .children = kArgument,
    .match = ExpressionPattern::Children::All,
  };
};

std::unique_ptr<Expression> ListRewriteRule::Rewrite(
  Optimizer& optimizer, std::unique_ptr<Expression>& expr,
  std::vector<std::reference_wrapper<Expression>>& bindings,
  std::vector<std::unique_ptr<Expression>>& additional_expressions) const {
  auto& aggr = downCast<BoundAggregateExpression>(bindings[0].get());

  auto& order_bys = aggr.GetOrderBysMutable();
  auto& order_by = order_bys->orders[0];

  auto sense = std::make_unique<BoundConstantExpression>(
    magic_enum::enum_name(order_by.type));
  auto nulls = std::make_unique<BoundConstantExpression>(
    magic_enum::enum_name(order_by.null_order));

  additional_expressions.emplace_back(std::move(sense));
  additional_expressions.emplace_back(std::move(nulls));

  order_bys.reset();
  aggr.FunctionMutable().SetNeedsOrder(false);

  return nullptr;
}

//! Does the actual rewriting
class AggregateFunctionRewriterInternal {
 public:
  AggregateFunctionRewriterInternal(Optimizer& optimizer,
                                    const AggregateRewriteRule& rule)
    : optimizer(optimizer), rule(rule) {}

 private:
  struct RewriteInfo {
    idx_t count_idx;
    LogicalType return_type;
    std::vector<std::unique_ptr<Expression>> additional_expressions;
  };

 public:
  void Optimize(std::unique_ptr<LogicalOperator>& op,
                optional_ptr<LogicalOperator> parent = nullptr) {
    if (op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
      RewriteAggregates(op, parent);
    }
    VisitOperator(*op);
  }

 private:
  void VisitOperator(LogicalOperator& op) {
    switch (op.type) {
      case LogicalOperatorType::LOGICAL_UNION:
      case LogicalOperatorType::LOGICAL_EXCEPT:
      case LogicalOperatorType::LOGICAL_INTERSECT:
      case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
      case LogicalOperatorType::LOGICAL_PROJECTION: {
        AggregateFunctionRewriterInternal rewriter(optimizer, rule);
        rewriter.StandardVisitOperator(op);
        return;
      }
      default:
        break;
    }
    StandardVisitOperator(op);
  }

  void StandardVisitOperator(LogicalOperator& op) {
    for (auto& child : op.children) {
      Optimize(child, op);
    }
    RebindColumns(op, aggregate_map);
  }

  void RewriteAggregates(std::unique_ptr<LogicalOperator>& op,
                         optional_ptr<LogicalOperator> parent) {
    auto& aggr = downCast<LogicalAggregate>(*op);
    if (rule.ShouldSkip(aggr)) {
      return;
    }
    const idx_t aggr_count = aggr.expressions.size();

    irs::containers::FlatHashMap<idx_t, RewriteInfo> rewrites;
    expression_map_t<idx_t> counts;
    for (idx_t i = 0; i < aggr_count; ++i) {
      auto& expr = aggr.expressions[i];
      std::vector<std::reference_wrapper<Expression>> bindings;
      const auto& aggregate = downCast<BoundAggregateExpression>(*expr);
      if (aggregate.StateExportMode() ==
            AggregateStateExportMode::STATE_EXPORT ||
          !rule.Takes(aggregate) || !rule.pattern.Match(*expr, bindings)) {
        continue;
      }

      RewriteInfo rewrite_info;
      rewrite_info.return_type = expr->GetReturnType();
      auto count_arg = rule.Rewrite(optimizer, expr, bindings,
                                    rewrite_info.additional_expressions);
      rewrite_info.count_idx = aggr.expressions.size();
      if (count_arg) {
        const auto [known, added] =
          counts.try_emplace(ExpressionKey{*count_arg}, rewrite_info.count_idx);
        if (!added) {
          rewrite_info.count_idx = known->second;
          rewrites.emplace(i, std::move(rewrite_info));
          continue;
        }
      }

      // Add COUNT([x]) to the aggregate list - the count set holds both the
      // unary count and count_star
      FunctionBinder function_binder(optimizer.context);
      std::vector<std::unique_ptr<Expression>> count_args;
      std::vector<LogicalType> count_arg_types;
      if (count_arg) {
        count_arg_types.push_back(count_arg->GetReturnType());
        count_args.push_back(std::move(count_arg));
      }
      auto count_fun = GetBuiltinAggregateFunction(
        optimizer.context, CountFun::Name, count_arg_types);
      auto count_aggr = function_binder.BindAggregateFunction(
        std::move(count_fun), std::move(count_args), nullptr,
        AggregateType::NON_DISTINCT);

      rewrites.emplace(i, std::move(rewrite_info));
      aggr.expressions.push_back(std::move(count_aggr));
    }

    if (rewrites.empty()) {
      return;
    }

    const auto group_count = aggr.groups.size();
    std::vector<std::unique_ptr<Expression>> projection_expressions;
    projection_expressions.reserve(group_count + aggr_count +
                                   aggr.grouping_functions.size());
    projection_expressions.resize(group_count);
    for (idx_t i = 0; i < aggr_count; i++) {
      const auto rewrite_entry = rewrites.find(i);
      if (rewrite_entry == rewrites.end()) {
        projection_expressions.emplace_back();
        continue;
      }
      ColumnBinding aggregate_binding(aggr.aggregate_index, ProjectionIndex(i));
      auto aggr_ref = std::make_unique<BoundColumnRefExpression>(
        aggr.expressions[i]->GetReturnType(), aggregate_binding);

      auto& rewrite_info = rewrite_entry->second;
      ColumnBinding count_binding(aggr.aggregate_index,
                                  ProjectionIndex(rewrite_info.count_idx));
      auto count_ref = std::make_unique<BoundColumnRefExpression>(
        aggr.expressions[rewrite_info.count_idx]->GetReturnType(),
        count_binding);

      rewrite_info.additional_expressions.push_back(std::move(count_ref));
      projection_expressions.push_back(rule.CreateProjectionExpression(
        optimizer, rewrite_info.return_type, std::move(aggr_ref),
        std::move(rewrite_info.additional_expressions)));
    }
    if (LogicalProjection::TryInline(
          parent, std::span(projection_expressions).subspan(group_count),
          aggr.aggregate_index)) {
      return;
    }

    // Push a projection that re-computes the original result expressions
    auto proj_index = optimizer.binder.GenerateTableIndex();

    // Pass group bindings through and register them in the aggregate_map
    for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
      ColumnBinding aggregate_binding(aggr.group_index,
                                      ProjectionIndex(group_idx));
      aggregate_map[aggregate_binding] =
        ColumnBinding(proj_index, ProjectionIndex(group_idx));
      projection_expressions[group_idx] =
        std::make_unique<BoundColumnRefExpression>(
          aggr.groups[group_idx]->GetReturnType(), aggregate_binding);
    }
    for (idx_t i = 0; i < aggr_count; i++) {
      ColumnBinding aggregate_binding(aggr.aggregate_index, ProjectionIndex(i));
      aggregate_map[aggregate_binding] =
        ColumnBinding(proj_index, ProjectionIndex(group_count + i));
      auto& expression = projection_expressions[group_count + i];
      if (!expression) {
        // Not rewritten -- pass through as-is
        expression = std::make_unique<BoundColumnRefExpression>(
          aggr.expressions[i]->GetReturnType(), aggregate_binding);
      }
    }

    // Pass grouping-function bindings through after the original aggregates.
    // Any helper aggregates added by the rewrite remain private to this
    // projection.
    for (idx_t grouping_idx = 0; grouping_idx < aggr.grouping_functions.size();
         grouping_idx++) {
      ColumnBinding grouping_binding(aggr.groupings_index,
                                     ProjectionIndex(grouping_idx));
      aggregate_map[grouping_binding] = ColumnBinding(
        proj_index, ProjectionIndex(group_count + aggr_count + grouping_idx));
      projection_expressions.push_back(
        std::make_unique<BoundColumnRefExpression>(LogicalType::BIGINT,
                                                   grouping_binding));
    }

    auto proj = std::make_unique<LogicalProjection>(
      proj_index, std::move(projection_expressions));
    proj->PutOnTopOf(std::move(op));
    op = std::move(proj);
  }

 private:
  Optimizer& optimizer;
  const AggregateRewriteRule& rule;
  column_binding_map_t<ColumnBinding> aggregate_map;
};

void AggregateFunctionRewriter::Optimize(std::unique_ptr<LogicalOperator>& op) {
  if (!RewriteAggregateCallbacks(optimizer, op)) {
    return;
  }
  static constexpr AvgRewriteRule kAvg;
  static constexpr SumRewriteRule kSum;
  static constexpr ListRewriteRule kList;
  // Run each rule as an independent pass so that transformations by an earlier
  // rule affect later rules
  for (const auto* rule : std::initializer_list<const AggregateRewriteRule*>{
         &kAvg, &kSum, &kList}) {
    AggregateFunctionRewriterInternal rewriter(optimizer, *rule);
    rewriter.Optimize(op);
  }
}

}  // namespace duckdb
