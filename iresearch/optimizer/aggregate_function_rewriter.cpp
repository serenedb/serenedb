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

#include "iresearch/optimizer/aggregate_function_rewriter.hpp"

#include "iresearch/function/aggregate/distributive_function_utils.hpp"
#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/optimizer/aggregate_rewrite.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static void RewriteAggregateCallbacks(Optimizer& optimizer,
                                      std::unique_ptr<LogicalOperator>& op) {
  if (op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    auto& aggregate_op = downCast<LogicalAggregate>(*op);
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
    RewriteAggregateCallbacks(optimizer, child);
  }
}

class AggregateRewriteRule {
 public:
  explicit AggregateRewriteRule(Optimizer& optimizer_p)
    : optimizer(optimizer_p) {}
  virtual ~AggregateRewriteRule() = default;

 public:
  virtual bool ShouldSkip(const LogicalAggregate& aggr) const = 0;
  virtual std::unique_ptr<Expression> Rewrite(
    std::unique_ptr<Expression>& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    std::vector<std::unique_ptr<Expression>>& additional_expressions) = 0;
  virtual std::unique_ptr<Expression> CreateProjectionExpression(
    const LogicalType& aggr_type, std::unique_ptr<Expression> aggr_ref,
    std::vector<std::unique_ptr<Expression>> additional_expressions) = 0;

 public:
  Optimizer& optimizer;
  std::unique_ptr<ExpressionMatcher> matcher;
};

static std::unique_ptr<SetTypesMatcher> GetSmallIntegerTypesMatcher() {
  std::vector<LogicalType> types{
    LogicalTypeId::TINYINT,  LogicalTypeId::SMALLINT, LogicalTypeId::INTEGER,
    LogicalTypeId::BIGINT,   LogicalTypeId::UTINYINT, LogicalTypeId::USMALLINT,
    LogicalTypeId::UINTEGER, LogicalTypeId::UBIGINT};
  return std::make_unique<SetTypesMatcher>(std::move(types));
}

//! AVG(x) -> SUM(x) / COUNT(x)
class AvgRewriteRule : public AggregateRewriteRule {
 public:
  explicit AvgRewriteRule(Optimizer& optimizer)
    : AggregateRewriteRule(optimizer) {
    auto op = std::make_unique<AggregateExpressionMatcher>();
    op->function = std::make_unique<SpecificFunctionMatcher>("avg");
    op->type = std::make_unique<NumericTypeMatcher>();
    op->policy = SetMatcher::Policy::ORDERED;
    auto child_matcher = std::make_unique<StableExpressionMatcher>();
    child_matcher->type = std::make_unique<NumericTypeMatcher>();
    op->matchers.push_back(std::move(child_matcher));
    matcher = std::move(op);
  }

 public:
  bool ShouldSkip(const LogicalAggregate& aggr) const override {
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
    std::unique_ptr<Expression>& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    std::vector<std::unique_ptr<Expression>>& additional_expressions) override {
    FunctionBinder function_binder(optimizer.context);

    // Move the child out of AVG(x)
    auto avg_child = std::move(downCast<BoundAggregateExpression>(bindings[0]
                                 .get())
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
    const LogicalType& return_type, std::unique_ptr<Expression> aggr_ref,
    std::vector<std::unique_ptr<Expression>> additional_expressions) override {
    return optimizer.BindScalarFunction("/", std::move(aggr_ref),
                                        std::move(additional_expressions[0]));
  }
};

//! SUM(x + C) -> SUM(x) + C * COUNT(x)
class SumRewriteRule : public AggregateRewriteRule {
 public:
  explicit SumRewriteRule(Optimizer& optimizer)
    : AggregateRewriteRule(optimizer) {
    // Match SUM(x + C) or SUM(C + x) on integer types
    auto op = std::make_unique<AggregateExpressionMatcher>();
    op->function = std::make_unique<SpecificFunctionMatcher>("sum");
    op->policy = SetMatcher::Policy::UNORDERED;

    auto arithmetic = std::make_unique<FunctionExpressionMatcher>();
    arithmetic->function = std::make_unique<SpecificFunctionMatcher>("+");
    arithmetic->type = std::make_unique<IntegerTypeMatcher>();
    auto child_constant_matcher = std::make_unique<ConstantExpressionMatcher>();
    auto child_expression_matcher = std::make_unique<StableExpressionMatcher>();
    child_constant_matcher->type = GetSmallIntegerTypesMatcher();
    child_expression_matcher->type = GetSmallIntegerTypesMatcher();
    arithmetic->matchers.push_back(std::move(child_constant_matcher));
    arithmetic->matchers.push_back(std::move(child_expression_matcher));
    arithmetic->policy = SetMatcher::Policy::SOME;
    op->matchers.push_back(std::move(arithmetic));

    matcher = std::move(op);
  }

 public:
  bool ShouldSkip(const LogicalAggregate& aggr) const override {
    // This can probably be relaxed to be the same check as AvgRewriteRule,
    // but behaviour (for now) is the same as the old SumRewriterOptimizer
    return !aggr.groups.empty();
  }

  std::unique_ptr<Expression> Rewrite(
    std::unique_ptr<Expression>&,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    std::vector<std::unique_ptr<Expression>>& additional_expressions) override {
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
    const LogicalType& aggr_type, std::unique_ptr<Expression> aggr_ref,
    std::vector<std::unique_ptr<Expression>> additional_expressions) override {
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
};

//! list(expr ORDER BY expr <sense> <nulls>) => list_sort(list(expr), <sense>,
//! <nulls>)
class BindingMatcher : public ExpressionMatcher {
 public:
  explicit BindingMatcher(idx_t binding_idx)
    : ExpressionMatcher(ExpressionClass::INVALID), binding_idx(binding_idx) {}

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) override {
    if (!expr.Equals(bindings[binding_idx])) {
      return false;
    }
    bindings.push_back(expr);
    return true;
  }

  const idx_t binding_idx;
};

class OrderedAggregateMatcher : public ExpressionMatcher {
 public:
  OrderedAggregateMatcher()
    : ExpressionMatcher(ExpressionClass::BOUND_AGGREGATE) {}

  bool Match(
    Expression& expr_p,
    std::vector<std::reference_wrapper<Expression>>& bindings) override {
    if (!ExpressionMatcher::Match(expr_p, bindings)) {
      return false;
    }
    auto& expr = downCast<BoundAggregateExpression>(expr_p);
    // don't rewrite state-export aggregates - list(x ORDER BY x) EXPORT_STATE
    // would become list_sort(list(x) EXPORT_STATE, ...), which cannot bind
    // list_sort on the AGGREGATE_STATE result
    if (expr.StateExportMode() == AggregateStateExportMode::STATE_EXPORT) {
      return false;
    }
    if (!FunctionMatcher::Match(function, expr.Function().GetName())) {
      return false;
    }
    if (!SetMatcher::Match(matchers, expr.GetChildrenMutable(), bindings,
                           policy)) {
      return false;
    }
    if (!expr.GetOrderBys() && !order_bys.empty()) {
      return false;
    }
    if (order_bys.size() != expr.GetOrderBys()->orders.size()) {
      return false;
    }
    for (idx_t i = 0; i < order_bys.size(); ++i) {
      if (!order_bys[i]->Match(*expr.GetOrderBys()->orders[i].expression,
                               bindings)) {
        return false;
      }
    }
    return true;
  }

  //! The matchers for the child expressions
  std::vector<std::unique_ptr<ExpressionMatcher>> matchers;
  //! The function name to match
  std::unique_ptr<FunctionMatcher> function;
  //! The set matcher matching policy to use
  SetMatcher::Policy policy;
  //! The matchers for the order by expressions
  std::vector<std::unique_ptr<ExpressionMatcher>> order_bys;
};

class ListRewriteRule : public AggregateRewriteRule {
 public:
  explicit ListRewriteRule(Optimizer& optimizer)
    : AggregateRewriteRule(optimizer) {
    auto op = std::make_unique<OrderedAggregateMatcher>();
    op->function = std::make_unique<SpecificFunctionMatcher>("list");
    op->policy = SetMatcher::Policy::ORDERED;
    op->matchers.push_back(std::make_unique<StableExpressionMatcher>());
    op->order_bys.emplace_back(std::make_unique<BindingMatcher>(idx_t(1)));

    matcher = std::move(op);
  }

  bool ShouldSkip(const LogicalAggregate& aggr) const override { return false; }

  std::unique_ptr<Expression> Rewrite(
    std::unique_ptr<Expression>& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings,
    std::vector<std::unique_ptr<Expression>>& additional_expressions) override;

  std::unique_ptr<Expression> CreateProjectionExpression(
    const LogicalType&, std::unique_ptr<Expression> aggr_ref,
    std::vector<std::unique_ptr<Expression>> addnl) override {
    return optimizer.BindScalarFunction("list_sort", std::move(aggr_ref),
                                        std::move(addnl[0]),
                                        std::move(addnl[1]));
  }
};

std::unique_ptr<Expression> ListRewriteRule::Rewrite(
  std::unique_ptr<Expression>& expr,
  std::vector<std::reference_wrapper<Expression>>& bindings,
  std::vector<std::unique_ptr<Expression>>& additional_expressions) {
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

  return nullptr;
}

//! Internal LogicalOperatorVisitor that does the actual rewriting
class AggregateFunctionRewriterInternal : public LogicalOperatorVisitor {
 public:
  AggregateFunctionRewriterInternal(Optimizer& optimizer,
                                    AggregateRewriteRule& rule)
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

  void VisitOperator(LogicalOperator& op) override {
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

 private:
  void StandardVisitOperator(LogicalOperator& op) {
    for (auto& child : op.children) {
      Optimize(child, op);
    }
    if (!aggregate_map.empty()) {
      VisitOperatorExpressions(op);
    }
  }

  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr, std::unique_ptr<Expression>*) override {
    const auto entry = aggregate_map.find(expr.Binding());
    if (entry != aggregate_map.end()) {
      expr.BindingMutable() = entry->second;
    }
    return nullptr;
  }

  void RewriteAggregates(std::unique_ptr<LogicalOperator>& op,
                         optional_ptr<LogicalOperator> parent) {
    auto& aggr = downCast<LogicalAggregate>(*op);
    if (rule.ShouldSkip(aggr)) {
      return;
    }
    const idx_t aggr_count = aggr.expressions.size();

    irs::containers::NodeHashMap<idx_t, RewriteInfo> rewrites;
    for (idx_t i = 0; i < aggr_count; ++i) {
      auto& expr = aggr.expressions[i];
      std::vector<std::reference_wrapper<Expression>> bindings;
      if (!rule.matcher->Match(*expr, bindings)) {
        continue;
      }

      RewriteInfo rewrite_info;
      rewrite_info.return_type = expr->GetReturnType();
      auto count_arg =
        rule.Rewrite(expr, bindings, rewrite_info.additional_expressions);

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

      rewrite_info.count_idx = aggr.expressions.size();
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
        rewrite_info.return_type, std::move(aggr_ref),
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
    if (op->has_estimated_cardinality) {
      proj->SetEstimatedCardinality(op->estimated_cardinality);
    }
    proj->children.push_back(std::move(op));
    op = std::move(proj);
  }

 private:
  Optimizer& optimizer;
  AggregateRewriteRule& rule;
  column_binding_map_t<ColumnBinding> aggregate_map;
};

AggregateFunctionRewriter::AggregateFunctionRewriter(Optimizer& optimizer)
  : optimizer(optimizer) {
  rules.push_back(std::make_unique<AvgRewriteRule>(optimizer));
  rules.push_back(std::make_unique<SumRewriteRule>(optimizer));
  rules.push_back(std::make_unique<ListRewriteRule>(optimizer));
}

AggregateFunctionRewriter::~AggregateFunctionRewriter() = default;

void AggregateFunctionRewriter::Optimize(std::unique_ptr<LogicalOperator>& op) {
  RewriteAggregateCallbacks(optimizer, op);
  // Run each rule as an independent pass so that transformations by an earlier
  // rule affect later rules
  for (auto& rule : rules) {
    AggregateFunctionRewriterInternal rewriter(optimizer, *rule);
    rewriter.Optimize(op);
  }
}

}  // namespace duckdb
