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

#include "server/optimizer/expression_rewriter.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/time/clock.h>

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <span>
#include <string_view>
#include <tuple>
#include <utility>

#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/lambda_functions.hpp"
#include "server/function/scalar/generic/common.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/optimizer/rule/arithmetic_simplification.hpp"
#include "server/optimizer/rule/case_simplification.hpp"
#include "server/optimizer/rule/comparison_simplification.hpp"
#include "server/optimizer/rule/concat_flattening.hpp"
#include "server/optimizer/rule/conjunction_simplification.hpp"
#include "server/optimizer/rule/constant_folding.hpp"
#include "server/optimizer/rule/contains_to_in_clause.hpp"
#include "server/optimizer/rule/date_part_simplification.hpp"
#include "server/optimizer/rule/distinct_aggregate.hpp"
#include "server/optimizer/rule/distributivity.hpp"
#include "server/optimizer/rule/empty_needle_removal.hpp"
#include "server/optimizer/rule/enum_comparison.hpp"
#include "server/optimizer/rule/equal_or_null_simplification.hpp"
#include "server/optimizer/rule/in_clause_simplification.hpp"
#include "server/optimizer/rule/invoke_inlining.hpp"
#include "server/optimizer/rule/join_dependent_filter.hpp"
#include "server/optimizer/rule/least_greatest_simplification.hpp"
#include "server/optimizer/rule/like_optimizations.hpp"
#include "server/optimizer/rule/list_comprehension_rewrite.hpp"
#include "server/optimizer/rule/list_extract_list_value_folding.hpp"
#include "server/optimizer/rule/list_transform_unrolling.hpp"
#include "server/optimizer/rule/monotone_predicate.hpp"
#include "server/optimizer/rule/monotone_preimage.hpp"
#include "server/optimizer/rule/move_constants.hpp"
#include "server/optimizer/rule/not_comparison_simplification.hpp"
#include "server/optimizer/rule/not_conjunction_simplification.hpp"
#include "server/optimizer/rule/ordered_aggregate.hpp"
#include "server/optimizer/rule/predicate_factoring.hpp"
#include "server/optimizer/rule/regex_optimizations.hpp"
#include "server/optimizer/rule/string_prefix.hpp"
#include "server/optimizer/rule/struct_extract_struct_pack_folding.hpp"
#include "server/optimizer/rule/timestamp_comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/operator/filter.hpp"

namespace duckdb {
namespace {

using RuleMask = uint64_t;

using Rules = std::tuple<
  ConstantFoldingRule, ConcatFlatteningRule, StructExtractStructPackFoldingRule,
  ListExtractListValueFoldingRule, InvokeInliningRule,
  ListTransformUnrollingRule, DistributivityRule, ArithmeticSimplificationRule,
  LeastGreatestSimplificationRule, CaseSimplificationRule,
  ConjunctionSimplificationRule, DatePartSimplificationRule,
  MonotonePredicateRule, ComparisonSimplificationRule,
  RowComparisonSimplificationRule, InClauseSimplificationRule,
  InEnumSimplificationRule, EnumCompareSimplificationRule,
  EqualOrNullSimplification, MoveConstantsRule, MoveUnaryMinusRule,
  MonotonePreimageRule, LikeOptimizationRule, StringPrefixRule, InstrPrefixRule,
  OrderedAggregateOptimizer, DistinctAggregateOptimizer,
  DistinctWindowedOptimizer, RegexOptimizationRule, RegexpReplaceExtractRule,
  EmptyNeedleRemovalRule, EmptyConcatRemovalRule, NoopReplaceRemovalRule,
  EnumComparisonRule, JoinDependentFilterRule, TimeStampComparison,
  PredicateFactoringRule, ListComprehensionRewriteRule, ContainsToInClauseRule,
  NotComparisonSimplificationRule, NotConjunctionSimplificationRule>;

constexpr Rules kRules;

constexpr auto kOrdered = std::apply(
  [](const auto&... rule) {
    return std::array<const Rule*, sizeof...(rule)>{&rule...};
  },
  kRules);

consteval size_t CountFunctions() {
  size_t count = 0;
  for (const auto* rule : kOrdered) {
    count += rule->Pattern().functions.size();
  }
  return count;
}

class RuleIndex final {
 public:
  consteval RuleIndex() {
    static_assert(kOrdered.size() <= std::numeric_limits<RuleMask>::digits);
    for (size_t i = 0; i < kOrdered.size(); ++i) {
      const auto rule = RuleMask{1} << i;
      const auto& pattern = kOrdered[i]->Pattern();
      for (size_t kind = 0; kind < _of_class.size(); ++kind) {
        if (pattern.FitsClass(static_cast<ExpressionClass>(kind))) {
          _of_class[kind] |= rule;
        }
      }
      if (pattern.types.empty()) {
        for (auto& rules : _of_type) {
          rules |= rule;
        }
      }
      for (const auto type : pattern.types) {
        _of_type[std::to_underlying(type)] |= rule;
      }
      if (pattern.functions.empty()) {
        _of_any_function |= rule;
      }
      for (const auto name : pattern.functions) {
        AddFunction(name, rule);
      }
    }
    absl::c_sort(
      std::span{_of_function}.first(_functions),
      [](const OfFunction& a, const OfFunction& b) { return a.name < b.name; });
  }

  RuleMask RulesFor(const Expression& expr) const {
    const auto rules =
      _of_class[std::to_underlying(expr.GetExpressionClass())] &
      _of_type[std::to_underlying(expr.GetExpressionType())];
    if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
      return rules;
    }
    const std::string_view name =
      downCast<BoundFunctionExpression>(expr).Function().GetPrimaryName();
    const auto known = std::span{_of_function}.first(_functions);
    const auto it = absl::c_lower_bound(
      known, name, [](const OfFunction& function, std::string_view sought) {
        return function.name < sought;
      });
    return rules &
           (it != known.end() && it->name == name ? _of_any_function | it->rules
                                                  : _of_any_function);
  }

 private:
  struct OfFunction {
    std::string_view name;
    RuleMask rules = 0;
  };

  consteval void AddFunction(std::string_view name, RuleMask rule) {
    for (auto& known : std::span{_of_function}.first(_functions)) {
      if (known.name == name) {
        known.rules |= rule;
        return;
      }
    }
    _of_function[_functions++] = {name, rule};
  }

  std::array<RuleMask, 64> _of_class{};
  std::array<RuleMask, 256> _of_type{};
  std::array<OfFunction, CountFunctions()> _of_function;
  size_t _functions = 0;
  RuleMask _of_any_function = 0;
};

constexpr RuleIndex kIndex;

}  // namespace

bool ExpressionRewriter::ApplyRule(LogicalOperator& op,
                                   std::unique_ptr<Expression>& expr,
                                   bool is_root) {
  for (auto left = kIndex.RulesFor(*expr); left != 0; left &= left - 1) {
    const auto& rule = *kOrdered[std::countr_zero(left)];
    _bindings.clear();
    if (!rule.Pattern().MatchIndexed(*expr, _bindings)) {
      continue;
    }
    // the rule matches! try to apply it
    bool rule_made_change = false;
#ifdef D_ASSERT_IS_ENABLED
    auto return_type = expr->GetReturnType();
#endif
    auto result = rule.Apply(*this, op, _bindings, rule_made_change, is_root);
    if (result) {
      D_ASSERT(result->GetReturnType() != return_type ||
               result->GetReturnType().EqualsIncludingCollation(return_type));
      // the base node changed: the rule applied changes
      if (expr->HasAlias()) {
        result->SetAlias(expr->GetAlias());
      }
      if ((expr->GetRewriteGuard() == RewriteGuard::SCORED ||
           expr->GetRewriteGuard() == RewriteGuard::DERIVED) &&
          result->GetRewriteGuard() == RewriteGuard::NONE) {
        result->SetRewriteGuard(expr->GetRewriteGuard());
      }
      expr = std::move(result);
      return true;
    }
    if (rule_made_change) {
      return true;
    }
    // else nothing changed, continue to the next rule
  }
  return false;
}

std::unique_ptr<Expression> ExpressionRewriter::ApplyRules(
  LogicalOperator& op, std::unique_ptr<Expression> expr, bool& changes_made,
  bool is_root) {
  auto stack = std::exchange(_stack, {});
  const absl::Cleanup keep = [&] {
    stack.clear();
    _stack = std::move(stack);
  };
  stack.push_back(
    {.place = &expr, .is_root = is_root, .in_root_conjunction = is_root});

  while (!stack.empty()) {
    SDB_IF_FAILURE("slow_expression_rewrite") {
      absl::SleepFor(absl::Milliseconds(1));
    }
    context.InterruptCheck();
    auto& frame = stack.back();
    auto& current_expr = *frame.place;
    D_ASSERT(current_expr);
    if (!frame.children_visited) {
      frame.children_visited = true;
      frame.child_throws = false;
      frame.child_not_foldable = false;
      // Rewrite the subtree bottom-up so parent rules see already-simplified
      // children.
      const bool in_root_conjunction =
        frame.in_root_conjunction && current_expr->GetExpressionClass() ==
                                       ExpressionClass::BOUND_CONJUNCTION;
      const auto first_child = stack.size();
      ExpressionIterator::EnumerateChildren(
        *current_expr, [&](std::unique_ptr<Expression>& child) {
          stack.push_back({
            .place = &child,
            .parent = first_child - 1,
            .in_root_conjunction = in_root_conjunction,
          });
        });
      std::reverse(stack.begin() + static_cast<ptrdiff_t>(first_child),
                   stack.end());
      continue;
    }
    if (RewriteLambdaBody(op, *current_expr)) {
      changes_made = true;
    }
    auto* parent =
      frame.parent.IsValid() ? &stack[frame.parent.GetIndex()] : nullptr;
    current_parent = parent ? parent->place->get() : nullptr;
    in_root_conjunction = frame.in_root_conjunction;
    child_throws = frame.child_throws;
    child_not_foldable = frame.child_not_foldable;
    throws = false;
    not_foldable = false;
    if (ApplyRule(op, current_expr, frame.is_root)) {
      changes_made = true;
      frame.children_visited = false;
      continue;
    }
    if (parent) {
      parent->child_throws |= throws;
      parent->child_not_foldable |= not_foldable;
    }
    stack.pop_back();
  }
  return expr;
}

bool ExpressionRewriter::RewriteLambdaBody(LogicalOperator& op,
                                           Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& function = downCast<BoundFunctionExpression>(expr);
  if (!function.Function().HasBindLambdaCallback()) {
    return false;
  }
  auto& children = function.GetChildrenMutable();
  auto child =
    absl::c_find_if(children, [](const std::unique_ptr<Expression>& child) {
      return child->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA;
    });
  D_ASSERT(child != children.end());
  auto& lambda = downCast<BoundLambdaExpression>(**child);
  bool changed = false;
  std::shared_ptr<Expression> body =
    ApplyRules(op, lambda.LambdaExpr()->Copy(), changed);
  if (!changed) {
    return false;
  }
  lambda.SetLambdaExpr(body);
  downCast<LambdaFunctionData>(*function.BindInfoMutable())
    .SetLambdaExpression(std::move(body));
  return true;
}

std::unique_ptr<Expression> ExpressionRewriter::ConstantOrNull(
  ClientContext& context, std::unique_ptr<Expression> child, Value value) {
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(child));
  return ConstantOrNull(context, std::move(children), std::move(value));
}

std::unique_ptr<Expression> ExpressionRewriter::ConstantOrNull(
  ClientContext& context, std::vector<std::unique_ptr<Expression>> children,
  Value value) {
  const auto type = value.type();
  children.insert(children.begin(),
                  std::make_unique<BoundConstantExpression>(std::move(value)));
  auto bound = BindBuiltinScalarExpression(context, ConstantOrNullFun::Name,
                                           std::move(children));
  if (bound->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    return std::make_unique<BoundConstantExpression>(Value{type});
  }
  return bound;
}

void ExpressionRewriter::VisitOperator(LogicalOperator& op) {
  VisitOperatorChildren(op);
  this->op = &op;

  if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
    // For FILTER we want to ensure we always visit the split predicates
    // Rewrites can add more predicates, so we need to loop
    auto& filter = downCast<LogicalFilter>(op);
    for (auto& expression : filter.expressions) {
      InvokeInliningRule::InlinePredicate(expression);
    }
    idx_t visited_until = 0;
    do {
      for (idx_t i = visited_until; i < filter.expressions.size(); i++) {
        VisitExpression(&filter.expressions[i]);
      }
      visited_until = filter.expressions.size();
    } while (LogicalFilter::SplitPredicates(filter.expressions));
  } else {
    VisitOperatorExpressions(op);
  }
}

void ExpressionRewriter::VisitOperatorWithoutDerivation(LogicalOperator& op) {
  derives_filters = false;
  absl::Cleanup restore = [&] { derives_filters = true; };
  VisitOperator(op);
}

void ExpressionRewriter::VisitExpression(
  std::unique_ptr<Expression>* expression) {
  bool changes_made = false;
  *expression = ApplyRules(*op, std::move(*expression), changes_made, true);
  current_parent = nullptr;
}

}  // namespace duckdb
