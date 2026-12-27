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

#include "iresearch/optimizer/expression_rewriter.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/time/clock.h>

#include <bit>
#include <limits>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/lambda_functions.hpp"
#include "iresearch/function/scalar/generic_common.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/optimizer/rule/contains_to_in_clause.hpp"
#include "iresearch/optimizer/rule/distinct_aggregate_optimizer.hpp"
#include "iresearch/optimizer/rule/empty_needle_removal.hpp"
#include "iresearch/optimizer/rule/equal_or_null_simplification.hpp"
#include "iresearch/optimizer/rule/in_clause_simplification.hpp"
#include "iresearch/optimizer/rule/join_dependent_filter.hpp"
#include "iresearch/optimizer/rule/list.hpp"
#include "iresearch/optimizer/rule/monotone_preimage.hpp"
#include "iresearch/optimizer/rule/predicate_factoring.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

struct RewriteFrame {
  std::reference_wrapper<std::unique_ptr<Expression>> expr;
  bool is_root;
  bool in_root_conjunction;
  bool children_visited;
  optional_ptr<Expression> parent;
  optional_idx parent_frame;
  bool child_throws = false;
  bool child_not_foldable = false;
};

namespace {

class RuleIndex {
 public:
  static const RuleIndex& Get() {
    static const RuleIndex index;
    return index;
  }

  const Rule& At(int position) const { return *_rules[position]; }

  uint64_t RulesOf(const Expression& expr) const {
    const auto rules =
      _of_kind.at(Key(expr.GetExpressionClass(), expr.GetExpressionType()));
    if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
      return rules;
    }
    const auto named = _of_function.find(
      downCast<BoundFunctionExpression>(expr).Function().GetName());
    return rules &
           (named == _of_function.end() ? _of_any_function : named->second);
  }

 private:
  RuleIndex() {
    Add<ConstantFoldingRule, ConcatFlatteningRule,
        StructExtractStructPackFoldingRule, ListExtractListValueFoldingRule,
        InvokeInliningRule, ListTransformUnrollingRule, DistributivityRule,
        ArithmeticSimplificationRule, LeastGreatestSimplificationRule,
        CaseSimplificationRule, ConjunctionSimplificationRule,
        DatePartSimplificationRule, MonotonePredicateRule,
        DateTruncSimplificationRule, ComparisonSimplificationRule,
        RowComparisonSimplificationRule, InClauseSimplificationRule,
        InEnumSimplificationRule, EnumCompareSimplificationRule,
        EqualOrNullSimplification, MoveConstantsRule, MoveUnaryMinusRule,
        MonotonePreimageRule, LikeOptimizationRule, StringPrefixRule,
        InstrPrefixRule, OrderedAggregateOptimizer, DistinctAggregateOptimizer,
        DistinctWindowedOptimizer, RegexOptimizationRule,
        RegexpReplaceExtractRule, EmptyNeedleRemovalRule,
        NoopReplaceRemovalRule, EnumComparisonRule, JoinDependentFilterRule,
        TimeStampComparison, PredicateFactoringRule,
        ListComprehensionRewriteRule, ContainsToInClauseRule,
        NotComparisonSimplificationRule, NotConjunctionSimplificationRule>();
    for (const auto expression_class :
         magic_enum::enum_values<ExpressionClass>()) {
      for (const auto expression_type :
           magic_enum::enum_values<ExpressionType>()) {
        const auto rules = Collect([&](const ExpressionMatcher& root) {
          return root.CanMatch(expression_class, expression_type);
        });
        _of_kind.emplace(Key(expression_class, expression_type), rules);
      }
    }
    _of_any_function =
      Collect([](const ExpressionMatcher& root) { return !root.Functions(); });
    for (int position = 0; position < std::ssize(_rules); ++position) {
      if (const auto* functions = At(position).root->Functions()) {
        for (const auto name : functions->Names()) {
          auto& rules =
            _of_function.try_emplace(Identifier{name}, _of_any_function)
              .first->second;
          rules |= uint64_t{1} << position;
        }
      }
    }
  }

  template<typename... RULES>
  void Add() {
    static_assert(sizeof...(RULES) <= std::numeric_limits<uint64_t>::digits);
    _rules.reserve(sizeof...(RULES));
    (_rules.push_back(std::make_unique<RULES>()), ...);
    D_ASSERT(absl::c_all_of(
      _rules, [](const auto& rule) { return rule->root != nullptr; }));
  }

  uint64_t Collect(auto&& matches) const {
    uint64_t rules = 0;
    for (int position = 0; position < std::ssize(_rules); ++position) {
      rules |= uint64_t{matches(*At(position).root)} << position;
    }
    return rules;
  }

  static uint16_t Key(ExpressionClass expression_class,
                      ExpressionType expression_type) {
    return static_cast<uint16_t>(static_cast<uint16_t>(expression_class) << 8 |
                                 static_cast<uint16_t>(expression_type));
  }

  std::vector<std::unique_ptr<const Rule>> _rules;
  irs::containers::FlatHashMap<uint16_t, uint64_t> _of_kind;
  uint64_t _of_any_function = 0;
  identifier_map_t<uint64_t> _of_function;
};

}  // namespace

bool ExpressionRewriter::ApplyRule(LogicalOperator& op,
                                   std::unique_ptr<Expression>& expr,
                                   bool is_root) {
  std::vector<std::reference_wrapper<Expression>> bindings;
  const auto& index = RuleIndex::Get();
  for (auto rules = index.RulesOf(*expr); rules != 0; rules &= rules - 1) {
    const auto& rule = index.At(std::countr_zero(rules));
    bindings.clear();
    if (rule.root->Match(*expr, bindings)) {
      // the rule matches! try to apply it
      bool rule_made_change = false;
#ifdef D_ASSERT_IS_ENABLED
      auto return_type = expr->GetReturnType();
#endif
      auto result = rule.Apply(*this, op, bindings, rule_made_change, is_root);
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
  }
  return false;
}

static void CollectChildren(
  Expression& expr,
  std::vector<std::reference_wrapper<std::unique_ptr<Expression>>>& children) {
  children.clear();
  ExpressionIterator::EnumerateChildren(
    expr,
    [&](std::unique_ptr<Expression>& child) { children.push_back(child); });
}

std::unique_ptr<Expression> ExpressionRewriter::ApplyRules(
  LogicalOperator& op, std::unique_ptr<Expression> expr, bool& changes_made,
  bool is_root) {
  std::vector<RewriteFrame> stack;
  std::vector<std::reference_wrapper<std::unique_ptr<Expression>>> children;
  stack.push_back({expr, is_root, is_root, false});

  while (!stack.empty()) {
    SDB_IF_FAILURE("slow_expression_rewrite") {
      absl::SleepFor(absl::Milliseconds(1));
    }
    context.InterruptCheck();
    auto& frame = stack.back();
    auto& current_expr = frame.expr.get();
    D_ASSERT(current_expr);
    if (!frame.children_visited) {
      frame.children_visited = true;
      frame.child_throws = false;
      frame.child_not_foldable = false;
      // Rewrite the subtree bottom-up so parent rules see already-simplified
      // children.
      CollectChildren(*current_expr, children);
      const auto parent = current_expr.get();
      const optional_idx parent_frame(stack.size() - 1);
      const bool in_root_conjunction =
        frame.in_root_conjunction &&
        parent->GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION;
      for (idx_t i = children.size(); i > 0; i--) {
        stack.push_back({children[i - 1], false, in_root_conjunction, false,
                         parent, parent_frame});
      }
      continue;
    }
    if (RewriteLambdaBody(op, *current_expr)) {
      changes_made = true;
    }
    current_parent = frame.parent;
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
    if (frame.parent_frame.IsValid()) {
      auto& parent_frame = stack[frame.parent_frame.GetIndex()];
      parent_frame.child_throws |= throws;
      parent_frame.child_not_foldable |= not_foldable;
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
  children.insert(children.begin(),
                  std::make_unique<BoundConstantExpression>(std::move(value)));
  // the bind of constant_or_null derives the return type and the bind data from
  // the leading constant
  return BindBuiltinScalarFunction(context, ConstantOrNullFun::Name,
                                   std::move(children));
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
