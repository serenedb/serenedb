#include "iresearch/optimizer/expression_rewriter.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/lambda_functions.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/function/scalar/generic_common.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/optimizer/rule/contains_to_in_clause.hpp"
#include "iresearch/optimizer/rule/distinct_aggregate_optimizer.hpp"
#include "iresearch/optimizer/rule/empty_needle_removal.hpp"
#include "iresearch/optimizer/rule/equal_or_null_simplification.hpp"
#include "iresearch/optimizer/rule/in_clause_simplification.hpp"
#include "iresearch/optimizer/rule/join_dependent_filter.hpp"
#include "iresearch/optimizer/rule/list.hpp"
#include "iresearch/optimizer/rule/monotone_preimage.hpp"
#include "iresearch/optimizer/rule/predicate_factoring.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/time/clock.h>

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

template <class... RULES>
static std::vector<std::unique_ptr<const Rule>> MakeRules() {
	std::vector<std::unique_ptr<const Rule>> rules;
	rules.reserve(sizeof...(RULES));
	(rules.push_back(std::make_unique<RULES>()), ...);
	D_ASSERT(absl::c_all_of(rules, [](const auto &rule) { return rule->root != nullptr; }));
	return rules;
}

static const std::vector<std::unique_ptr<const Rule>> &ExpressionRules() {
	static const auto rules =
	    MakeRules<ConstantFoldingRule, ConcatFlatteningRule, StructExtractStructPackFoldingRule,
	              ListExtractListValueFoldingRule, InvokeInliningRule, ListTransformUnrollingRule, DistributivityRule,
	              ArithmeticSimplificationRule, LeastGreatestSimplificationRule, CaseSimplificationRule,
	              ConjunctionSimplificationRule, DatePartSimplificationRule, MonotonePredicateRule,
	              DateTruncSimplificationRule, ComparisonSimplificationRule, RowComparisonSimplificationRule,
	              InClauseSimplificationRule, InEnumSimplificationRule, EnumCompareSimplificationRule,
	              EqualOrNullSimplification, MoveConstantsRule, MoveUnaryMinusRule, MonotonePreimageRule,
	              LikeOptimizationRule, StringPrefixRule, InstrPrefixRule, OrderedAggregateOptimizer,
	              DistinctAggregateOptimizer, DistinctWindowedOptimizer, RegexOptimizationRule,
	              RegexpReplaceExtractRule, EmptyNeedleRemovalRule, NoopReplaceRemovalRule, EnumComparisonRule,
	              JoinDependentFilterRule, TimeStampComparison, PredicateFactoringRule, ListComprehensionRewriteRule,
	              ContainsToInClauseRule, NotComparisonSimplificationRule, NotConjunctionSimplificationRule>();
	return rules;
}

bool ExpressionRewriter::ApplyRule(LogicalOperator &op, std::unique_ptr<Expression> &expr, bool is_root) {
	std::vector<std::reference_wrapper<Expression>> bindings;
	for (auto &rule : RulesFor(*expr)) {
		bindings.clear();
		if (rule.get().root->Match(*expr, bindings)) {
			// the rule matches! try to apply it
			bool rule_made_change = false;
#ifdef D_ASSERT_IS_ENABLED
			auto return_type = expr->GetReturnType();
#endif
			auto result = rule.get().Apply(*this, op, bindings, rule_made_change, is_root);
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

static void CollectChildren(Expression &expr, std::vector<std::reference_wrapper<std::unique_ptr<Expression>>> &children) {
	children.clear();
	ExpressionIterator::EnumerateChildren(expr, [&](std::unique_ptr<Expression> &child) { children.push_back(child); });
}

static std::vector<std::reference_wrapper<const Rule>> SelectRules(ExpressionClass expression_class,
                                                                   ExpressionType expression_type,
                                                                   optional_ptr<const Identifier> function_name) {
	std::vector<std::reference_wrapper<const Rule>> result;
	for (auto &rule : ExpressionRules()) {
		if (rule->root->CanMatch(expression_class, expression_type, function_name)) {
			result.push_back(*rule);
		}
	}
	return result;
}

const ExpressionRewriter::Rules &ExpressionRewriter::RulesFor(const Expression &expr) {
	const auto expression_class = expr.GetExpressionClass();
	const auto expression_type = expr.GetExpressionType();
	auto [rule_set, inserted] = rule_sets.try_emplace(
	    static_cast<uint16_t>(static_cast<uint16_t>(expression_class) << 8 | static_cast<uint16_t>(expression_type)));
	if (expression_class != ExpressionClass::BOUND_FUNCTION) {
		if (inserted) {
			rule_set->second.rules = SelectRules(expression_class, expression_type, nullptr);
		}
		return rule_set->second.rules;
	}
	auto &name = expr.Cast<BoundFunctionExpression>().Function().GetName();
	auto [function_rules, function_inserted] = rule_set->second.function_rules.try_emplace(name);
	if (function_inserted) {
		function_rules->second = SelectRules(expression_class, expression_type, name);
	}
	return function_rules->second;
}

std::unique_ptr<Expression> ExpressionRewriter::ApplyRules(LogicalOperator &op, std::unique_ptr<Expression> expr,
                                                      bool &changes_made, bool is_root) {
	std::vector<RewriteFrame> stack;
	std::vector<std::reference_wrapper<std::unique_ptr<Expression>>> children;
	stack.push_back({expr, is_root, is_root, false});

	while (!stack.empty()) {
		SDB_IF_FAILURE("slow_expression_rewrite") {
			absl::SleepFor(absl::Milliseconds(1));
		}
		context.InterruptCheck();
		auto &frame = stack.back();
		auto &current_expr = frame.expr.get();
		D_ASSERT(current_expr);
		if (!frame.children_visited) {
			frame.children_visited = true;
			frame.child_throws = false;
			frame.child_not_foldable = false;
			// Rewrite the subtree bottom-up so parent rules see already-simplified children.
			CollectChildren(*current_expr, children);
			const auto parent = current_expr.get();
			const optional_idx parent_frame(stack.size() - 1);
			const bool in_root_conjunction =
			    frame.in_root_conjunction && parent->GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION;
			for (idx_t i = children.size(); i > 0; i--) {
				stack.push_back({children[i - 1], false, in_root_conjunction, false, parent, parent_frame});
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
			auto &parent_frame = stack[frame.parent_frame.GetIndex()];
			parent_frame.child_throws |= throws;
			parent_frame.child_not_foldable |= not_foldable;
		}
		stack.pop_back();
	}
	return expr;
}

bool ExpressionRewriter::RewriteLambdaBody(LogicalOperator &op, Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	if (!function.Function().HasBindLambdaCallback()) {
		return false;
	}
	auto &children = function.GetChildrenMutable();
	auto child = absl::c_find_if(children, [](const std::unique_ptr<Expression> &child) {
		return child->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA;
	});
	D_ASSERT(child != children.end());
	auto &lambda = (*child)->Cast<BoundLambdaExpression>();
	bool changed = false;
	std::shared_ptr<Expression> body = ApplyRules(op, lambda.LambdaExpr()->Copy(), changed);
	if (!changed) {
		return false;
	}
	lambda.SetLambdaExpr(body);
	function.BindInfoMutable()->Cast<LambdaFunctionData>().SetLambdaExpression(std::move(body));
	return true;
}

std::unique_ptr<Expression> ExpressionRewriter::ConstantOrNull(ClientContext &context, std::unique_ptr<Expression> child,
                                                          Value value) {
	std::vector<std::unique_ptr<Expression>> children;
	children.push_back(std::move(child));
	return ConstantOrNull(context, std::move(children), std::move(value));
}

std::unique_ptr<Expression> ExpressionRewriter::ConstantOrNull(ClientContext &context,
                                                          std::vector<std::unique_ptr<Expression>> children, Value value) {
	children.insert(children.begin(), std::make_unique<BoundConstantExpression>(std::move(value)));
	// the bind of constant_or_null derives the return type and the bind data from the leading constant
	return BindBuiltinScalarFunction(context, ConstantOrNullFun::Name, std::move(children));
}

void ExpressionRewriter::VisitOperator(LogicalOperator &op) {
	VisitOperatorChildren(op);
	this->op = &op;

	if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		// For FILTER we want to ensure we always visit the split predicates
		// Rewrites can add more predicates, so we need to loop
		auto &filter = op.Cast<LogicalFilter>();
		for (auto &expression : filter.expressions) {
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

void ExpressionRewriter::VisitOperatorWithoutDerivation(LogicalOperator &op) {
	derives_filters = false;
	absl::Cleanup restore = [&] {
		derives_filters = true;
	};
	VisitOperator(op);
}

void ExpressionRewriter::VisitExpression(std::unique_ptr<Expression> *expression) {
	bool changes_made = false;
	*expression = ApplyRules(*op, std::move(*expression), changes_made, true);
	current_parent = nullptr;
}

} // namespace duckdb
