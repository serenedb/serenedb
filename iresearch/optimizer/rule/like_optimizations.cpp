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

#include "iresearch/optimizer/rule/like_optimizations.hpp"

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LikeOptimizationRule::LikeOptimizationRule() {
  // match on a FunctionExpression that has a foldable ConstantExpression
  // we match on LIKE ("~~"), NOT LIKE ("!~~"), GLOB ("~~~"), NOT GLOB ("!~~~"),
  // ILIKE ("~~*"), and NOT ILIKE ("!~~*")
  auto func = std::make_unique<FunctionExpressionMatcher>(
    FunctionMatcher{{"!~~", "~~", "!~~~", "~~~", "~~*", "!~~*"},
                    {LogicalTypeId::ANY, LogicalTypeId::ANY}});
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->matchers.push_back(
    std::make_unique<ConstantExpressionMatcher>(NullConstant::Match));
  func->policy = SetMatcher::Policy::ORDERED;
  root = std::move(func);
}

static bool PatternIsConstant(const std::string& pattern,
                              PatternMatchType match_type) {
  for (idx_t i = 0; i < pattern.size(); i++) {
    if (match_type == PatternMatchType::GLOB) {
      if (pattern[i] == '*' || pattern[i] == '?' || pattern[i] == '[' ||
          pattern[i] == '\\') {
        return false;
      }
    } else {
      if (pattern[i] == '%' || pattern[i] == '_' || pattern[i] == '\\') {
        return false;
      }
    }
  }
  return true;
}

static bool PatternIsPrefix(const std::string& pattern,
                            PatternMatchType match_type) {
  char wildcard_any = match_type == PatternMatchType::GLOB ? '*' : '%';
  idx_t i;
  for (i = pattern.size(); i > 0; i--) {
    if (pattern[i - 1] != wildcard_any) {
      break;
    }
  }
  if (i == pattern.size()) {
    // no trailing wildcard
    // cannot be a prefix
    return false;
  }
  // continue to look in the string
  // if there is a wildcard in the string (besides at the very end) this is not
  // a prefix match
  for (; i > 0; i--) {
    if (match_type == PatternMatchType::GLOB) {
      if (pattern[i - 1] == '*' || pattern[i - 1] == '?' ||
          pattern[i - 1] == '[' || pattern[i - 1] == '\\') {
        return false;
      }
    } else {
      if (pattern[i - 1] == '%' || pattern[i - 1] == '_' ||
          pattern[i - 1] == '\\') {
        return false;
      }
    }
  }
  return true;
}

static bool PatternIsSuffix(const std::string& pattern,
                            PatternMatchType match_type) {
  char wildcard_any = match_type == PatternMatchType::GLOB ? '*' : '%';
  idx_t i;
  for (i = 0; i < pattern.size(); i++) {
    if (pattern[i] != wildcard_any) {
      break;
    }
  }
  if (i == 0) {
    // no leading wildcard
    // cannot be a suffix
    return false;
  }
  // continue to look in the string
  // if there is a wildcard in the string (besides at the beginning) this is not
  // a suffix match
  for (; i < pattern.size(); i++) {
    if (match_type == PatternMatchType::GLOB) {
      if (pattern[i] == '*' || pattern[i] == '?' || pattern[i] == '[' ||
          pattern[i] == '\\') {
        return false;
      }
    } else {
      if (pattern[i] == '%' || pattern[i] == '_' || pattern[i] == '\\') {
        return false;
      }
    }
  }
  return true;
}

static bool PatternIsContains(const std::string& pattern,
                              PatternMatchType match_type) {
  char wildcard_any = match_type == PatternMatchType::GLOB ? '*' : '%';
  idx_t start;
  idx_t end;
  for (start = 0; start < pattern.size(); start++) {
    if (pattern[start] != wildcard_any) {
      break;
    }
  }
  for (end = pattern.size(); end > 0; end--) {
    if (pattern[end - 1] != wildcard_any) {
      break;
    }
  }
  if (start == 0 || end == pattern.size()) {
    // contains requires both a leading AND a trailing wildcard
    return false;
  }
  // check if there are any other special characters in the string
  for (idx_t i = start; i < end; i++) {
    if (match_type == PatternMatchType::GLOB) {
      if (pattern[i] == '*' || pattern[i] == '?' || pattern[i] == '[' ||
          pattern[i] == '\\') {
        return false;
      }
    } else {
      if (pattern[i] == '%' || pattern[i] == '_' || pattern[i] == '\\') {
        return false;
      }
    }
  }
  return true;
}

std::unique_ptr<Expression> LikeOptimizationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) const {
  auto& root = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& constant_expr = downCast<BoundConstantExpression>(bindings[2].get());
  D_ASSERT(root.GetChildren().size() == 2);

  if (constant_expr.GetValue().IsNull()) {
    return std::make_unique<BoundConstantExpression>(
      Value(root.GetReturnType()));
  }

  bool is_ilike =
    root.Function().GetName() == "~~*" || root.Function().GetName() == "!~~*";
  if (is_ilike) {
    return nullptr;
  }

  // the constant_expr is a scalar expression that we have to fold
  if (!constant_expr.IsFoldable()) {
    return nullptr;
  }

  Value constant_value;
  if (!ExpressionExecutor::TryEvaluateFoldable(rewriter.context, constant_expr,
                                               constant_value)) {
    return nullptr;
  }
  D_ASSERT(constant_value.type() == constant_expr.GetReturnType());
  auto& patt_str = StringValue::Get(constant_value);

  bool is_not_like =
    root.Function().GetName() == "!~~" || root.Function().GetName() == "!~~~";
  PatternMatchType match_type =
    (root.Function().GetName() == "~~~" || root.Function().GetName() == "!~~~")
      ? PatternMatchType::GLOB
      : PatternMatchType::LIKE;
  if (PatternIsConstant(patt_str, match_type)) {
    // Pattern is constant
    return BoundComparisonExpression::Create(
      is_not_like ? ExpressionType::COMPARE_NOTEQUAL
                  : ExpressionType::COMPARE_EQUAL,
      std::move(root.GetChildrenMutable()[0]),
      std::move(root.GetChildrenMutable()[1]));
  } else if (root.GetChildren()[0]->GetReturnType().id() !=
             LogicalTypeId::VARCHAR) {
    return nullptr;
  } else if (PatternIsPrefix(patt_str, match_type)) {
    // Prefix LIKE pattern : [^%_]*[%]+, ignoring underscore
    return ApplyRule(rewriter.context, root, "prefix", patt_str, is_not_like,
                     match_type);
  } else if (PatternIsSuffix(patt_str, match_type)) {
    // Suffix LIKE pattern: [%]+[^%_]*, ignoring underscore
    return ApplyRule(rewriter.context, root, "suffix", patt_str, is_not_like,
                     match_type);
  } else if (PatternIsContains(patt_str, match_type)) {
    // Contains LIKE pattern: [%]+[^%_]*[%]+, ignoring underscore
    return ApplyRule(rewriter.context, root, "contains", patt_str, is_not_like,
                     match_type);
  }
  return nullptr;
}

std::unique_ptr<Expression> LikeOptimizationRule::ApplyRule(
  ClientContext& context, BoundFunctionExpression& expr,
  const Identifier& function_name, std::string pattern, bool is_not_like,
  PatternMatchType match_type) {
  // replace LIKE by an optimized function
  auto result = BindBuiltinScalarFunction(context, function_name,
                                          std::move(expr.GetChildrenMutable()));

  // removing wildcard from the pattern
  char wildcard_any = match_type == PatternMatchType::GLOB ? '*' : '%';
  std::erase(pattern, wildcard_any);

  result->GetChildrenMutable()[1] =
    std::make_unique<BoundConstantExpression>(Value(std::move(pattern)));

  if (!is_not_like) {
    return std::move(result);
  }

  auto negation = std::make_unique<BoundOperatorExpression>(
    ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
  negation->GetChildrenMutable().push_back(std::move(result));
  return std::move(negation);
}

}  // namespace duckdb
