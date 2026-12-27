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

#include "iresearch/optimizer/rule/string_prefix.hpp"

#include <limits>

#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/optimizer/matcher/type_matcher_id.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static std::unique_ptr<Expression> RewriteAsEquality(
  std::unique_ptr<Expression> input, const Value& constant) {
  return BoundComparisonExpression::Create(
    ExpressionType::COMPARE_EQUAL, std::move(input),
    std::make_unique<BoundConstantExpression>(constant));
}

static std::unique_ptr<BoundConstantExpression> RewriteAsNull(
  const BoundFunctionExpression& comparison) {
  return std::make_unique<BoundConstantExpression>(
    Value(comparison.GetReturnType()));
}

StringPrefixRule::StringPrefixRule() {
  auto op = std::make_unique<ComparisonExpressionMatcher>();
  op->expr_type = std::make_unique<SpecificExpressionTypeMatcher>(
    ExpressionType::COMPARE_EQUAL);
  op->policy = SetMatcher::Policy::UNORDERED;

  auto func = std::make_unique<FunctionExpressionMatcher>(FunctionMatcher{
    {"left", "substring", "substr"},
    {LogicalTypeId::VARCHAR, LogicalTypeId::BIGINT}}.Or({"list_slice"},
                                                        {LogicalTypeId::VARCHAR,
                                                         LogicalTypeId::ANY,
                                                         LogicalTypeId::ANY}));
  func->type = std::make_unique<TypeMatcherId>(LogicalTypeId::VARCHAR);

  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->matchers.push_back(
    std::make_unique<ConstantExpressionMatcher>(NullConstant::Match));

  // Allow both two-argument and three-argument prefix extraction functions
  func->policy = SetMatcher::Policy::SOME_ORDERED;
  op->matchers.push_back(std::move(func));

  auto constant =
    std::make_unique<ConstantExpressionMatcher>(NullConstant::Match);
  constant->type = std::make_unique<TypeMatcherId>(LogicalTypeId::VARCHAR);
  op->matchers.push_back(std::move(constant));

  root = std::move(op);
}

InstrPrefixRule::InstrPrefixRule() {
  auto op = std::make_unique<ComparisonExpressionMatcher>();
  op->expr_type = std::make_unique<SpecificExpressionTypeMatcher>(
    ExpressionType::COMPARE_EQUAL);
  op->policy = SetMatcher::Policy::UNORDERED;

  auto func = std::make_unique<FunctionExpressionMatcher>(FunctionMatcher{
    {"instr"}, {LogicalTypeId::VARCHAR, LogicalTypeId::VARCHAR}});
  func->type = std::make_unique<TypeMatcherId>(LogicalTypeId::BIGINT);
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->matchers.push_back(
    std::make_unique<ConstantExpressionMatcher>(NullConstant::Skip));
  func->policy = SetMatcher::Policy::ORDERED;
  op->matchers.push_back(std::move(func));

  auto constant =
    std::make_unique<ConstantExpressionMatcher>(NullConstant::Skip);
  constant->type = std::make_unique<TypeMatcherId>(LogicalTypeId::BIGINT);
  op->matchers.push_back(std::move(constant));

  root = std::move(op);
}

std::unique_ptr<Expression> StringPrefixRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) const {
  const auto& comparison = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& func = downCast<BoundFunctionExpression>(bindings[1].get());
  const auto& constant = downCast<BoundConstantExpression>(bindings[4].get());
  auto& children = func.GetChildrenMutable();

  if (constant.GetValue().IsNull()) {
    return std::make_unique<BoundConstantExpression>(
      Value(comparison.GetReturnType()));
  }

  int64_t num_characters;
  auto& function_name = func.Function().GetName();
  if (function_name == "left") {
    D_ASSERT(children.size() == 2);
    auto& count = downCast<BoundConstantExpression>(*children[1]).GetValue();
    if (count.IsNull()) {
      return RewriteAsNull(comparison);
    }
    num_characters = count.GetValue<int64_t>();
    // Left counts from the end for negative values. Larger values must preserve
    // the error.
    if (num_characters < 0 ||
        num_characters > std::numeric_limits<uint32_t>::max()) {
      return nullptr;
    }
  } else if (function_name == "substring" || function_name == "substr") {
    D_ASSERT(children.size() == 2 || children.size() == 3);
    auto& start = downCast<BoundConstantExpression>(*children[1]).GetValue();
    if (start.IsNull()) {
      return RewriteAsNull(comparison);
    }
    if (start.GetValue<int64_t>() != 1) {
      return nullptr;
    }
    if (children.size() == 2) {
      // substr(s, 1) is the same as comparing the entire string
      return RewriteAsEquality(std::move(children[0]), constant.GetValue());
    }
    if (children[2]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
      return nullptr;
    }
    auto& length = downCast<BoundConstantExpression>(*children[2]).GetValue();
    if (length.IsNull()) {
      return RewriteAsNull(comparison);
    }
    num_characters = length.GetValue<int64_t>();
    if (num_characters < 0 ||
        num_characters > std::numeric_limits<uint32_t>::max()) {
      return nullptr;
    }
  } else {
    // s[x:y] -> array_slice(s, x, y)
    D_ASSERT(function_name == "array_slice" || function_name == "list_slice");
    D_ASSERT(children.size() == 3);
    if (children[2]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
      return nullptr;
    }

    auto& begin = downCast<BoundConstantExpression>(*children[1]).GetValue();
    if (begin.IsNull()) {
      return RewriteAsNull(comparison);
    }
    if (begin.type().id() != LogicalTypeId::LIST) {
      // s[0:] == s[1:]
      const auto begin_index = begin.GetValue<int64_t>();
      if (begin_index != 0 && begin_index != 1) {
        return nullptr;
      }
    }

    auto& end = downCast<BoundConstantExpression>(*children[2]).GetValue();
    if (end.IsNull()) {
      return RewriteAsNull(comparison);
    }
    if (end.type().id() == LogicalTypeId::LIST) {
      return RewriteAsEquality(std::move(children[0]), constant.GetValue());
    }
    num_characters = end.GetValue<int64_t>();
    if (num_characters < 0) {
      return nullptr;
    }
  }

  const auto constant_str = StringValue::Get(constant.GetValue());
  const auto constant_length = Length<string_t, int64_t>(
    string_t(constant_str.c_str(), NumericCast<uint32_t>(constant_str.size())));

  // The constant is longer than the extracted prefix, so the comparison can
  // only be FALSE
  if (constant_length > num_characters) {
    return ExpressionRewriter::ConstantOrNull(
      rewriter.context, std::move(children[0]), Value::BOOLEAN(false));
  }

  // A prefix extraction can only return fewer than n characters if it returns
  // the entire string.
  if (constant_length < num_characters) {
    return RewriteAsEquality(std::move(children[0]), constant.GetValue());
  }

  // Convert to prefix comparison
  std::vector<std::unique_ptr<Expression>> prefix_children;
  prefix_children.emplace_back(std::move(children[0]));
  prefix_children.emplace_back(
    std::make_unique<BoundConstantExpression>(constant.GetValue()));
  return BindBuiltinScalarFunction(rewriter.context, PrefixFun::Name,
                                   std::move(prefix_children));
}

std::unique_ptr<Expression> InstrPrefixRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) const {
  auto& func = downCast<BoundFunctionExpression>(bindings[1].get());
  auto& needle = downCast<BoundConstantExpression>(bindings[3].get());
  auto& position = downCast<BoundConstantExpression>(bindings[4].get());

  // If requested position is 1, rewrite as prefix comparison.
  if (position.GetValue().GetValue<int64_t>() != 1) {
    return nullptr;
  }

  auto& children = func.GetChildrenMutable();
  D_ASSERT(children.size() == 2);
  std::vector<std::unique_ptr<Expression>> prefix_children;
  prefix_children.emplace_back(std::move(children[0]));
  prefix_children.emplace_back(
    std::make_unique<BoundConstantExpression>(needle.GetValue()));
  return BindBuiltinScalarFunction(rewriter.context, PrefixFun::Name,
                                   std::move(prefix_children));
}

}  // namespace duckdb
