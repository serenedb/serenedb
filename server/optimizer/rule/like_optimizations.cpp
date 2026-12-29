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

#include "server/optimizer/rule/like_optimizations.hpp"

#include <algorithm>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"

namespace duckdb {
namespace {

struct LiteralPattern {
  bool any_before = false;
  bool any_after = false;
  bool escaped = false;
  std::string text;
};

std::optional<LiteralPattern> TryLiteralPattern(std::string_view pattern,
                                                bool glob) {
  const char any = glob ? '*' : '%';
  const auto special = glob ? std::string_view{"*?["} : std::string_view{"%_"};
  LiteralPattern result;
  auto at = std::min(pattern.find_first_not_of(any), pattern.size());
  result.any_before = at != 0;
  for (; at != pattern.size(); ++at) {
    if (pattern[at] == any) {
      result.any_after = true;
      if (pattern.find_first_not_of(any, at) != std::string_view::npos) {
        return std::nullopt;
      }
      break;
    }
    if (pattern[at] == '\\') {
      if (glob || ++at == pattern.size()) {
        return std::nullopt;
      }
      result.escaped = true;
    } else if (special.contains(pattern[at])) {
      return std::nullopt;
    }
    result.text += pattern[at];
  }
  return result;
}

}  // namespace

std::unique_ptr<Expression> LikeOptimizationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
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

  const auto& name = root.Function().GetName();
  const bool negated = name == "!~~" || name == "!~~~";
  const bool glob = name == "~~~" || name == "!~~~";
  auto pattern = TryLiteralPattern(patt_str, glob);
  if (!pattern) {
    return nullptr;
  }
  auto& children = root.GetChildrenMutable();
  const auto& type = children[1]->GetReturnType();
  if (!pattern->any_before && !pattern->any_after) {
    if (pattern->escaped) {
      children[1] = std::make_unique<BoundConstantExpression>(
        Value(std::move(pattern->text)).WithType(type));
    }
    return BoundComparisonExpression::Create(
      negated ? ExpressionType::COMPARE_NOTEQUAL
              : ExpressionType::COMPARE_EQUAL,
      std::move(children[0]), std::move(children[1]));
  }
  if (children[0]->GetReturnType().id() != LogicalTypeId::VARCHAR) {
    return nullptr;
  }
  const bool any_text = pattern->text.empty();
  const auto* const function = !pattern->any_before || any_text ? "prefix"
                               : !pattern->any_after            ? "suffix"
                                                                : "contains";
  auto result =
    BindBuiltinScalarFunction(rewriter.context, function, std::move(children));
  result->GetChildrenMutable()[1] =
    std::make_unique<BoundConstantExpression>(Value(std::move(pattern->text)));
  if (!negated) {
    return std::move(result);
  }
  auto negation = std::make_unique<BoundOperatorExpression>(
    ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
  negation->GetChildrenMutable().push_back(std::move(result));
  return std::move(negation);
}

}  // namespace duckdb
