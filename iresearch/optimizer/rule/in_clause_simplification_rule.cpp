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

#include "iresearch/common/string_map_set.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/type_matcher_id.hpp"
#include "iresearch/optimizer/rule/in_clause_simplification.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/list.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

InClauseSimplificationRule::InClauseSimplificationRule(
  ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  // match on InClauseExpression that has a ConstantExpression as a check
  auto op = std::make_unique<InClauseExpressionMatcher>();
  op->policy = SetMatcher::Policy::SOME;
  root = std::move(op);
}

std::unique_ptr<Expression> InClauseSimplificationRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& expr = downCast<BoundOperatorExpression>(bindings[0].get());
  if (!BoundCastExpression::IsCast(*expr.GetChildrenMutable()[0])) {
    return nullptr;
  }
  auto& cast_expression =
    downCast<BoundFunctionExpression>(*expr.GetChildrenMutable()[0]);
  if (BoundCastExpression::Child(cast_expression).GetExpressionClass() !=
      ExpressionClass::BOUND_COLUMN_REF) {
    return nullptr;
  }
  //! The goal here is to remove the cast from the probe expression
  //! and apply a cast to the constant expressions. We can only do this
  //! if the semantics do not change, which only happens when BOTH casts
  //! are invertible.
  auto target_type = BoundCastExpression::SourceType(cast_expression);
  if (!BoundCastExpression::CastIsInvertible(target_type,
                                             cast_expression.GetReturnType())) {
    return nullptr;
  }
  std::vector<std::unique_ptr<BoundConstantExpression>> cast_list;
  //! First check if we can cast all children
  for (size_t i = 1; i < expr.GetChildrenMutable().size(); i++) {
    if (expr.GetChildrenMutable()[i]->GetExpressionClass() !=
        ExpressionClass::BOUND_CONSTANT) {
      return nullptr;
    }
    D_ASSERT(expr.GetChildrenMutable()[i]->IsFoldable());
    auto constant_value = ExpressionExecutor::EvaluateScalar(
      GetContext(), *expr.GetChildrenMutable()[i]);
    if (!BoundCastExpression::CastIsInvertible(constant_value.type(),
                                               target_type)) {
      return nullptr;
    }
    auto new_constant = constant_value.DefaultTryCastAs(target_type);
    if (!new_constant) {
      return nullptr;
    } else {
      auto new_constant_expr =
        std::make_unique<BoundConstantExpression>(std::move(*new_constant));
      cast_list.push_back(std::move(new_constant_expr));
    }
  }
  //! We can cast, so we move the new constant
  for (size_t i = 1; i < expr.GetChildrenMutable().size(); i++) {
    expr.GetChildrenMutable()[i] = std::move(cast_list[i - 1]);

    //   expr->children[i] = std::move(new_constant_expr);
  }
  //! We can cast the full list, so we move the column
  expr.GetChildrenMutable()[0] =
    std::move(BoundCastExpression::ChildMutable(cast_expression));
  return nullptr;
}

class EnumInProbeMatcher : public ExpressionMatcher {
 public:
  EnumInProbeMatcher() : ExpressionMatcher() {}

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) override {
    // Support both enum_col IN (...) and enum_col::VARCHAR IN (...).
    if (expr.GetReturnType().id() == LogicalTypeId::ENUM) {
      bindings.push_back(expr);
      return true;
    }
    if (!BoundCastExpression::IsCast(expr) ||
        expr.GetReturnType() != LogicalType::VARCHAR) {
      return false;
    }
    auto& cast_expr = downCast<BoundFunctionExpression>(expr);
    if (BoundCastExpression::Child(cast_expr).GetReturnType().id() !=
        LogicalTypeId::ENUM) {
      return false;
    }
    bindings.push_back(expr);
    return true;
  }
};

class EnumInConstantMatcher : public ExpressionMatcher {
 public:
  EnumInConstantMatcher()
    : ExpressionMatcher(ExpressionClass::BOUND_CONSTANT) {}

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) override {
    if (!ExpressionMatcher::Match(expr, bindings)) {
      return false;
    }
    auto& constant = downCast<BoundConstantExpression>(expr).GetValue();
    if (constant.IsNull() || constant.type().id() == LogicalTypeId::VARCHAR ||
        constant.type().id() == LogicalTypeId::ENUM) {
      return true;
    }
    bindings.pop_back();
    return false;
  }
};

InEnumSimplificationRule::InEnumSimplificationRule(ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  // match enum IN constants and enum::VARCHAR IN constants
  auto op = std::make_unique<InUniformExpressionMatcher>();

  op->probe_matcher = std::make_unique<EnumInProbeMatcher>();
  op->child_matcher = std::make_unique<EnumInConstantMatcher>();

  root = std::move(op);
}

static optional_ptr<const Expression> GetEnumInProbe(const Expression& expr) {
  if (expr.GetReturnType().id() == LogicalTypeId::ENUM) {
    return expr;
  }
  if (!BoundCastExpression::IsCast(expr) ||
      expr.GetReturnType() != LogicalType::VARCHAR) {
    return nullptr;
  }
  auto& cast_expr = downCast<BoundFunctionExpression>(expr);
  auto& child = BoundCastExpression::Child(cast_expr);
  if (child.GetReturnType().id() != LogicalTypeId::ENUM) {
    return nullptr;
  }
  return child;
}

std::unique_ptr<Expression> InEnumSimplificationRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& expr = downCast<BoundOperatorExpression>(bindings[0].get());
  auto& children = expr.GetChildrenMutable();
  auto enum_expr = GetEnumInProbe(*children[0]);
  if (enum_expr == nullptr) {
    return nullptr;
  }
  auto& enum_type = enum_expr->GetReturnType();

  // Look up the domain for the original ENUM
  string_map_t<uint64_t> enum_domain;
  auto strings =
    FlatVector::GetData<string_t>(EnumType::GetValuesInsertOrder(enum_type));
  for (uint64_t i = 0; i < EnumType::GetSize(enum_type); ++i) {
    enum_domain[strings[i]] = i;
  }

  std::vector<std::unique_ptr<Expression>> in_children;
  in_children.emplace_back(enum_expr->Copy());

  irs::containers::NodeHashSet<uint64_t> matched_enum_values{};
  for (idx_t i = 1; i < children.size(); ++i) {
    auto& child = *children[i];
    auto& v = downCast<BoundConstantExpression>(child).GetValue();
    if (v.IsNull()) {
      // Keep NULLs
      in_children.emplace_back(
        std::make_unique<BoundConstantExpression>(Value(enum_type)));
    } else {
      if (v.type().id() != LogicalTypeId::VARCHAR &&
          v.type().id() != LogicalTypeId::ENUM) {
        return nullptr;
      }
      // Check values against the probe enum domain before rebuilding typed enum
      // constants.
      auto s = v.ToString();
      auto it = enum_domain.find(s);
      if (it != enum_domain.end()) {
        // The literal is in the ENUM domain, so translate it
        in_children.emplace_back(std::make_unique<BoundConstantExpression>(
          Value::ENUM(it->second, enum_type)));
        matched_enum_values.insert(it->second);
      }
      // Not in the domain, so ignore it.
    }
  }

  // If all ENUM values are present, replace with a constant for non-NULL
  // inputs. If SOME of them are in the domain, swap out the children for the
  // valid ENUM values.
  if (matched_enum_values.size() == EnumType::GetSize(enum_type)) {
    const bool in_clause =
      (expr.GetExpressionType() == ExpressionType::COMPARE_IN);
    return rewriter.ConstantOrNull(GetContext(), in_children[0]->Copy(),
                                   Value::BOOLEAN(in_clause));
  } else if (in_children.size() > 1) {
    children.swap(in_children);
  } else {
    // constant_or_null(not_in, child[0])
    const bool not_in =
      (expr.GetExpressionType() == ExpressionType::COMPARE_NOT_IN);
    return rewriter.ConstantOrNull(GetContext(), in_children[0]->Copy(),
                                   Value::BOOLEAN(not_in));
  }

  return nullptr;
}

EnumCompareSimplificationRule::EnumCompareSimplificationRule(
  ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  // match enum::VARCHAR = string literal
  auto op = std::make_unique<ComparisonExpressionMatcher>();
  std::vector<ExpressionType> types;
  types.emplace_back(ExpressionType::COMPARE_EQUAL);
  types.emplace_back(ExpressionType::COMPARE_NOTEQUAL);
  types.emplace_back(ExpressionType::COMPARE_DISTINCT_FROM);
  types.emplace_back(ExpressionType::COMPARE_NOT_DISTINCT_FROM);
  op->expr_type = std::make_unique<ManyExpressionTypeMatcher>(types);

  // One side must be enum::VARCHAR
  auto cast_matcher = std::make_unique<CastExpressionMatcher>();
  cast_matcher->type =
    std::make_unique<SpecificTypeMatcher>(LogicalType::VARCHAR);
  auto enum_matcher = std::make_unique<ExpressionMatcher>();
  enum_matcher->type = std::make_unique<TypeMatcherId>(LogicalTypeId::ENUM);
  cast_matcher->matcher = std::move(enum_matcher);
  op->matchers.emplace_back(std::move(cast_matcher));

  // The other must must be a constant string
  auto const_matcher =
    std::make_unique<ExpressionMatcher>(ExpressionClass::BOUND_CONSTANT);
  const_matcher->type =
    std::make_unique<SpecificTypeMatcher>(LogicalType::VARCHAR);
  op->matchers.emplace_back(std::move(const_matcher));

  op->policy = SetMatcher::Policy::UNORDERED;

  root = std::move(op);
}

std::unique_ptr<Expression> EnumCompareSimplificationRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& expr = downCast<BoundFunctionExpression>(bindings[0].get());

  optional_ptr<BoundFunctionExpression> cast_expr;
  optional_ptr<BoundConstantExpression> const_expr;
  idx_t cast_idx = 0;
  if (BoundComparisonExpression::Left(expr).GetExpressionClass() ==
      ExpressionClass::BOUND_CONSTANT) {
    cast_expr = downCast<BoundFunctionExpression>(
      *BoundComparisonExpression::RightMutable(expr));
    const_expr = downCast<BoundConstantExpression>(
      *BoundComparisonExpression::LeftMutable(expr));
    cast_idx = 1;
  } else {
    cast_expr = downCast<BoundFunctionExpression>(
      *BoundComparisonExpression::LeftMutable(expr));
    const_expr = downCast<BoundConstantExpression>(
      *BoundComparisonExpression::RightMutable(expr));
  }

  auto& enum_expr = BoundCastExpression::Child(*cast_expr);
  auto& enum_type = enum_expr.GetReturnType();

  std::vector<std::unique_ptr<Expression>> cmp_children;
  cmp_children.emplace_back(enum_expr.Copy());

  auto& v = const_expr->GetValue();
  if (v.IsNull()) {
    // Keep NULLs
    cmp_children.emplace_back(
      std::make_unique<BoundConstantExpression>(Value(enum_type)));
  } else {
    // Look up the string in the domain for the original ENUM
    const auto s = v.ToString();
    auto strings =
      FlatVector::GetData<string_t>(EnumType::GetValuesInsertOrder(enum_type));
    for (uint64_t i = 0; i < EnumType::GetSize(enum_type); ++i) {
      if (strings[i] == s) {
        // The literal is in the ENUM domain, so translate it
        cmp_children.emplace_back(
          std::make_unique<BoundConstantExpression>(Value::ENUM(i, enum_type)));
        if (cast_idx) {
          // Restore the original orientation
          std::swap(cmp_children[0], cmp_children[1]);
        }
        break;
      }
    }
  }

  if (cmp_children.size() == 2) {
    // In the domain, so rewrite as enum = constant
    BoundComparisonExpression::LeftMutable(expr) = std::move(cmp_children[0]);
    BoundComparisonExpression::RightMutable(expr) = std::move(cmp_children[1]);
  } else {
    // Not in the domain, so rewrite as ConstantOrNull(enum, ne)
    switch (expr.GetExpressionType()) {
      case ExpressionType::COMPARE_EQUAL:
        return rewriter.ConstantOrNull(GetContext(), std::move(cmp_children[0]),
                                       Value::BOOLEAN(false));
      case ExpressionType::COMPARE_NOTEQUAL:
        return rewriter.ConstantOrNull(GetContext(), std::move(cmp_children[0]),
                                       Value::BOOLEAN(true));
      case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      case ExpressionType::COMPARE_DISTINCT_FROM:
        if (enum_expr.IsVolatile()) {
          return nullptr;
        }
        return std::make_unique<BoundConstantExpression>(Value::BOOLEAN(
          expr.GetExpressionType() == ExpressionType::COMPARE_DISTINCT_FROM));
      default:
        break;
    }
  }

  return nullptr;
}

}  // namespace duckdb
