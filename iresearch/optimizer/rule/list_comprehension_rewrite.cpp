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

#include "iresearch/optimizer/rule/list_comprehension_rewrite.hpp"

#include "catalog/builtin.hpp"
#include "iresearch/common/assert.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/function/lambda_functions.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

bool IsTargetListFunction(const BoundFunctionExpression& expr,
                          std::string_view target_name) {
  if (expr.GetChildren().size() < 2 ||
      expr.GetChildren()[1]->GetExpressionClass() !=
        ExpressionClass::BOUND_LAMBDA) {
    return false;
  }
  if (expr.Function().GetName() == target_name) {
    D_ASSERT(
      expr.GetChildren()[0]->GetReturnType().id() == LogicalTypeId::LIST ||
      expr.GetChildren()[0]->GetReturnType().id() == LogicalTypeId::SQLNULL);
    return true;
  }

  const auto* builtin = sdb::catalog::Builtins::Get().Find(
    sdb::catalog::Kind::ScalarFunction, expr.Function().GetName());
  return builtin &&
         builtin->As<sdb::catalog::ScalarFunctionDefinition>().alias_of ==
           target_name;
}

bool IsStructPack(const BoundFunctionExpression& expr) {
  return expr.Function().GetName() == "struct_pack";
}

optional_ptr<const Expression> FindStructPackChildByName(
  const BoundFunctionExpression& struct_pack, const std::string& name) {
  D_ASSERT(struct_pack.GetReturnType().id() == LogicalTypeId::STRUCT);
  for (auto& child : struct_pack.GetChildren()) {
    if (child->GetAlias() == name) {
      return child.get();
    }
  }
  return nullptr;
}

bool UsesIndexParameter(const Expression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
    return downCast<BoundReferenceExpression>(expr).Index() == 0;
  }
  return ExpressionIterator::AnyChild(
    expr, [](const Expression& child) { return UsesIndexParameter(child); });
}

void RemoveIndexInputSlot(std::unique_ptr<Expression>& expr) {
  ExpressionIterator::VisitExpressionClassMutable(
    expr, ExpressionClass::BOUND_REF, [&](std::unique_ptr<Expression>& child) {
      auto& ref = downCast<BoundReferenceExpression>(*child);
      D_ASSERT(ref.Index() > 0);
      ref.IndexMutable()--;
    });
}

bool MatchesStructFieldProjection(const Expression& expr,
                                  const std::string& field_name,
                                  bool allow_boolean_cast = false) {
  optional_ptr<const Expression> base = expr;
  if (allow_boolean_cast && BoundCastExpression::IsCast(*base) &&
      base->GetReturnType() == LogicalType::BOOLEAN) {
    auto& cast_expr = downCast<BoundFunctionExpression>(*base);
    if (BoundCastExpression::IsTryCast(cast_expr)) {
      return false;
    }
    // The rewritten filter recreates this single BOOLEAN cast.
    base = BoundCastExpression::Child(cast_expr);
  }
  if (base->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& extract_expr = downCast<BoundFunctionExpression>(*base);
  if (extract_expr.Function().GetName() != "struct_extract" ||
      extract_expr.GetChildren().size() != 2) {
    return false;
  }

  auto& struct_arg = extract_expr.GetChildren()[0];
  if (struct_arg->GetExpressionClass() != ExpressionClass::BOUND_REF) {
    return false;
  }
  auto& struct_ref = downCast<BoundReferenceExpression>(*struct_arg);
  if (struct_ref.Index() != 0) {
    return false;
  }

  auto& field_arg = extract_expr.GetChildren()[1];
  if (field_arg->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
    return false;
  }
  auto& field_constant = downCast<BoundConstantExpression>(*field_arg);
  if (field_constant.GetValue().IsNull() ||
      field_constant.GetValue().type() != LogicalTypeId::VARCHAR) {
    return false;
  }

  return StringValue::Get(field_constant.GetValue()) == field_name;
}

struct ListComprehensionMatch {
  optional_ptr<BoundFunctionExpression> root;
  optional_ptr<BoundFunctionExpression> list_filter_expr;
  optional_ptr<BoundFunctionExpression> inner_apply;
  optional_ptr<ListLambdaBindData> inner_bind;
  optional_ptr<const Expression> filter_expr;
  optional_ptr<const Expression> result_expr;
  std::vector<std::unique_ptr<Expression>> captured_children;
};

std::vector<std::unique_ptr<Expression>> CopyCapturedChildren(
  BoundFunctionExpression& inner_apply) {
  std::vector<std::unique_ptr<Expression>> captured_children;
  captured_children.reserve(inner_apply.GetChildren().empty()
                              ? 0
                              : inner_apply.GetChildren().size() - 1);
  // skip the list and the lambda placeholder - everything after them is a
  // capture
  for (idx_t i = 1; i < inner_apply.GetChildren().size(); i++) {
    if (inner_apply.GetChildren()[i]->GetReturnType().id() ==
        LogicalTypeId::LAMBDA) {
      continue;
    }
    captured_children.push_back(inner_apply.GetChildren()[i]->Copy());
  }
  return captured_children;
}

//! Builds the lambda child that accompanies a rewritten list function. The bind
//! data keeps its own copy of the body, this is the copy that stays in the
//! expression tree
std::unique_ptr<Expression> MakeLambdaChild(
  const Expression& lambda_body, const bool has_index,
  std::vector<Identifier> parameter_names) {
  const idx_t parameter_count = has_index ? 2 : 1;
  auto lambda = std::make_unique<BoundLambdaExpression>(
    ExpressionType::LAMBDA, LogicalType::LAMBDA, lambda_body.Copy(),
    parameter_count);
  // carry the original names over, so that the rewritten lambda still prints
  // like the one the user wrote
  if (parameter_names.size() > parameter_count) {
    parameter_names.resize(parameter_count);
  }
  lambda->SetParameterNames(std::move(parameter_names));
  return std::move(lambda);
}

//! Returns the parameter names of the lambda child of a bound list function, if
//! it has one
std::vector<Identifier> GetLambdaParameterNames(
  const BoundFunctionExpression& expr) {
  for (auto& child : expr.GetChildren()) {
    if (child->GetReturnType().id() == LogicalTypeId::LAMBDA) {
      return downCast<BoundLambdaExpression>(*child).ParameterNames();
    }
  }
  return std::vector<Identifier>();
}

std::unique_ptr<ListComprehensionMatch> MatchListComprehensionRewrite(
  BoundFunctionExpression& root) {
  // Check if expression has a list_transform -> list_filter -> list_transform
  // pattern from list comprehension
  if (!IsTargetListFunction(root, "list_transform")) {
    return nullptr;
  }
  if (root.GetChildren().empty()) {
    return nullptr;
  }
  if (root.GetChildren()[0]->GetExpressionClass() !=
      ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& list_filter_expr =
    downCast<BoundFunctionExpression>(*root.GetChildren()[0]);
  if (!IsTargetListFunction(list_filter_expr, "list_filter")) {
    return nullptr;
  }
  if (!list_filter_expr.BindInfo() || !root.BindInfo()) {
    return nullptr;
  }
  auto& list_filter_bind =
    downCast<ListLambdaBindData>(*list_filter_expr.BindInfo());
  auto& root_bind = downCast<ListLambdaBindData>(*root.BindInfo());
  if (!list_filter_bind.lambda_expr || !root_bind.lambda_expr) {
    return nullptr;
  }
  if (!MatchesStructFieldProjection(*list_filter_bind.lambda_expr, "filter",
                                    true) ||
      !MatchesStructFieldProjection(*root_bind.lambda_expr, "result")) {
    return nullptr;
  }
  if (list_filter_expr.GetChildren().empty()) {
    return nullptr;
  }
  if (list_filter_expr.GetChildren()[0]->GetExpressionClass() !=
      ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& inner_apply =
    downCast<BoundFunctionExpression>(*list_filter_expr.GetChildren()[0]);
  if (!IsTargetListFunction(inner_apply, "list_transform") ||
      !inner_apply.BindInfo()) {
    return nullptr;
  }
  auto& inner_bind = downCast<ListLambdaBindData>(*inner_apply.BindInfo());
  if (!inner_bind.lambda_expr) {
    return nullptr;
  }
  auto& inner_base = inner_bind.lambda_expr;
  if (inner_base->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& struct_pack = downCast<BoundFunctionExpression>(*inner_base);
  if (!IsStructPack(struct_pack)) {
    return nullptr;
  }
  auto filter_expr = FindStructPackChildByName(struct_pack, "filter");
  auto result_expr = FindStructPackChildByName(struct_pack, "result");
  if (!filter_expr || !result_expr) {
    return nullptr;
  }
  if (inner_bind.has_index && UsesIndexParameter(*result_expr)) {
    return nullptr;
  }
  if (result_expr->IsVolatile()) {
    return nullptr;
  }

  auto match = std::make_unique<ListComprehensionMatch>();
  match->root = root;
  match->list_filter_expr = list_filter_expr;
  match->inner_apply = inner_apply;
  match->inner_bind = inner_bind;
  match->filter_expr = filter_expr;
  match->result_expr = result_expr;
  match->captured_children = CopyCapturedChildren(inner_apply);
  return match;
}

std::unique_ptr<Expression> BuildListComprehensionRewrite(
  ClientContext& context, ListComprehensionMatch& match) {
  auto& inner_apply = *match.inner_apply;
  auto& list_filter_expr = *match.list_filter_expr;
  auto& root = *match.root;
  auto& inner_bind = *match.inner_bind;
  auto& filter_expr = *match.filter_expr;
  auto& result_expr = *match.result_expr;

  auto lambda_parameter_names = GetLambdaParameterNames(inner_apply);

  // Build list_filter(list, lambda filter_expr)
  std::vector<std::unique_ptr<Expression>> filter_children;
  filter_children.reserve(inner_apply.GetChildren().size());
  for (idx_t i = 0; i < inner_apply.GetChildren().size(); i++) {
    filter_children.push_back(std::move(inner_apply.GetChildrenMutable()[i]));
  }

  auto filter_return_type = filter_children[0]->GetReturnType();
  auto filter_lambda = filter_expr.Copy();
  if (filter_lambda->GetReturnType() != LogicalType::BOOLEAN) {
    filter_lambda = BoundCastExpression::AddCastToType(
      context, std::move(filter_lambda), LogicalType::BOOLEAN);
  }
  // the moved-over children still carry inner_apply's lambda - replace it with
  // the filter's own lambda
  for (auto& filter_child : filter_children) {
    if (filter_child->GetReturnType().id() == LogicalTypeId::LAMBDA) {
      filter_child = MakeLambdaChild(*filter_lambda, inner_bind.has_index,
                                     lambda_parameter_names);
      break;
    }
  }
  auto filter_bind_info = std::make_unique<ListLambdaBindData>(
    filter_return_type, std::move(filter_lambda), inner_bind.has_index);

  auto new_func = list_filter_expr.Function();
  new_func.SetReturnType(filter_return_type);

  auto new_filter = std::make_unique<BoundFunctionExpression>(
    std::move(new_func), std::move(filter_children),
    std::move(filter_bind_info), list_filter_expr.IsOperator());

  // Build list_apply(list_filter(...), lambda result_expr)
  auto apply_return_type = LogicalType::LIST(result_expr.GetReturnType());
  auto apply_lambda = result_expr.Copy();
  if (inner_bind.has_index) {
    // The apply function included an index but it was not used. Adapt
    // references to exclude index
    RemoveIndexInputSlot(apply_lambda);
  }

  std::vector<std::unique_ptr<Expression>> apply_children;
  apply_children.reserve(inner_apply.GetChildren().size());
  apply_children.push_back(std::move(new_filter));
  // the lambda keeps its argument position, the captures follow it
  apply_children.push_back(
    MakeLambdaChild(*apply_lambda, false, std::move(lambda_parameter_names)));
  for (auto& captured_child : match.captured_children) {
    apply_children.push_back(std::move(captured_child));
  }

  auto apply_bind_info = std::make_unique<ListLambdaBindData>(
    apply_return_type, std::move(apply_lambda));
  return std::make_unique<BoundFunctionExpression>(
    root.Function(), std::move(apply_children), std::move(apply_bind_info),
    root.IsOperator());
}

}  // namespace

ListComprehensionRewriteRule::ListComprehensionRewriteRule(
  ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  root = std::make_unique<ExpressionMatcher>(ExpressionClass::BOUND_FUNCTION);
}

std::unique_ptr<Expression> ListComprehensionRewriteRule::Apply(
  LogicalOperator&,
  std::span<const std::reference_wrapper<Expression>> bindings, bool&, bool) {
  auto& root = downCast<BoundFunctionExpression>(bindings[0].get());
  auto match = MatchListComprehensionRewrite(root);
  if (!match) {
    return nullptr;
  }
  return BuildListComprehensionRewrite(GetContext(), *match);
}

}  // namespace duckdb
