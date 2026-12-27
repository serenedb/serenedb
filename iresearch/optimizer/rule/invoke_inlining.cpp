////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/optimizer/rule/invoke_inlining.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <span>

#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct ColumnUse {
  idx_t references = 0;
  idx_t extracts = 0;
  bool captured = false;
};

enum class ParameterAction : uint8_t {
  KEEP,
  SUBSTITUTE,
  SPLIT,
};

bool IsCheap(const Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_CONSTANT:
    case ExpressionClass::BOUND_PARAMETER:
    case ExpressionClass::BOUND_COLUMN_REF:
    case ExpressionClass::BOUND_REF:
      return true;
    default:
      return false;
  }
}

bool IsConstructor(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& function = downCast<BoundFunctionExpression>(expr);
  const auto name = PrimaryName(function);
  return (name == "list_value" || name == "struct_pack") &&
         !function.GetChildren().empty();
}

bool IsInvokedConstructor(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& function = downCast<BoundFunctionExpression>(expr);
  if (function.Function().GetName() != InvokeFun::Name) {
    return false;
  }
  return IsConstructor(
    *downCast<BoundLambdaExpression>(*function.GetChildren()[0]).LambdaExpr());
}

bool IsConstantExtract(const BoundFunctionExpression& function) {
  const auto name = PrimaryName(function);
  return (name == "list_extract" || name == "array_extract" ||
          name == "struct_extract") &&
         function.GetChildren()[1]->GetExpressionClass() ==
           ExpressionClass::BOUND_CONSTANT;
}

void CountUses(const Expression& expr, std::vector<ColumnUse>& uses) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
    auto index = downCast<BoundReferenceExpression>(expr).Index();
    D_ASSERT(index < uses.size());
    uses[index].references++;
    return;
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& function = downCast<BoundFunctionExpression>(expr);
    auto& children = function.GetChildren();
    if (IsConstantExtract(function) &&
        children[0]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
      uses[downCast<BoundReferenceExpression>(*children[0]).Index()].extracts++;
    }
    if (function.Function().HasBindLambdaCallback() &&
        !function.Function().GetLazyArguments()) {
      for (idx_t i = 2; i < children.size(); i++) {
        if (children[i]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
          uses[downCast<BoundReferenceExpression>(*children[i]).Index()]
            .captured = true;
        }
      }
    }
  }
  ExpressionIterator::EnumerateChildren(
    expr, [&](const Expression& child) { CountUses(child, uses); });
}

bool CapturesArgument(const BoundFunctionExpression& invoke) {
  auto& children = invoke.GetChildren();
  auto& lambda = downCast<BoundLambdaExpression>(*children[0]);
  const auto parameter_count = lambda.ParameterCount();
  std::vector<ColumnUse> uses(children.size() - 1);
  CountUses(*lambda.LambdaExpr(), uses);
  for (idx_t column = 0; column < parameter_count; column++) {
    if (uses[column].captured &&
        !IsCheap(*children[parameter_count - column])) {
      return true;
    }
  }
  return false;
}

std::unique_ptr<Expression> BindInvoke(
  ClientContext& context, std::shared_ptr<Expression> body,
  std::vector<Identifier> names,
  std::vector<std::unique_ptr<Expression>> parameters,
  std::vector<std::unique_ptr<Expression>> extra) {
  auto lambda = std::make_unique<BoundLambdaExpression>(
    ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(body),
    parameters.size());
  lambda->SetParameterNames(std::move(names));
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.reserve(parameters.size() + 1);
  arguments.push_back(std::move(lambda));
  for (auto& parameter : parameters) {
    arguments.push_back(std::move(parameter));
  }
  auto result =
    BindBuiltinScalarFunction(context, InvokeFun::Name, std::move(arguments));
  auto& children = result->GetChildrenMutable();
  for (auto& child : extra) {
    children.push_back(std::move(child));
  }
  return std::move(result);
}

std::unique_ptr<Expression> Inline(const BoundFunctionExpression& invoke) {
  auto& children = invoke.GetChildren();
  auto& lambda = downCast<BoundLambdaExpression>(*children[0]);
  const idx_t parameter_count = lambda.ParameterCount();
  auto result = lambda.LambdaExpr()->Copy();
  ExpressionIterator::VisitExpressionClassMutable(
    result, ExpressionClass::BOUND_REF, [&](std::unique_ptr<Expression>& ref) {
      const auto column = downCast<BoundReferenceExpression>(*ref).Index();
      ref = children[column < parameter_count ? parameter_count - column
                                              : column + 1]
              ->Copy();
    });
  return result;
}

}  // namespace

InvokeInliningRule::InvokeInliningRule() {
  auto func = std::make_unique<FunctionExpressionMatcher>(
    FunctionMatcher{{InvokeFun::Name}, {LogicalTypeId::ANY}});
  func->policy = SetMatcher::Policy::SOME;
  root = std::move(func);
}

std::unique_ptr<Expression> InvokeInliningRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) const {
  auto& invoke = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& children = invoke.GetChildrenMutable();
  auto& lambda = downCast<BoundLambdaExpression>(*children[0]);
  const idx_t parameter_count = lambda.ParameterCount();
  auto& body = *lambda.LambdaExpr();
  std::vector<ColumnUse> uses(children.size() - 1);
  CountUses(body, uses);
  const auto column_of = [&](idx_t parameter) {
    return parameter_count - 1 - parameter;
  };

  bool inline_all = true;
  for (idx_t parameter = 0; parameter < parameter_count && inline_all;
       parameter++) {
    auto& argument = *children[parameter + 1];
    auto& use = uses[column_of(parameter)];
    inline_all = IsCheap(argument) || (use.references <= 1 &&
                                       !argument.IsVolatile() && !use.captured);
  }
  for (idx_t column = parameter_count + 1;
       column < children.size() && inline_all; column++) {
    inline_all = !children[column]->IsVolatile();
  }
  if (inline_all) {
    return Inline(invoke);
  }

  std::vector<ParameterAction> actions(parameter_count, ParameterAction::KEEP);
  std::vector<idx_t> first(parameter_count);
  idx_t new_count = 0;
  bool changed = false;
  for (idx_t parameter = 0; parameter < parameter_count; parameter++) {
    auto& argument = *children[parameter + 1];
    auto& use = uses[column_of(parameter)];
    first[parameter] = new_count;
    if (argument.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT ||
        (use.references == 0 && !argument.IsVolatile())) {
      actions[parameter] = ParameterAction::SUBSTITUTE;
      changed = true;
    } else if (use.references > 0 && use.extracts == use.references &&
               IsConstructor(argument)) {
      actions[parameter] = ParameterAction::SPLIT;
      new_count +=
        downCast<BoundFunctionExpression>(argument).GetChildren().size();
      changed = true;
    } else {
      new_count++;
    }
  }
  std::vector<optional_idx> extra_columns(children.size() - 1 -
                                          parameter_count);
  idx_t extra_count = 0;
  for (idx_t i = 0; i < extra_columns.size(); i++) {
    if (uses[parameter_count + i].references == 0) {
      changed = true;
      continue;
    }
    extra_columns[i] = new_count + extra_count++;
  }
  if (new_count == 0) {
    return nullptr;
  }

  if (!changed) {
    for (idx_t parameter = 0; parameter < parameter_count; parameter++) {
      auto& use = uses[column_of(parameter)];
      if (use.references == 0 || use.extracts != use.references ||
          !IsInvokedConstructor(*children[parameter + 1])) {
        continue;
      }
      auto& inner = downCast<BoundFunctionExpression>(*children[parameter + 1]);
      auto& inner_children = inner.GetChildrenMutable();
      auto& inner_lambda = downCast<BoundLambdaExpression>(*inner_children[0]);
      const idx_t inner_parameter_count = inner_lambda.ParameterCount();
      const idx_t inner_columns = inner_children.size() - 1;
      std::vector<std::unique_ptr<Expression>> captures;
      auto& inner_names = inner_lambda.ParameterNames();
      const auto existing_column =
        [&](const Expression& child) -> std::unique_ptr<Expression> {
        if (child.IsVolatile()) {
          return nullptr;
        }
        for (idx_t i = 1; i < inner_children.size(); i++) {
          if (!Expression::Equals(*inner_children[i], child)) {
            continue;
          }
          if (i > inner_parameter_count) {
            return std::make_unique<BoundReferenceExpression>(
              inner_children[i]->GetAlias(), child.GetReturnType(), i - 1);
          }
          return std::make_unique<BoundReferenceExpression>(
            inner_names[i - 1], child.GetReturnType(),
            inner_parameter_count - i);
        }
        for (idx_t i = 0; i < captures.size(); i++) {
          if (Expression::Equals(*captures[i], child)) {
            return std::make_unique<BoundReferenceExpression>(
              captures[i]->GetAlias(), child.GetReturnType(),
              inner_columns + i);
          }
        }
        return nullptr;
      };
      std::vector<std::unique_ptr<Expression>> floated_children;
      floated_children.reserve(children.size());
      floated_children.push_back(children[0]->Copy());
      for (idx_t i = 1; i < children.size(); i++) {
        if (i == parameter + 1) {
          floated_children.push_back(inner_lambda.LambdaExpr()->Copy());
          continue;
        }
        auto& child = children[i];
        auto reference = existing_column(*child);
        if (!reference) {
          reference = std::make_unique<BoundReferenceExpression>(
            child->GetAlias(), child->GetReturnType(),
            inner_columns + captures.size());
          captures.push_back(std::move(child));
        }
        floated_children.push_back(std::move(reference));
      }
      std::shared_ptr<Expression> floated =
        invoke.CopyWithChildren(std::move(floated_children));
      std::vector<std::unique_ptr<Expression>> inner_parameters;
      std::vector<std::unique_ptr<Expression>> inner_extra;
      for (idx_t i = 1; i <= inner_parameter_count; i++) {
        inner_parameters.push_back(std::move(inner_children[i]));
      }
      for (idx_t i = inner_parameter_count + 1; i < inner_children.size();
           i++) {
        inner_extra.push_back(std::move(inner_children[i]));
      }
      for (auto& capture : captures) {
        inner_extra.push_back(std::move(capture));
      }
      return BindInvoke(rewriter.context, std::move(floated),
                        inner_lambda.ParameterNames(),
                        std::move(inner_parameters), std::move(inner_extra));
    }
    return nullptr;
  }

  auto& old_names = lambda.ParameterNames();
  D_ASSERT(old_names.size() == parameter_count);
  std::vector<Identifier> names;
  for (idx_t parameter = 0; parameter < parameter_count; parameter++) {
    switch (actions[parameter]) {
      case ParameterAction::KEEP:
        names.push_back(old_names[parameter]);
        break;
      case ParameterAction::SUBSTITUTE:
        break;
      case ParameterAction::SPLIT: {
        auto elements =
          downCast<BoundFunctionExpression>(*children[parameter + 1])
            .GetChildren()
            .size();
        for (idx_t i = 0; i < elements; i++) {
          names.emplace_back(
            absl::StrCat(old_names[parameter].GetIdentifierName(), "_", i + 1));
        }
        break;
      }
    }
  }

  auto new_body = body.Copy();
  ExpressionIterator::VisitExpressionClassMutable(
    new_body, ExpressionClass::BOUND_REF,
    [&](std::unique_ptr<Expression>& ref_expr) {
      auto& ref = downCast<BoundReferenceExpression>(*ref_expr);
      const auto column = ref.Index();
      if (column >= parameter_count) {
        ref.IndexMutable() = extra_columns[column - parameter_count].GetIndex();
        return;
      }
      const auto parameter = parameter_count - 1 - column;
      auto& argument = *children[parameter + 1];
      switch (actions[parameter]) {
        case ParameterAction::KEEP:
          ref.IndexMutable() = new_count - 1 - first[parameter];
          return;
        case ParameterAction::SUBSTITUTE:
          ref_expr = argument.Copy();
          return;
        case ParameterAction::SPLIT: {
          auto& constructor = downCast<BoundFunctionExpression>(argument);
          auto& elements = constructor.GetChildren();
          std::vector<std::unique_ptr<Expression>> references;
          references.reserve(elements.size());
          for (idx_t i = 0; i < elements.size(); i++) {
            const auto position = first[parameter] + i;
            references.push_back(std::make_unique<BoundReferenceExpression>(
              names[position], elements[i]->GetReturnType(),
              new_count - 1 - position));
          }
          ref_expr = constructor.CopyWithChildren(std::move(references));
          return;
        }
      }
    });

  std::vector<std::unique_ptr<Expression>> parameters;
  parameters.reserve(new_count);
  for (idx_t parameter = 0; parameter < parameter_count; parameter++) {
    switch (actions[parameter]) {
      case ParameterAction::KEEP:
        parameters.push_back(std::move(children[parameter + 1]));
        break;
      case ParameterAction::SUBSTITUTE:
        break;
      case ParameterAction::SPLIT:
        for (auto& element :
             downCast<BoundFunctionExpression>(*children[parameter + 1])
               .GetChildrenMutable()) {
          parameters.push_back(std::move(element));
        }
        break;
    }
  }
  std::vector<std::unique_ptr<Expression>> extra;
  extra.reserve(extra_count);
  for (idx_t i = 0; i < extra_columns.size(); i++) {
    if (extra_columns[i].IsValid()) {
      extra.push_back(std::move(children[parameter_count + 1 + i]));
    }
  }
  return BindInvoke(rewriter.context, std::move(new_body), std::move(names),
                    std::move(parameters), std::move(extra));
}

void InvokeInliningRule::InlinePredicate(
  std::unique_ptr<Expression>& predicate) {
  switch (predicate->GetExpressionClass()) {
    case ExpressionClass::BOUND_CONJUNCTION:
      for (auto& child : downCast<BoundConjunctionExpression>(*predicate)
                           .GetChildrenMutable()) {
        InlinePredicate(child);
      }
      break;
    case ExpressionClass::BOUND_OPERATOR:
      if (predicate->GetExpressionType() == ExpressionType::OPERATOR_NOT) {
        InlinePredicate(downCast<BoundOperatorExpression>(*predicate)
                          .GetChildrenMutable()[0]);
      }
      break;
    case ExpressionClass::BOUND_FUNCTION: {
      auto& function = downCast<BoundFunctionExpression>(*predicate);
      auto& children = function.GetChildren();
      if (function.Function().GetName() == InvokeFun::Name &&
          absl::c_none_of(std::span{children}.subspan(1),
                          [](const std::unique_ptr<Expression>& argument) {
                            return argument->IsVolatile();
                          }) &&
          !CapturesArgument(function)) {
        predicate = Inline(function);
      }
      break;
    }
    default:
      break;
  }
}

}  // namespace duckdb
