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

#include <absl/strings/str_cat.h>

#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/type_constructor.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using sdb::catalog::NameSet;

Value ConstantOf(ClientContext& context, const Expression& bound,
                 std::string_view what, QueryLocation location) {
  if (bound.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    return bound.Cast<BoundConstantExpression>().GetValue();
  }
  if (!bound.IsFoldable()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(what, " is not a constant"),
                    CURSOR_POS(location.CursorPosition()));
  }
  return ExpressionExecutor::EvaluateScalar(context, bound);
}

template<typename Visit>
void VisitTypes(ParsedExpression& expression, const Visit& visit) {
  if (expression.GetExpressionClass() == ExpressionClass::TYPE) {
    visit(expression.Cast<TypeExpression>());
  }
  ParsedExpressionIterator::EnumerateChildren(
    expression, [&](ParsedExpression& child) { VisitTypes(child, visit); });
}

}  // namespace

BindResult ExpressionBinder::BindExpression(TypeExpression& type, idx_t) {
  auto result = std::make_unique<BoundConstantExpression>(
    Value::TYPE(binder.BindLogicalType(type)));
  result->SetQueryLocation(type.GetQueryLocation());
  return BindResult{std::move(result)};
}

LogicalType Binder::BindLogicalType(const TypeExpression& type) {
  StackDepth::Check();
  if (type.GetBoundType().id() != LogicalTypeId::INVALID) {
    return type.GetBoundType();
  }
  const auto location = type.GetQueryLocation();
  const auto& object = GetObject(NameSet::Types, type.GetQualifiedName(),
                                 type.reference, location);
  if (auto recorder = GetRecorder()) {
    recorder->Found(type.node, object);
  }
  std::vector<TypeArgument> arguments;
  arguments.reserve(type.GetChildren().size());
  for (const auto& child : type.GetChildren()) {
    const auto& name = child->GetAlias().GetIdentifierName();
    const auto child_location = child->GetQueryLocation();
    if (child->GetExpressionClass() == ExpressionClass::TYPE) {
      arguments.emplace_back(name,
                             BindLogicalType(child->Cast<TypeExpression>()),
                             child_location);
      continue;
    }
    const auto what =
      absl::StrCat("Type parameter for type ",
                   SQLQuotedIdentifier::ToString(type.GetTypeName()));
    ConstantBinder parameter_binder{*this, context, what};
    auto parameter = child->Copy();
    const auto bound = parameter_binder.Bind(parameter);
    arguments.emplace_back(
      name, ConstantOf(context, *bound, what, child_location), child_location);
  }
  return BindType(context, object, arguments, location);
}

LogicalType Binder::BindLogicalType(const ParsedExpression& expression) {
  if (expression.GetExpressionClass() == ExpressionClass::TYPE) {
    return BindLogicalType(expression.Cast<TypeExpression>());
  }
  const auto location = expression.GetQueryLocation();
  ConstantBinder type_binder{*this, context, "Type binding"};
  auto copy = expression.Copy();
  const auto bound = type_binder.Bind(copy);
  if (bound->GetReturnType() != LogicalTypeId::TYPE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("Expected a type returning expression, but got "
                            "expression of type '",
                            bound->GetReturnType().ToString(), "'"),
                    CURSOR_POS(location.CursorPosition()));
  }
  return TypeValue::GetType(
    ConstantOf(context, *bound, "Type expression", location));
}

void Binder::BindLogicalType(LogicalType& type) {
  if (!TypeVisitor::Contains(type, LogicalTypeId::UNBOUND)) {
    return;
  }
  type = TypeVisitor::VisitReplace(type, [&](const LogicalType& part) {
    return part.id() == LogicalTypeId::UNBOUND
             ? BindLogicalType(*UnboundType::GetTypeExpression(part))
             : part;
  });
}

LogicalType Binder::GetNamedType(std::string_view text) {
  auto type = ParseTypeName(text);
  const auto* constant = KnownText(text, true);
  if (!constant || type.id() != LogicalTypeId::UNBOUND) {
    BindLogicalType(type);
    return type;
  }
  const auto tree = UnboundType::GetTypeExpression(type)->Copy();
  VisitTypes(*tree, [&](TypeExpression& part) {
    if (part.reference) {
      return;
    }
    if (constant->reference) {
      part.reference.oid = constant->reference.oid;
      part.reference.builtin = constant->reference.builtin;
    } else if (auto recorder = GetRecorder()) {
      const auto& object =
        GetObject(NameSet::Types, part.GetQualifiedName(), {}, {});
      recorder->Mark(constant->node, object, object.header.oid);
      if (sdb::catalog::IsBuiltin(object.header.oid)) {
        part.reference.builtin = object.header.kind;
      } else {
        part.reference.oid = object.header.oid;
      }
    }
  });
  return BindLogicalType(*tree);
}

}  // namespace duckdb
