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

#include "server/parser/expression/type.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/type_constructor.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/unbound_type.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/expression_binder/constant.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kSuggestedTypes[] = {
  "BIGINT",
  "INT8",
  "LONG",
  "BIT",
  "BITSTRING",
  "BLOB",
  "BYTEA",
  "BINARY",
  "VARBINARY",
  "BOOLEAN",
  "BOOL",
  "LOGICAL",
  "DATE",
  "DECIMAL(prec, scale)",
  "DOUBLE",
  "FLOAT8",
  "FLOAT",
  "FLOAT4",
  "REAL",
  "HUGEINT",
  "INTEGER",
  "INT4",
  "INT",
  "SIGNED",
  "INTERVAL",
  "SMALLINT",
  "INT2",
  "SHORT",
  "TIME",
  "TIMESTAMPTZ",
  "TIMESTAMP",
  "DATETIME",
  "TINYINT",
  "INT1",
  "UBIGINT",
  "UHUGEINT",
  "UINTEGER",
  "USMALLINT",
  "UTINYINT",
  "UUID",
  "VARCHAR",
  "CHAR",
  "BPCHAR",
  "TEXT",
  "STRING",
  "MAP(INTEGER, VARCHAR)",
  "UNION(num INTEGER, text VARCHAR)"};

LogicalType ParseTypeName(std::string_view str, ClientContext& context) {
  if (absl::EqualsIgnoreCase(str, "null")) {
    return LogicalType::SQLNULL;
  }
  try {
    return Parser{context}.ParseType(str);
  } catch (const OutOfMemoryException&) {
    throw;
  } catch (const std::exception&) {
    const std::vector<std::string> candidates{std::begin(kSuggestedTypes),
                                              std::end(kSuggestedTypes)};
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
      ERR_MSG(
        "Value \"", str,
        "\" can not be converted to a valid type.\nPossible examples as "
        "suggestions: \n",
        absl::StrJoin(StringUtil::TopNJaroWinkler(candidates, str), "",
                      [](std::string* out, const std::string& suggestion) {
                        absl::StrAppend(out, "* ", suggestion, "\n");
                      })));
  }
}

using sdb::catalog::NameSet;

Value ConstantOf(ClientContext& context, const Expression& bound,
                 std::string_view what, QueryLocation location) {
  if (bound.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    return downCast<BoundConstantExpression>(bound).GetValue();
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
    visit(downCast<TypeExpression>(expression));
  }
  ParsedExpressionIterator::EnumerateChildren(
    expression, [&](ParsedExpression& child) { VisitTypes(child, visit); });
}

}  // namespace

BindResult ExpressionBinder::BindExpression(TypeExpression& type, idx_t) {
  auto result = std::make_unique<BoundConstantExpression>(
    Value::TYPE(binder.BindLogicalType(type, true)));
  result->SetQueryLocation(type.GetQueryLocation());
  return BindResult{std::move(result)};
}

LogicalType Binder::BindLogicalType(const TypeExpression& type, bool any_case) {
  StackDepth::Check();
  if (type.GetBoundType().id() != LogicalTypeId::INVALID) {
    return type.GetBoundType();
  }
  const auto location = type.GetQueryLocation();
  const auto found =
    GetType(type.GetQualifiedName(), type.reference, location, any_case);
  if (auto recorder = GetRecorder()) {
    recorder->Found(type.node, *found.object, ReferenceTo(found));
  }
  std::vector<TypeArgument> arguments;
  arguments.reserve(type.GetChildren().size());
  for (const auto& child : type.GetChildren()) {
    const auto& name = child->GetAlias().GetIdentifierName();
    const auto child_location = child->GetQueryLocation();
    if (child->GetExpressionClass() == ExpressionClass::TYPE) {
      arguments.emplace_back(
        name, BindLogicalType(downCast<TypeExpression>(*child), any_case),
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
  auto bound = BindType(context, *found.object, arguments, location);
  return found.array ? LogicalType::LIST(std::move(bound)) : bound;
}

LogicalType Binder::BindLogicalType(const ParsedExpression& expression) {
  if (expression.GetExpressionClass() == ExpressionClass::TYPE) {
    return BindLogicalType(downCast<TypeExpression>(expression));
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
  auto type = ParseTypeName(text, context);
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
      const auto found = GetType(part.GetQualifiedName(), {}, {});
      part.reference = ReferenceTo(found);
      recorder->Mark(constant->node, *found.object, part.reference.oid);
    }
  });
  return BindLogicalType(*tree);
}

}  // namespace duckdb
