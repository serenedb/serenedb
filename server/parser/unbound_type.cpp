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

#include "iresearch/parser/unbound_type.hpp"

#include <absl/strings/str_cat.h>

#include <stdexcept>
#include <utility>
#include <vector>

#include "iresearch/catalog/default/default_types.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/parser/column_list.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/parser.hpp"

namespace duckdb {
namespace {

[[maybe_unused]] const auto unbound_types_are_read =
  LogicalTypeInfo::read_unbound = UnboundTypeInfo::Deserialize;

LogicalType TryDefaultBindTypeExpression(const ParsedExpression& expr) {
  if (expr.GetExpressionType() != ExpressionType::TYPE) {
    throw InvalidInputException(
      "Cannot default bind unbound type with non-type expression");
  }
  const auto& type_expr = expr.Cast<TypeExpression>();

  // Now we try to bind the unbound type to a default type
  auto& name = type_expr.GetTypeName();
  auto& args = type_expr.GetChildren();

  std::vector<std::pair<std::string, Value>> bound_args;
  for (auto& arg : args) {
    switch (arg->GetExpressionType()) {
      case ExpressionType::TYPE: {
        auto type = TryDefaultBindTypeExpression(*arg);
        bound_args.emplace_back(arg->GetAlias().GetIdentifierName(),
                                Value::TYPE(type));
      } break;
      case ExpressionType::VALUE_CONSTANT: {
        auto& const_expr = arg->Cast<ConstantExpression>();
        bound_args.emplace_back(arg->GetAlias().GetIdentifierName(),
                                const_expr.GetLiteral().ToValue());
      } break;
      default:
        throw InvalidInputException(
          "Cannot default bind unbound type with non-type, non-expression "
          "parameter");
    }
  }

  // Try to bind as far as we can
  auto result =
    DefaultTypeGenerator::TryDefaultBind(name.GetIdentifierName(), bound_args);
  if (result.id() != LogicalTypeId::INVALID) {
    return result;
  }

  // Otherwise, wrap this as an unbound type
  return UnboundType::Create(expr.Copy());
}

}  // namespace

UnboundTypeInfo::UnboundTypeInfo()
  : LogicalTypeInfo(LogicalTypeInfoType::UNBOUND_TYPE_INFO) {}

UnboundTypeInfo::UnboundTypeInfo(std::unique_ptr<ParsedExpression> expr_p)
  : LogicalTypeInfo(LogicalTypeInfoType::UNBOUND_TYPE_INFO),
    expr(std::move(expr_p)) {}

void UnboundTypeInfo::Serialize(Serializer& serializer) const {
  LogicalTypeInfo::Serialize(serializer);
  serializer.WritePropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    204, "expr", expr);
}

std::unique_ptr<LogicalTypeInfo> UnboundTypeInfo::Deserialize(
  Deserializer& deserializer) {
  auto result = std::unique_ptr<UnboundTypeInfo>(new UnboundTypeInfo());

  deserializer.ReadPropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    204, "expr", result->expr);
  return std::move(result);
}

bool UnboundTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  return expr->Equals(*other_p->Cast<UnboundTypeInfo>().expr);
}

std::unique_ptr<LogicalTypeInfo> UnboundTypeInfo::Copy() const {
  auto result = std::make_unique<UnboundTypeInfo>(expr->Copy());
  CopyBaseInfo(*result);
  return std::move(result);
}

std::string UnboundTypeInfo::ToString() const {
  const bool parenthesize = expr->GetExpressionType() != ExpressionType::TYPE;
  return absl::StrCat(parenthesize ? "(" : "", expr->ToString(),
                      parenthesize ? ")" : "");
}

LogicalType UnboundType::Create(std::unique_ptr<ParsedExpression> expr) {
  return LogicalType(LogicalTypeId::UNBOUND,
                     std::make_unique<UnboundTypeInfo>(std::move(expr)));
}

const std::unique_ptr<ParsedExpression>& UnboundType::GetTypeExpression(
  const LogicalType& type) {
  D_ASSERT(type.id() == LogicalTypeId::UNBOUND);
  auto& info = type.GetTypeInfo();
  D_ASSERT(info.type == LogicalTypeInfoType::UNBOUND_TYPE_INFO);
  return info.Cast<UnboundTypeInfo>().expr;
}

LogicalType UnboundType::TryParseAndDefaultBind(const std::string& type_str) {
  if (type_str.empty()) {
    return LogicalType::INVALID;
  }
  try {
    ColumnList list = Parser::GetBuiltinParser().ParseColumnList(
      absl::StrCat("dummy ", type_str));
    auto unbound = list.GetColumn(LogicalIndex(0)).Type();
    return TryDefaultBind(unbound);
  } catch (const std::runtime_error&) {
    throw InvalidInputException("Could not parse type string '%s'", type_str);
  }
}

LogicalType UnboundType::TryDefaultBind(const LogicalType& unbound_type) {
  if (!unbound_type.IsUnbound()) {
    return unbound_type;
  }
  return TryDefaultBindTypeExpression(*GetTypeExpression(unbound_type));
}

LogicalType UnboundType::TryDefaultBind(const ParsedExpression& type_expr) {
  return TryDefaultBindTypeExpression(type_expr);
}

}  // namespace duckdb
