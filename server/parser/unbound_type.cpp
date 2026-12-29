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

#include "server/parser/unbound_type.hpp"

#include <absl/strings/str_cat.h>

#include <utility>
#include <vector>

#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/types.hpp"
#include "server/function/type_constructor.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/type.hpp"

namespace duckdb {

UnboundTypeInfo::UnboundTypeInfo(std::unique_ptr<ParsedExpression> expr_p)
  : LogicalTypeInfo(LogicalTypeInfoType::UNBOUND_TYPE_INFO),
    expr(std::move(expr_p)) {}

std::string UnboundTypeInfo::ToString() const {
  const bool parenthesize = expr->GetExpressionType() != ExpressionType::TYPE;
  return absl::StrCat(parenthesize ? "(" : "", expr->ToString(),
                      parenthesize ? ")" : "");
}

void UnboundTypeInfo::Serialize(Serializer&) const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("A type is stored after its name is looked up"));
}

bool UnboundTypeInfo::EqualsInternal(const LogicalTypeInfo* other_p) const {
  return expr->Equals(*downCast<UnboundTypeInfo>(*other_p).expr);
}

std::unique_ptr<LogicalTypeInfo> UnboundTypeInfo::Copy() const {
  auto result = std::make_unique<UnboundTypeInfo>(expr->Copy());
  CopyBaseInfo(*result);
  return result;
}

namespace {

LogicalType TryDefaultBindTypeExpression(const ParsedExpression& expr) {
  if (expr.GetExpressionType() != ExpressionType::TYPE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Cannot default bind unbound type with non-type expression"));
  }
  const auto& type_expr = downCast<TypeExpression>(expr);
  const auto& name = type_expr.GetQualifiedName();
  const auto* definition = !name.IsQualified() || name.schema == "pg_catalog"
                             ? FindDefaultType(name.name.GetIdentifierName())
                             : nullptr;
  if (!definition) {
    return UnboundType::Of(expr.Copy());
  }

  std::vector<TypeArgument> arguments;
  arguments.reserve(type_expr.GetChildren().size());
  for (auto& arg : type_expr.GetChildren()) {
    switch (arg->GetExpressionType()) {
      case ExpressionType::TYPE:
        arguments.emplace_back(arg->GetAlias().GetIdentifierName(),
                               TryDefaultBindTypeExpression(*arg),
                               arg->GetQueryLocation());
        break;
      case ExpressionType::VALUE_CONSTANT:
        arguments.emplace_back(
          arg->GetAlias().GetIdentifierName(),
          downCast<ConstantExpression>(*arg).GetLiteral().ToValue(),
          arg->GetQueryLocation());
        break;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Cannot default bind unbound type with "
                                "non-type, non-expression parameter"));
    }
  }
  return definition->constructors.Bind(nullptr, definition->type, arguments);
}

}  // namespace

LogicalType UnboundType::Of(std::unique_ptr<ParsedExpression> expr) {
  return LogicalType(LogicalTypeId::UNBOUND,
                     std::make_unique<UnboundTypeInfo>(std::move(expr)));
}

LogicalType UnboundType::TryDefaultBind(const LogicalType& unbound_type) {
  return unbound_type.IsUnbound()
           ? TryDefaultBindTypeExpression(*GetTypeExpression(unbound_type))
           : unbound_type;
}

LogicalType UnboundType::TryDefaultBind(const ParsedExpression& type_expr) {
  return TryDefaultBindTypeExpression(type_expr);
}

const std::unique_ptr<ParsedExpression>& UnboundType::GetTypeExpression(
  const LogicalType& type) {
  SDB_ASSERT(type.id() == LogicalTypeId::UNBOUND);
  return downCast<UnboundTypeInfo>(type.GetTypeInfo()).expr;
}

}  // namespace duckdb
