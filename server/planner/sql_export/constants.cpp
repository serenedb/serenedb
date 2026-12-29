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

#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/sql_export/expression_exporter_internal.hpp"
#include "server/planner/sql_export/helpers.hpp"

namespace duckdb {

bool BoundExpressionSQLExportState::RequiresConstantConstructor(
  const LogicalType& type) {
  return ConstantExpression::RequiresTypeWitness(type);
}

BoundExpressionSQLExportResult
BoundExpressionSQLExportState::CastToConstructedType(
  const LogicalType& type, std::unique_ptr<ParsedExpression> child,
  const LogicalPlanVerificationPath& path) {
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.push_back(std::move(child));
  try {
    arguments.push_back(ConstantExpression::FromValue(Value(type)));
  } catch (const irs::FeatureNotSupported& error) {
    return BoundExpressionSQLExportResult::Failure(
      {BoundExpressionSQLExportState::UnsupportedFeature(path, "constant_type",
                                                         error.Message())});
  }
  return BoundExpressionSQLExportResult::Success(
    FunctionExpression::Builtin("cast_to_type", std::move(arguments)));
}

BoundExpressionSQLExportResult BoundExpressionSQLExportState::RestoreResultType(
  const LogicalType& type, std::unique_ptr<ParsedExpression> result,
  const LogicalPlanVerificationPath& path) {
  if (RequiresConstantConstructor(type)) {
    return CastToConstructedType(type, std::move(result), path);
  }
  return BoundExpressionSQLExportResult::Success(
    BoundExpressionSQLExportState::SQLCast(type, std::move(result)));
}

BoundExpressionSQLExportResult BoundExpressionSQLExportState::ExportConstant(
  const BoundConstantExpression& expression,
  const LogicalPlanVerificationPath& path) {
  D_ASSERT(expression.GetExpressionType() == ExpressionType::VALUE_CONSTANT);
  auto& return_type = expression.GetReturnType();
  auto& value = expression.GetValue();
  D_ASSERT(return_type == value.type());
  if (!SQLExportHelpers::IsSQLValueType(return_type)) {
    return BoundExpressionSQLExportResult::Failure(
      {BoundExpressionSQLExportState::InternalExpressionInvariant(
        path, expression, "Bound constant has an unexportable type")});
  }
  std::unique_ptr<ParsedExpression> result;
  try {
    result = ConstantExpression::FromValue(value);
  } catch (const irs::FeatureNotSupported& error) {
    return BoundExpressionSQLExportResult::Failure(
      {BoundExpressionSQLExportState::UnsupportedFeature(path, "constant_value",
                                                         error.Message())});
  }
  if (RequiresConstantConstructor(return_type) ||
      !SQLExportHelpers::IsSQLRepresentableType(return_type)) {
    return BoundExpressionSQLExportResult::Success(std::move(result));
  }
  if (return_type.id() != LogicalTypeId::SQLNULL) {
    const bool has_result_cast =
      result->GetExpressionClass() == ExpressionClass::CAST &&
      downCast<CastExpression>(*result).TargetType().Equals(
        *TypeExpression::FromLogicalType(
          BoundExpressionSQLExportState::SQLCastType(return_type)));
    if (!has_result_cast) {
      result =
        BoundExpressionSQLExportState::SQLCast(return_type, std::move(result));
    }
  }
  return BoundExpressionSQLExportResult::Success(std::move(result));
}

}  // namespace duckdb
