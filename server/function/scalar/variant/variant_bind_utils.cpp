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

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/variant/bind_data.hpp"

namespace duckdb {

void VariantPathBindData::AddPath(std::string_view path) {
  auto& components = paths.emplace_back();
  if (!path.empty()) {
    components.emplace_back(path);
  }
}

bool VariantPathBindData::Equals(const FunctionData& other) const {
  return paths == downCast<VariantPathBindData>(other).paths;
}

static bool HoldsPaths(const LogicalType& type) {
  if (type.id() != LogicalTypeId::LIST) {
    return type.id() == LogicalTypeId::VARCHAR;
  }
  const auto element = ListType::GetChildType(type).id();
  return element == LogicalTypeId::VARCHAR || element == LogicalTypeId::SQLNULL;
}

std::unique_ptr<FunctionData> VariantBindUtils::VariantPathBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  const auto& function_name = input.GetBoundFunction().GetName();

  if (arguments.size() != 1 && arguments.size() != 2) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG(SQLQuotedIdentifier::ToString(function_name),
                            " expects either one VARIANT column argument, or "
                            "two VARIANT column and VARCHAR path arguments"));
  }

  auto bind_data = std::make_unique<VariantPathBindData>();
  if (arguments.size() == 1) {
    // No path supplied, execute function over the root of the variant
    return bind_data;
  }

  const auto& path_expr = *arguments[1];
  const auto& return_type = path_expr.GetReturnType();
  if (return_type.IsUnknown()) {
    throw irs::ParameterNotResolved{};
  }
  if (!HoldsPaths(return_type)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG(
        SQLQuotedIdentifier::ToString(function_name),
        " expects the second argument to be of type VARCHAR or VARCHAR[], not ",
        return_type.ToString()));
  }

  const auto constant_arg = input.GetNonNullConstant(1);
  const auto path_type_id = constant_arg.type().id();
  if (path_type_id == LogicalTypeId::VARCHAR) {
    bind_data->AddPath(StringValue::Get(constant_arg));
    return bind_data;
  }
  if (path_type_id == LogicalTypeId::LIST) {
    for (const auto& path : ListValue::GetChildren(constant_arg)) {
      if (path.IsNull()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
          ERR_MSG("'", function_name, "' does not accept NULL paths"));
      }
      bind_data->AddPath(StringValue::Get(path));
    }
    return bind_data;
  }

  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
    ERR_MSG(SQLQuotedIdentifier::ToString(function_name),
            " received an unexpected type for the second argument"));
}

}  // namespace duckdb
