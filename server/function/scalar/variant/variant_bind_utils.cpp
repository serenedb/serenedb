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

VariantPathBindData::VariantPathBindData() : FunctionData() {}
VariantPathBindData::VariantPathBindData(const std::string& input_path)
  : FunctionData() {
  if (input_path.empty()) {
    paths.emplace_back();
  } else {
    paths.push_back({VariantPathComponent(input_path)});
  }
}
VariantPathBindData::VariantPathBindData(
  std::span<const std::string> input_paths)
  : FunctionData() {
  for (const auto& path : input_paths) {
    if (path.empty()) {
      paths.emplace_back();
    } else {
      paths.push_back({VariantPathComponent(path)});
    }
  }
}

std::unique_ptr<FunctionData> VariantPathBindData::Copy() const {
  return std::make_unique<VariantPathBindData>(*this);
}

bool VariantPathBindData::Equals(const FunctionData& other) const {
  auto& bind_data = downCast<VariantPathBindData>(other);
  if (paths.size() != bind_data.paths.size()) {
    return false;
  }

  for (idx_t i = 0; i < paths.size(); i++) {
    if (paths[i].size() != bind_data.paths[i].size()) {
      return false;
    }
    for (idx_t j = 0; j < paths[i].size(); j++) {
      if (paths[i][j] != bind_data.paths[i][j]) {
        return false;
      }
    }
  }
  return true;
}

static std::vector<std::string> CollectPaths(const Value& constant_arg,
                                             const std::string& function_name) {
  std::vector<std::string> paths;
  const auto& children = ListValue::GetChildren(constant_arg);
  for (const auto& child : children) {
    if (child.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG("'", function_name, "' does not accept NULL paths"));
    }
    paths.push_back(child.GetValue<std::string>());
  }

  return paths;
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

  if (arguments.size() == 1) {
    // No path supplied, execute function over the root of the variant
    return std::make_unique<VariantPathBindData>();
  }

  const auto& path_expr = *arguments[1];
  const auto& return_type = path_expr.GetReturnType();
  if (return_type.IsUnknown()) {
    throw irs::ParameterNotResolved{};
  }
  if (return_type.id() != LogicalTypeId::VARCHAR &&
      return_type.id() != LogicalTypeId::LIST) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG(
        SQLQuotedIdentifier::ToString(function_name),
        " expects the second argument to be of type VARCHAR or VARCHAR[], not ",
        return_type.ToString()));
  }
  if (return_type.id() == LogicalTypeId::LIST) {
    const auto child_type_id = ListType::GetChildType(return_type).id();
    if (child_type_id != LogicalTypeId::VARCHAR &&
        child_type_id != LogicalTypeId::SQLNULL) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG(SQLQuotedIdentifier::ToString(function_name),
                              " expects the second argument to be of type "
                              "VARCHAR or VARCHAR[], not ",
                              return_type.ToString()));
    }
  }

  auto constant_arg = input.GetNonNullConstant(1);

  const auto path_type_id = constant_arg.type().id();
  if (path_type_id == LogicalTypeId::VARCHAR) {
    return std::make_unique<VariantPathBindData>(
      constant_arg.GetValue<std::string>());
  }
  if (path_type_id == LogicalTypeId::LIST) {
    return std::make_unique<VariantPathBindData>(
      CollectPaths(constant_arg, function_name.GetIdentifierName()));
  }

  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
    ERR_MSG(SQLQuotedIdentifier::ToString(function_name),
            " received an unexpected type for the second argument"));
}

}  // namespace duckdb
