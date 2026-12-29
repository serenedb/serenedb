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

#include "server/parser/statement/execute.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/peg/transformer/transformer.hpp"
#include "server/parser/statement/execute_job.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformExecuteJobStatement(
  PEGTransformer& transformer, const QualifiedName& qualified_name) {
  return std::make_unique<ExecuteJobStatement>(qualified_name);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformExecuteStatement(
  PEGTransformer& transformer, const Identifier& identifier,
  std::optional<std::vector<FunctionArgument>> table_function_arguments) {
  auto result = std::make_unique<ExecuteStatement>();
  result->name = identifier;
  if (!table_function_arguments) {
    return std::move(result);
  }
  idx_t param_idx = 0;
  auto& arguments = *table_function_arguments;
  for (idx_t i = 0; i < arguments.size(); i++) {
    auto& arg = arguments[i];
    if (!arguments[i].GetExpression().IsScalar()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Only scalar parameters, named parameters or "
                              "NULL supported for EXECUTE"));
    }
    if (!arguments[i].GetName().empty() && param_idx != 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Mixing named parameters and positional "
                              "parameters is not supported yet"));
    }
    auto param_name = arg.GetName();
    if (arguments[i].GetName().empty()) {
      param_name = Identifier(absl::StrCat(param_idx + 1));
      if (param_idx != i) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Mixing named parameters and positional "
                                "parameters is not supported yet"));
      }
      param_idx++;
    }
    arg.GetExpressionMutable()->ClearAlias();
    result->named_values[std::move(param_name)] =
      std::move(arg.GetExpressionMutable());
  }
  return std::move(result);
}

}  // namespace duckdb
