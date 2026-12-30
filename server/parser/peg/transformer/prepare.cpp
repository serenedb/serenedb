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

#include "server/parser/statement/prepare.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {

bool IsPrepareableStatement(StatementType type) {
  switch (type) {
    case StatementType::SELECT_STATEMENT:
    case StatementType::INSERT_STATEMENT:
    case StatementType::UPDATE_STATEMENT:
    case StatementType::COPY_STATEMENT:
    case StatementType::DELETE_STATEMENT:
    case StatementType::TRUNCATE_STATEMENT:
    case StatementType::MERGE_INTO_STATEMENT:
    case StatementType::EXECUTE_JOB_STATEMENT:
      return true;
    default:
      return false;
  }
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformPrepareStatement(
  PEGTransformer& transformer, const Identifier& identifier,
  const std::optional<std::vector<LogicalType>>& type_list,
  std::unique_ptr<SQLStatement> statement) {
  auto result = std::make_unique<PrepareStatement>();
  result->name = identifier;
  if (!IsPrepareableStatement(statement->type)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(magic_enum::enum_name(statement->type),
                            " is not a preparable statement"));
  }
  if (type_list) {
    const bool named = transformer.last_param_type == PreparedParamType::NAMED;
    for (idx_t i = 0; i < type_list->size(); i++) {
      auto number = absl::StrCat(i + 1);
      if (!named) {
        statement->named_param_map.emplace(Identifier(number), i + 1);
      }
      result->parameter_type_hints.emplace(std::move(number), (*type_list)[i]);
    }
  }
  result->statement = std::move(statement);
  transformer.ClearParameters();
  return std::move(result);
}

std::vector<LogicalType> PEGTransformerFactory::TransformTypeList(
  PEGTransformer& transformer, const std::vector<LogicalType>& type) {
  return type;
}

}  // namespace duckdb
