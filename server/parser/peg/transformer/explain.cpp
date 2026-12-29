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

#include "server/parser/statement/explain.hpp"

#include <absl/strings/ascii.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/values/postgres_bool.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {

ProfilerPrintFormat ParseProfilerPrintFormat(const Value& val) {
  if (val.type().id() != LogicalTypeId::VARCHAR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Expected a string as argument to FORMAT"));
  }
  // the format name is validated when the renderer is created (needs a
  // ClientContext); only normalize it here
  return ProfilerPrintFormat(
    absl::AsciiStrToLower(val.GetValue<std::string>()));
}

static bool ParseExplainBoolean(const GenericCopyOption& option) {
  if (option.expression) {
    return ParsePostgresBoolOption({Value(option.expression->ToString())},
                                   option.name.GetIdentifierName());
  }
  return ParsePostgresBoolOption(option.children,
                                 option.name.GetIdentifierName());
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformExplainStatement(
  PEGTransformer& transformer, const std::optional<Identifier>& analyze_keyword,
  const std::optional<std::vector<GenericCopyOption>>& explain_option_list,
  std::unique_ptr<SQLStatement> explainable_statements) {
  auto explain_type = analyze_keyword ? ExplainType::EXPLAIN_ANALYZE
                                      : ExplainType::EXPLAIN_STANDARD;
  bool format_is_set = false;
  bool sql_is_set = false;
  auto format = ProfilerPrintFormat::Default();
  if (explain_option_list) {
    for (const auto& option : *explain_option_list) {
      const auto& option_name = option.name.GetIdentifierName();
      if (option_name == "format") {
        if (format_is_set) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("FORMAT can not be provided more than once"));
        }
        if (option.children.empty()) {
          // no constant/identifier argument: either FORMAT was given nothing at
          // all, or its argument is an expression the parser kept whole. A bare
          // DEFAULT keyword parses as a DefaultExpression.
          if (option.expression && option.expression->GetExpressionType() ==
                                     ExpressionType::VALUE_DEFAULT) {
            format = ProfilerPrintFormat::Default();
          } else {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
              ERR_MSG(
                "FORMAT requires a single format name, e.g. FORMAT json"));
          }
        } else {
          format = ParseProfilerPrintFormat(option.children[0]);
        }
        format_is_set = true;
      } else if (option_name == "sql") {
        if (sql_is_set || !option.children.empty() || option.expression) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("SQL must be provided once without arguments"));
        }
        sql_is_set = true;
      } else if (option_name == "analyze") {
        explain_type = ParseExplainBoolean(option)
                         ? ExplainType::EXPLAIN_ANALYZE
                         : ExplainType::EXPLAIN_STANDARD;
      } else {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Unimplemented explain type: ", option_name));
      }
    }
  }
  if (sql_is_set) {
    if (format_is_set || explain_type == ExplainType::EXPLAIN_ANALYZE) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("EXPLAIN (SQL) cannot be combined with ANALYZE or FORMAT"));
    }
    transformer.PivotEntryCheck("EXPLAIN (SQL) statement");
    explain_type = ExplainType::EXPLAIN_SQL;
  }
  auto statement = std::move(explainable_statements);
  return std::make_unique<ExplainStatement>(std::move(statement), explain_type,
                                            format);
}

std::vector<GenericCopyOption>
PEGTransformerFactory::TransformExplainOptionList(
  PEGTransformer& transformer,
  const std::vector<GenericCopyOption>& explain_option) {
  return explain_option;
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformExplainBooleanKeyword(
  PEGTransformer& transformer) {
  return ConstantExpression::String("on");
}

GenericCopyOption PEGTransformerFactory::TransformExplainOption(
  PEGTransformer& transformer, const Identifier& explain_option_name,
  std::optional<std::unique_ptr<ParsedExpression>> explain_option_value) {
  GenericCopyOption copy_option;
  copy_option.name = explain_option_name;
  if (!explain_option_value) {
    return copy_option;
  }
  auto& expr = *explain_option_value;
  if (expr->GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
    copy_option.children.push_back(
      downCast<ConstantExpression>(*expr).GetLiteral().ToValue());
  } else if (expr->GetExpressionType() == ExpressionType::COLUMN_REF) {
    copy_option.children.push_back(
      Value(downCast<ColumnRefExpression>(*expr).GetColumnName()));
  } else {
    copy_option.expression = std::move(expr);
  }
  return copy_option;
}

}  // namespace duckdb
