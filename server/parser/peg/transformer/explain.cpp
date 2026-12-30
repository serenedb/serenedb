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

#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {
namespace {

std::string FormatName(const GenericCopyOption& option) {
  if (option.children.empty()) {
    if (option.expression && option.expression->GetExpressionType() ==
                               ExpressionType::VALUE_DEFAULT) {
      return ProfilerPrintFormat::Default().format;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("FORMAT requires a single format name, e.g. FORMAT json"));
  }
  const auto& name = option.children[0];
  if (name.type().id() != LogicalTypeId::VARCHAR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Expected a string as argument to FORMAT"));
  }
  return absl::AsciiStrToLower(name.GetValue<std::string>());
}

bool Serializes(const GenericCopyOption& option) {
  if (option.children.empty()) {
    return true;
  }
  const auto value = absl::AsciiStrToLower(option.children[0].ToString());
  if (value == "none" || value == "off") {
    return false;
  }
  if (value != "text" && value != "binary") {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("unrecognized value for EXPLAIN option \"serialize\": \"",
              option.children[0].ToString(), "\""));
  }
  return true;
}

[[noreturn]] void ThrowNeedsAnalyze(std::string_view option) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("EXPLAIN option ", option, " requires ANALYZE"));
}

}  // namespace

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformExplainStatement(
  PEGTransformer& transformer, const std::optional<Identifier>& analyze_keyword,
  const std::optional<std::vector<GenericCopyOption>>& explain_option_list,
  std::unique_ptr<SQLStatement> explainable_statements) {
  bool analyze = analyze_keyword.has_value();
  bool sql = false;
  bool generic = false;
  std::optional<bool> timing;
  std::string_view needs_analyze;
  std::optional<std::string> format;
  ExplainParts parts;
  const auto options =
    explain_option_list
      ? std::span<const GenericCopyOption>{*explain_option_list}
      : std::span<const GenericCopyOption>{};
  for (const auto& option : options) {
    const auto name = absl::AsciiStrToLower(option.name.GetIdentifierName());
    if (name == "format") {
      if (format) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("FORMAT can not be provided more than once"));
      }
      format = FormatName(option);
    } else if (name == "sql") {
      if (sql || !option.children.empty() || option.expression) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("SQL must be provided once without arguments"));
      }
      sql = true;
    } else if (name == "analyze") {
      analyze = option.IsOn();
    } else if (name == "costs") {
      parts.costs = option.IsOn();
    } else if (name == "timing") {
      timing = option.IsOn();
    } else if (name == "summary") {
      parts.summary = option.IsOn();
    } else if (name == "generic_plan") {
      generic = option.IsOn();
    } else if (name == "wal") {
      if (option.IsOn()) {
        needs_analyze = "WAL";
      }
    } else if (name == "serialize") {
      if (Serializes(option)) {
        needs_analyze = "SERIALIZE";
      }
    } else if (name == "verbose" || name == "buffers" || name == "settings" ||
               name == "memory") {
      std::ignore = option.IsOn();
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("unrecognized EXPLAIN option \"", name, "\""));
    }
  }
  if (!analyze) {
    if (!needs_analyze.empty()) {
      ThrowNeedsAnalyze(needs_analyze);
    }
    if (timing.value_or(false)) {
      ThrowNeedsAnalyze("TIMING");
    }
  } else if (generic) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("EXPLAIN options ANALYZE and GENERIC_PLAN cannot "
                            "be used together"));
  }
  parts.timing = timing.value_or(true);
  auto type =
    analyze ? ExplainType::EXPLAIN_ANALYZE : ExplainType::EXPLAIN_STANDARD;
  if (sql) {
    if (format || analyze) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("EXPLAIN (SQL) cannot be combined with ANALYZE or FORMAT"));
    }
    transformer.PivotEntryCheck("EXPLAIN (SQL) statement");
    type = ExplainType::EXPLAIN_SQL;
  }
  auto printed = ProfilerPrintFormat::Default();
  printed.format = std::move(format).value_or(printed.format);
  printed.parts = parts;
  return std::make_unique<ExplainStatement>(std::move(explainable_statements),
                                            type, std::move(printed));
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

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformExplainKeywordValue(
  PEGTransformer& transformer, const Identifier& explain_option_name) {
  return ConstantExpression::String(explain_option_name.GetIdentifierName());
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
    copy_option.children.emplace_back(
      downCast<ColumnRefExpression>(*expr).GetColumnName());
  } else {
    copy_option.expression = std::move(expr);
  }
  return copy_option;
}

}  // namespace duckdb
