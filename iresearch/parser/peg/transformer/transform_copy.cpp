////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/copy_database_statement.hpp"
#include "iresearch/parser/statement/copy_statement.hpp"
#include "iresearch/parser/tableref/file_ref.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

std::string FormatOfPath(std::string_view path) {
  auto name = absl::AsciiStrToLower(path);
  for (const auto compression :
       {FileCompressionType::GZIP, FileCompressionType::ZSTD}) {
    if (const auto extension = CompressionExtensionFromType(compression);
        absl::EndsWith(name, extension)) {
      name.resize(name.size() - extension.size());
      break;
    }
  }
  const auto dot = name.rfind('.');
  return dot == std::string::npos ? std::string{} : name.substr(dot + 1);
}

void SetFormat(CopyInfo& info) {
  if (const auto it = info.options.find("format"); it != info.options.end()) {
    if (it->second.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Unsupported parameter type for FORMAT: expected "
                              "e.g. FORMAT 'csv', 'parquet'"));
    }
    info.format = absl::AsciiStrToLower(it->second[0].GetValue<std::string>());
    info.is_format_auto_detected = false;
    info.options.erase(it);
  }
  if (info.format.empty()) {
    info.format = FormatOfPath(info.file_path);
  }
  if (info.format.empty()) {
    info.format = "text";
  }
}

void SetOption(CopyInfo& info, const GenericCopyOption& option) {
  const auto name =
    option.name == "partitioned_by" ? Identifier{"partition_by"} : option.name;
  if (info.parsed_options.contains(name) || info.options.contains(name)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Unexpected duplicate option \"",
                            name.GetIdentifierName(), "\""));
  }
  const auto expression = [&] {
    return option.expression ? option.expression->Copy() : nullptr;
  };
  const auto value = [&] {
    return option.children.empty()
             ? nullptr
             : ConstantExpression::FromValue(option.children[0]);
  };
  if (name == "partition_by" || name == "force_quote" ||
      name == "force_not_null" || name == "force_null") {
    if (option.expression) {
      info.parsed_options[name] = expression();
      return;
    }
    if (option.children.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("\"", name.GetIdentifierName(),
                              "\" expects a column list or * as parameter"));
    }
    std::vector<std::unique_ptr<ParsedExpression>> columns;
    columns.reserve(option.children.size());
    for (const auto& column : option.children) {
      columns.push_back(std::make_unique<ColumnRefExpression>(
        Identifier{column.GetValue<std::string>()}));
    }
    info.parsed_options[name] =
      std::make_unique<FunctionExpression>("row", std::move(columns));
  } else if (name == "header" || name == "escape") {
    info.parsed_options[name] = option.expression ? expression() : value();
  } else if (name == "null" || name == "nullstr") {
    info.parsed_options[name] =
      option.children.empty() ? expression() : value();
  } else if (option.expression) {
    info.parsed_options[name] = expression();
  } else {
    info.options[name] = option.children;
  }
}

void SetFile(CopyInfo& info, std::unique_ptr<ParsedExpression> path,
             const std::optional<std::vector<GenericCopyOption>>& options) {
  if (path->GetExpressionClass() == ExpressionClass::CONSTANT) {
    info.file_path = path->Cast<ConstantExpression>()
                       .GetLiteral()
                       .ToValue()
                       .GetValue<std::string>();
  } else {
    info.file_path_expression = std::move(path);
  }
  if (options) {
    for (const auto& option : *options) {
      SetOption(info, option);
    }
  }
  SetFormat(info);
}

}  // namespace

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCopyStatement(PEGTransformer &transformer,
                                                                       std::unique_ptr<SQLStatement> copy_variations) {
	return copy_variations;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCopySelect(
  PEGTransformer& transformer, std::unique_ptr<SelectStatement> query,
  std::unique_ptr<ParsedExpression> path,
  const std::optional<std::vector<GenericCopyOption>>& options) {
  if (transformer.TakeInto(*query->node)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("COPY (SELECT INTO) is not supported"));
  }
  auto statement = std::make_unique<CopyStatement>();
  auto& info = *statement->info;
  info.select_statement = std::move(query->node);
  SetFile(info, std::move(path), options);
  return statement;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCopyFile(
  PEGTransformer& transformer, std::string source,
  const std::optional<std::vector<std::string>>& columns,
  std::unique_ptr<ParsedExpression> path,
  const std::optional<std::vector<GenericCopyOption>>& options) {
  auto rows = std::make_unique<SelectNode>();
  rows->from_table = std::make_unique<FileRef>(std::move(source));
  if (columns) {
    rows->select_list.reserve(columns->size());
    for (const auto& column : *columns) {
      rows->select_list.push_back(
        std::make_unique<ColumnRefExpression>(Identifier{column}));
    }
  } else {
    rows->select_list.push_back(std::make_unique<StarExpression>());
  }
  auto statement = std::make_unique<CopyStatement>();
  statement->info->select_statement = std::move(rows);
  SetFile(*statement->info, std::move(path), options);
  return statement;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCopyFromDatabase(
  PEGTransformer& transformer, const QualifiedName& from,
  const QualifiedName& to, const std::optional<bool>& only_objects) {
  auto statement = std::make_unique<CopyDatabaseStatement>();
  statement->from = from;
  statement->to = to;
  if (only_objects) {
    statement->objects = *only_objects;
    statement->rows = !*only_objects;
  }
  return statement;
}

bool PEGTransformerFactory::TransformCopyDatabaseFlag(
  PEGTransformer& transformer, const bool& only_objects) {
  return only_objects;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCopyTable(
  PEGTransformer& transformer, std::unique_ptr<BaseTableRef> table,
  const std::optional<std::vector<std::string>>& columns, const bool& from,
  std::unique_ptr<ParsedExpression> path,
  const std::optional<std::vector<GenericCopyOption>>& options,
  std::optional<std::unique_ptr<ParsedExpression>> condition) {
  auto statement = std::make_unique<CopyStatement>();
  auto& info = *statement->info;
  info.table = table->GetQualifiedName();
  if (columns) {
    info.select_list = StringsToIdentifiers(*columns);
  }
  info.is_from = from;
  SetFile(info, std::move(path), options);
  if (condition) {
    if (!from) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("WHERE clause not allowed with COPY TO"));
    }
    info.where_clause = std::move(*condition);
  }
  return statement;
}

bool PEGTransformerFactory::TransformCopyFrom(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformCopyTo(PEGTransformer &transformer) {
	return false;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformCopyFileNameStringLiteral(PEGTransformer &transformer,
                                                                                       const std::string &string_literal) {
	return ConstantExpression::String(string_literal);
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformCopyFileNameIdentifier(PEGTransformer &transformer,
                                                                                    const Identifier &identifier) {
	std::string file_name;
	if (identifier == "stdin") {
		file_name = "/dev/stdin";
	} else if (identifier == "stdout") {
		file_name = "/dev/stdout";
	} else {
		file_name = identifier.GetIdentifierName();
	}
	return ConstantExpression::String(std::move(file_name));
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformCopyFileNameIdentifierColId(PEGTransformer &transformer,
                                                            const Identifier &identifier_col_id) {
	return ConstantExpression::String(identifier_col_id.GetIdentifierName());
}

Identifier PEGTransformerFactory::TransformIdentifierColId(PEGTransformer &transformer, const Identifier &identifier,
                                                           const std::vector<Identifier> &copy_file_name_suffix) {
	auto result = identifier.GetIdentifierName();
	for (const auto &suffix : copy_file_name_suffix) {
		absl::StrAppend(&result, ".", suffix.GetIdentifierName());
	}
	return Identifier(std::move(result));
}

std::vector<GenericCopyOption>
PEGTransformerFactory::TransformCopyOptions(PEGTransformer &transformer, const bool &has_result,
                                            const std::vector<GenericCopyOption> &copy_option_list) {
	return copy_option_list;
}

std::vector<GenericCopyOption> PEGTransformerFactory::TransformSpecializedOptionList(
    PEGTransformer &transformer, const GenericCopyOption &specialized_option,
    const std::optional<std::vector<GenericCopyOption>> &specialized_option_tail) {
	std::vector<GenericCopyOption> result {specialized_option};
	if (specialized_option_tail) {
		result.insert(result.end(), specialized_option_tail->begin(), specialized_option_tail->end());
	}
	return result;
}

GenericCopyOption PEGTransformerFactory::TransformSpecializedOptionTail(PEGTransformer &transformer,
                                                                        const bool &has_result,
                                                                        const GenericCopyOption &specialized_option) {
	return specialized_option;
}

GenericCopyOption PEGTransformerFactory::TransformEncodingOption(PEGTransformer &transformer,
                                                                 const std::string &string_literal) {
	return GenericCopyOption("encoding", string_literal);
}

GenericCopyOption PEGTransformerFactory::TransformForceQuoteOption(PEGTransformer &transformer,
                                                                   const std::optional<bool> &force_quote,
                                                                   const std::vector<std::string> &star_symbol_column_list) {
	std::string func_name = force_quote ? "force_quote" : "quote";
	auto result = GenericCopyOption();
	result.name = Identifier(func_name);
	if (star_symbol_column_list.empty()) {
		result.expression = std::make_unique<StarExpression>();
		return result;
	}
	for (auto &col : star_symbol_column_list) {
		result.children.push_back(Value(col));
	}
	return result;
}

GenericCopyOption PEGTransformerFactory::TransformQuoteAsOption(PEGTransformer &transformer, const bool &has_result,
                                                                const std::string &string_literal) {
	return GenericCopyOption("quote", string_literal);
}

GenericCopyOption PEGTransformerFactory::TransformForceNullOption(PEGTransformer &transformer,
                                                                  const std::optional<bool> &force_not_null,
                                                                  const std::vector<std::string> &column_list) {
	auto result = GenericCopyOption();
	result.name = force_not_null ? "force_not_null" : "force_null";
	for (auto &col : column_list) {
		result.children.push_back(Value(col));
	}
	return result;
}

GenericCopyOption PEGTransformerFactory::TransformPartitionByOption(PEGTransformer &transformer,
                                                                    const std::vector<std::string> &partition_by_column_list) {
	auto result = GenericCopyOption();
	result.name = "partition_by";
	if (partition_by_column_list.empty()) {
		result.expression = std::make_unique<StarExpression>();
		return result;
	}
	for (auto &col : partition_by_column_list) {
		result.children.push_back(Value(col));
	}
	return result;
}

std::vector<std::string> PEGTransformerFactory::TransformStarPartitionByColumnList(PEGTransformer &transformer) {
	return {};
}

std::vector<std::string> PEGTransformerFactory::TransformParenthesizedPartitionByColumnList(PEGTransformer &transformer,
                                                                                  const std::vector<std::string> &column_list) {
	return column_list;
}

std::vector<std::string> PEGTransformerFactory::TransformSinglePartitionByColumnList(PEGTransformer &transformer,
                                                                           const Identifier &col_id) {
	return {col_id.GetIdentifierName()};
}

GenericCopyOption PEGTransformerFactory::TransformNullAsOption(PEGTransformer &transformer, const bool &has_result,
                                                               const std::string &string_literal) {
	return GenericCopyOption("null", string_literal);
}

GenericCopyOption PEGTransformerFactory::TransformDelimiterAsOption(PEGTransformer &transformer, const bool &has_result,
                                                                    const std::string &string_literal) {
	return GenericCopyOption("delimiter", string_literal);
}

GenericCopyOption PEGTransformerFactory::TransformEscapeAsOption(PEGTransformer &transformer, const bool &has_result,
                                                                 const std::string &string_literal) {
	return GenericCopyOption("escape", string_literal);
}

GenericCopyOption PEGTransformerFactory::TransformBinaryOption(PEGTransformer &transformer) {
	return GenericCopyOption("format", Value("binary"));
}

GenericCopyOption PEGTransformerFactory::TransformFreezeOption(PEGTransformer &transformer) {
	return GenericCopyOption("freeze", Value());
}

GenericCopyOption PEGTransformerFactory::TransformOidsOption(PEGTransformer &transformer) {
	return GenericCopyOption("oids", Value());
}

GenericCopyOption PEGTransformerFactory::TransformCsvOption(PEGTransformer &transformer) {
	return GenericCopyOption("format", Value("csv"));
}

GenericCopyOption PEGTransformerFactory::TransformHeaderOption(PEGTransformer &transformer) {
	return GenericCopyOption("header", Value(true));
}

bool PEGTransformerFactory::TransformCopySchema(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformCopyData(PEGTransformer &transformer) {
	return false;
}

bool PEGTransformerFactory::TransformForceQuote(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformForceNotNull(PEGTransformer &transformer) {
	return true;
}

} // namespace duckdb
