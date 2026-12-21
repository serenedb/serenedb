#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/statement/copy_database_statement.hpp"
#include "iresearch/parser/statement/copy_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCopyStatement(PEGTransformer &transformer,
                                                                       std::unique_ptr<SQLStatement> copy_variations) {
	return copy_variations;
}

void SetCopyOptions(std::unique_ptr<CopyInfo> &info, std::vector<GenericCopyOption> &options) {
	identifier_set_t option_names;
	for (auto &option : options) {
		if (option.name == "PARTITIONED_BY") {
			option.name = "partition_by";
		}
		if (option_names.find(option.name) != option_names.end()) {
			throw ParserException("Unexpected duplicate option %s", option.name);
		}
		option_names.insert(option.name);
		if (option.name == "PARTITION_BY" || option.name == "FORCE_QUOTE" || option.name == "FORCE_NOT_NULL" ||
		    option.name == "FORCE_NULL") {
			if (option.expression) {
				info->parsed_options[option.name] = std::move(option.expression);
			} else {
				if (option.children.empty()) {
					throw BinderException("%s expects a column list or * as parameter", option.name);
				}
				std::vector<std::unique_ptr<ParsedExpression>> func_children;
				for (const auto &partition : option.children) {
					func_children.push_back(std::make_unique<ColumnRefExpression>(partition.GetValue<Identifier>()));
				}
				auto row_func = std::make_unique<FunctionExpression>("row", std::move(func_children));
				info->parsed_options[option.name] = std::move(row_func);
			}
		} else if (option.name == "HEADER" || option.name == "ESCAPE") {
			if (option.expression) {
				info->parsed_options[option.name] = std::move(option.expression);
			} else if (option.children.empty()) {
				info->parsed_options[option.name] = nullptr;
			} else {
				info->parsed_options[option.name] = ConstantExpression::FromValue(option.children[0]);
			}
		} else if (option.name == "NULL" || option.name == "NULLSTR") {
			if (option.children.empty()) {
				info->parsed_options[option.name] = std::move(option.expression);
			} else {
				info->parsed_options[option.name] = ConstantExpression::FromValue(option.children[0]);
			}
		} else {
			if (option.expression) {
				info->parsed_options[option.name] = std::move(option.expression);
			} else {
				info->options[option.name] = option.children;
			}
		}
	}
	auto format_option = info->options.find("format");
	if (format_option != info->options.end()) {
		if (format_option->second.empty()) {
			throw ParserException("Unsupported parameter type for FORMAT: expected e.g. FORMAT 'csv', 'parquet'");
		}
		info->format = format_option->second[0].GetValue<std::string>();
		info->is_format_auto_detected = false;
		info->options.erase(format_option);
	}
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCopySelect(
    PEGTransformer &transformer, std::unique_ptr<SelectStatement> select_statement_internal,
    std::unique_ptr<ParsedExpression> copy_file_name, const std::optional<std::vector<GenericCopyOption>> &copy_options) {
	auto result = std::make_unique<CopyStatement>();
	auto info = std::make_unique<CopyInfo>();
	info->is_from = false;
	if (copy_file_name->GetExpressionClass() == ExpressionClass::CONSTANT) {
		auto &const_expr = copy_file_name->Cast<ConstantExpression>();
		info->file_path = const_expr.GetLiteral().ToValue().GetValue<std::string>();
	} else {
		info->file_path_expression = std::move(copy_file_name);
	}
	if (copy_options) {
		auto options = *copy_options;
		SetCopyOptions(info, options);
	}
	info->format = ResolveCopyFormat(info->format, info->file_path);
	info->select_statement = std::move(select_statement_internal->node);
	result->info = std::move(info);
	return std::move(result);
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformCopyFromDatabaseWithFlag(PEGTransformer &transformer, const Identifier &col_id,
                                                         const Identifier &col_id_1,
                                                         const CopyDatabaseType &copy_database_flag) {
	return std::make_unique<CopyDatabaseStatement>(Identifier(col_id), Identifier(col_id_1), copy_database_flag);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCopyFromDatabaseWithoutFlag(PEGTransformer &transformer,
                                                                                     const Identifier &col_id,
                                                                                     const Identifier &col_id_1) {
	return std::make_unique<CopyDatabaseStatement>(col_id, col_id_1, CopyDatabaseType::COPY_SCHEMA_AND_DATA);
}

CopyDatabaseType PEGTransformerFactory::TransformCopyDatabaseFlag(PEGTransformer &transformer,
                                                                  const CopyDatabaseType &schema_or_data) {
	return schema_or_data;
}

std::string PEGTransformerFactory::ExtractFormat(const std::string &file_path) {
	auto format = absl::AsciiStrToLower(file_path);
	if (absl::EndsWith(format, CompressionExtensionFromType(FileCompressionType::GZIP))) {
		format = format.substr(0, format.size() - 3);
	} else if (absl::EndsWith(format, CompressionExtensionFromType(FileCompressionType::ZSTD))) {
		format = format.substr(0, format.size() - 4);
	}
	size_t dot_pos = format.rfind('.');
	if (dot_pos == std::string::npos || dot_pos == format.length() - 1) {
		// No format found
		return "";
	}
	return format.substr(dot_pos + 1);
}

std::string PEGTransformerFactory::ResolveCopyFormat(const std::string &format, const std::string &file_path) {
	// COPY format is resolved at parse (not bind) so the pg-wire COPY-TO-STDOUT
	// routing sees it: an explicit FORMAT wins; else the file extension; else
	// PG's text default (STDIN/STDOUT and extensionless paths).
	if (!format.empty()) {
		return absl::AsciiStrToLower(format);
	}
	auto extracted = ExtractFormat(file_path);
	return extracted.empty() ? "text" : extracted;
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformCopyTable(PEGTransformer &transformer, std::unique_ptr<BaseTableRef> base_table_name,
                                          const std::optional<std::vector<std::string>> &insert_column_list, const bool &from_or_to,
                                          std::unique_ptr<ParsedExpression> copy_file_name,
                                          const std::optional<GenericCopyOption> &copy_legacy_option,
                                          const std::optional<std::vector<GenericCopyOption>> &copy_options,
                                          std::optional<std::unique_ptr<ParsedExpression>> where_clause) {
	auto result = std::make_unique<CopyStatement>();
	auto info = std::make_unique<CopyInfo>();

	info->SetQualifiedName(base_table_name->GetQualifiedName());
	if (insert_column_list) {
		info->select_list = StringsToIdentifiers(*insert_column_list);
	}
	info->is_from = from_or_to;
	if (copy_file_name->GetExpressionClass() == ExpressionClass::CONSTANT) {
		auto &const_expr = copy_file_name->Cast<ConstantExpression>();
		info->file_path = const_expr.GetLiteral().ToValue().GetValue<std::string>();
	} else {
		info->file_path_expression = std::move(copy_file_name);
	}

	std::vector<GenericCopyOption> generic_options;
	if (copy_legacy_option) {
		generic_options.push_back(*copy_legacy_option);
	}
	if (copy_options) {
		generic_options.insert(generic_options.end(), copy_options->begin(), copy_options->end());
	}
	if (!generic_options.empty()) {
		SetCopyOptions(info, generic_options);
	}

	// PG 12+: COPY t FROM 'f.csv' WHERE expr filters rows during ingest.
	if (where_clause) {
		if (!info->is_from) {
			throw ParserException("WHERE clause not allowed with COPY TO");
		}
		info->where_clause = std::move(*where_clause);
	}

	info->format = ResolveCopyFormat(info->format, info->file_path);
	result->info = std::move(info);
	return std::move(result);
}

GenericCopyOption PEGTransformerFactory::TransformCopyLegacyOption(PEGTransformer &transformer, const bool &has_result,
                                                                   const std::string &string_literal) {
	return GenericCopyOption("delimiter", Value(string_literal));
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

CopyDatabaseType PEGTransformerFactory::TransformCopySchema(PEGTransformer &transformer) {
	return CopyDatabaseType::COPY_SCHEMA;
}

CopyDatabaseType PEGTransformerFactory::TransformCopyData(PEGTransformer &transformer) {
	return CopyDatabaseType::COPY_DATA;
}

bool PEGTransformerFactory::TransformForceQuote(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformForceNotNull(PEGTransformer &transformer) {
	return true;
}

} // namespace duckdb
