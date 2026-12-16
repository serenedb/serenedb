#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/parsed_data/copy_info.hpp"
#include "iresearch/parser/statement/export_statement.hpp"
#include "iresearch/parser/statement/pragma_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformExportStatement(PEGTransformer &transformer, const std::optional<std::string> &export_source,
                                                const std::string &string_literal,
                                                const std::optional<std::vector<GenericCopyOption>> &generic_copy_option_list) {
	auto info = std::make_unique<CopyInfo>();
	info->file_path = string_literal;
	info->format = "csv";
	info->is_from = false;

	if (generic_copy_option_list) {
		for (const auto &option : *generic_copy_option_list) {
			if (option.name == "format") {
				if (option.expression) {
					THROW_SQL_ERROR(
					    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
					    ERR_MSG("Unsupported parameter type for FORMAT: expected e.g. FORMAT 'csv', 'parquet'"));
				}
				if (option.children.empty()) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
					                ERR_MSG("FORMAT requires a parameter, e.g. FORMAT 'csv' or FORMAT 'parquet'"));
				}
				info->format = absl::AsciiStrToLower(option.children[0].GetValue<std::string>());
				info->is_format_auto_detected = false;
			} else if (option.expression) {
				info->parsed_options[option.name] = option.expression->Copy();
			} else {
				info->options[option.name] = option.children;
			}
		}
	}

	auto result = std::make_unique<ExportStatement>(std::move(info));
	if (export_source) {
		result->database = *export_source;
	}
	return std::move(result);
}

std::string PEGTransformerFactory::TransformExportSource(PEGTransformer &transformer, const Identifier &catalog_name) {
	return catalog_name.GetIdentifierName();
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformImportStatement(PEGTransformer &transformer,
                                                                         const std::string &string_literal) {
	auto result = std::make_unique<PragmaStatement>();
	result->info->name = "import_database";
	result->info->parameters.emplace_back(ConstantExpression::String(string_literal));
	return std::move(result);
}

} // namespace duckdb
