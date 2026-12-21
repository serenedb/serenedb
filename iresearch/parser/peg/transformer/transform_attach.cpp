#include "iresearch/parser/peg/ast/generic_copy_option.hpp"
#include "iresearch/parser/statement/attach_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAttachStatement(
    PEGTransformer &transformer, const std::optional<bool> &or_replace, const std::optional<bool> &if_not_exists,
    const bool &has_result, std::unique_ptr<ParsedExpression> database_path, const std::optional<Identifier> &attach_alias,
    const std::optional<std::vector<GenericCopyOption>> &attach_options) {
	auto result = std::make_unique<AttachStatement>();
	auto info = std::make_unique<AttachInfo>();

	if (or_replace && if_not_exists) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Cannot specify both OR REPLACE and IF NOT EXISTS at the same time"));
	}

	if (or_replace) {
		info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	} else if (if_not_exists) {
		info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	} else {
		info->on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
	}

	info->parsed_path = std::move(database_path);
	if (attach_alias) {
		info->name = Identifier(*attach_alias);
	}
	result->info = std::move(info);
	if (!attach_options) {
		return std::move(result);
	}

	auto &attach_info = *result->info;
	SplitGenericOptions(*attach_options, attach_info.parsed_options, attach_info.options, "ATTACH");
	return std::move(result);
}

Identifier PEGTransformerFactory::TransformAttachAlias(PEGTransformer &transformer, const Identifier &col_id) {
	return Identifier(col_id);
}

std::vector<GenericCopyOption>
PEGTransformerFactory::TransformAttachOptions(PEGTransformer &transformer,
                                              const std::vector<GenericCopyOption> &generic_copy_option_list) {
	return generic_copy_option_list;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformDatabasePath(PEGTransformer &transformer,
                                                                          std::unique_ptr<ParsedExpression> expression) {
	return expression;
}

} // namespace duckdb
