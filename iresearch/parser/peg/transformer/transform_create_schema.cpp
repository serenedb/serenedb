#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {
std::unique_ptr<CreateStatement> PEGTransformerFactory::TransformCreateSchemaStmt(
    PEGTransformer &transformer, const std::optional<bool> &if_not_exists, const std::optional<QualifiedName> &name,
    const std::optional<RoleSpec> &authorization,
    std::optional<case_insensitive_map_t<std::unique_ptr<ParsedExpression>>> with_option_list) {
	if (!name && !authorization) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("CREATE SCHEMA requires a schema name or AUTHORIZATION"));
	}
	auto qualified_name = name ? *name : QualifiedName(authorization->name);
	auto result = std::make_unique<CreateStatement>();
	auto info = std::make_unique<CreateSchemaInfo>();
	info->on_conflict = if_not_exists ? OnCreateConflict::IGNORE_ON_CONFLICT : OnCreateConflict::ERROR_ON_CONFLICT;
	// Store the full dotted path, with an empty trailing name so the new schema lands in the Schema() slot (keeping
	// catalog/schema serialization correct). The leading components are resolved into a catalog + parent-schema chain
	// during binding (see Binder::BindCreateSchema).
	info->SetQualifiedName(QualifiedName(qualified_name.Path(), Identifier()));
	if (authorization) {
		info->authorization = *authorization;
	}
	if (with_option_list) {
		info->options = std::move(*with_option_list);
	}

	result->info = std::move(info);
	return result;
}

RoleSpec PEGTransformerFactory::TransformSchemaAuthorization(PEGTransformer &transformer, ParseResult &parse_result) {
	return TransformOwnerRoleSpec(transformer, parse_result.Cast<ListParseResult>().GetChild(1));
}

case_insensitive_map_t<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformWithOptionList(PEGTransformer &transformer,
                                               case_insensitive_map_t<std::unique_ptr<ParsedExpression>> rel_option_list) {
	return rel_option_list;
}

} // namespace duckdb
