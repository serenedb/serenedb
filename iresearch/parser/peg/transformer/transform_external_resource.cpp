#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/peg/ast/generic_copy_option.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/external_resource_statement.hpp"

namespace duckdb {

//! Fold `(k v, ...)` create params onto the statement; they are resolved at bind time.
static void ApplyOptions(const std::optional<std::vector<GenericCopyOption>> &options, ExternalResourceStatement &stmt) {
	if (!options) {
		return;
	}
	PEGTransformerFactory::CollectGenericOptions(*options, stmt.options, "EXTERNAL RESOURCE");
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCreateExternalResourceStmt(
    PEGTransformer &transformer, const std::string &string_literal, const std::optional<Identifier> &attach_alias,
    const std::optional<std::vector<GenericCopyOption>> &external_resource_creation_options) {
	auto result = std::make_unique<ExternalResourceStatement>(ExternalResourceOperation::CREATE);
	result->type = string_literal;
	if (attach_alias) {
		result->name = Identifier(*attach_alias);
	}
	ApplyOptions(external_resource_creation_options, *result);
	return std::move(result);
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformRegisterExternalResourceStmt(PEGTransformer &transformer, const std::string &string_literal,
                                                             const std::optional<Identifier> &attach_alias,
                                                             std::unique_ptr<ParsedExpression> expression) {
	auto result = std::make_unique<ExternalResourceStatement>(ExternalResourceOperation::REGISTER);
	result->type = string_literal;
	if (attach_alias) {
		result->name = Identifier(*attach_alias);
	}
	result->handle = std::move(expression);
	return std::move(result);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDestroyExternalResourceStmt(PEGTransformer &transformer,
                                                                                     const Identifier &col_id) {
	auto result = std::make_unique<ExternalResourceStatement>(ExternalResourceOperation::DESTROY);
	result->name = col_id;
	return std::move(result);
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformShowExternalResourcesStmt(PEGTransformer &transformer,
                                                          const std::optional<bool> &show_all_modifier) {
	auto result = std::make_unique<ExternalResourceStatement>(ExternalResourceOperation::SHOW);
	result->all = show_all_modifier.has_value();
	return std::move(result);
}

bool PEGTransformerFactory::TransformShowAllModifier(PEGTransformer &transformer) {
	return true;
}

} // namespace duckdb
