#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/peg/ast/generic_copy_option.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/parsed_data/external_resource_options.hpp"
#include "iresearch/parser/statement/attach_statement.hpp"
#include "iresearch/parser/statement/connect_statement.hpp"

namespace duckdb {

// Both statements produce a normal ATTACH/CONNECT carrying an ExternalResourceOptions. `NEW TEMPORARY`
// provisions a resource the statement owns; a bare `<name>` borrows a registered one.

//! NEW TEMPORARY EXTERNAL RESOURCE '<type>' [(create opts)] — provision a fresh resource.
std::unique_ptr<ExternalResourceOptions> PEGTransformerFactory::TransformExternalResourceCreateClause(
    PEGTransformer &transformer, const std::string &string_literal,
    const std::optional<std::vector<GenericCopyOption>> &external_resource_creation_options) {
	auto result = std::make_unique<ExternalResourceOptions>();
	result->provider = string_literal;
	if (external_resource_creation_options) {
		CollectGenericOptions(*external_resource_creation_options, result->parsed_params, "EXTERNAL RESOURCE");
	}
	return result;
}

//! EXTERNAL RESOURCE <name> — reference an already-registered resource.
std::unique_ptr<ExternalResourceOptions>
PEGTransformerFactory::TransformExternalResourceReferenceClause(PEGTransformer &transformer, const Identifier &col_id) {
	auto result = std::make_unique<ExternalResourceOptions>();
	result->reference_name = col_id.GetIdentifierName();
	return result;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAttachToExternalResource(
    PEGTransformer &transformer, std::unique_ptr<ExternalResourceOptions> external_resource_source,
    const Identifier &attach_alias, const std::optional<std::vector<GenericCopyOption>> &attach_options) {
	auto result = std::make_unique<AttachStatement>();
	auto info = std::make_unique<AttachInfo>();
	info->on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
	// The alias is mandatory in the grammar: it separates the create params from the attach options.
	info->name = Identifier(attach_alias);
	info->external_resource = std::move(external_resource_source);
	if (attach_options) {
		SplitGenericOptions(*attach_options, info->parsed_options, info->options, "ATTACH");
	}
	result->info = std::move(info);
	return std::move(result);
}

//! CONNECT has no alias separating its options from the recipe's. Borrowing takes no create params, so
//! a list there is the connection's; provisioning claims the first, and a second is refused.
std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformConnectToExternalResource(PEGTransformer &transformer,
                                                          std::unique_ptr<ExternalResourceOptions> external_resource_source,
                                                          const std::optional<std::vector<GenericCopyOption>> &attach_options) {
	auto result = std::make_unique<ConnectStatement>();
	auto info = std::make_unique<ConnectInfo>();
	if (attach_options && external_resource_source->reference_name.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("CONNECT TO NEW TEMPORARY EXTERNAL RESOURCE: the option list belongs to the resource, so "
		                        "the connection cannot take one of its own. Use `ATTACH TO NEW TEMPORARY EXTERNAL "
		                        "RESOURCE ... AS <name> (options); CONNECT <name>;` instead"));
	}
	info->external_resource = std::move(external_resource_source);
	if (attach_options) {
		SplitGenericOptions(*attach_options, info->parsed_options, info->options, "CONNECT");
	}
	result->info = std::move(info);
	return std::move(result);
}

} // namespace duckdb
