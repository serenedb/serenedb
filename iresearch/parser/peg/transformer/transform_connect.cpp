#include "iresearch/parser/peg/ast/generic_copy_option.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/connect_statement.hpp"
#include "iresearch/parser/statement/disconnect_statement.hpp"

namespace duckdb {

std::unique_ptr<ConnectInfo> PEGTransformerFactory::TransformLocalSessionTarget(PEGTransformer &transformer) {
	auto result = std::make_unique<ConnectInfo>();
	result->target_is_local = true;
	return result;
}

std::unique_ptr<ConnectInfo> PEGTransformerFactory::TransformStringSessionTarget(
    PEGTransformer &transformer, const std::string &string_literal,
    const std::optional<std::vector<GenericCopyOption>> &generic_copy_option_list) {
	auto result = std::make_unique<ConnectInfo>();
	result->name = Identifier(string_literal);
	result->name_is_string_literal = true;
	if (!generic_copy_option_list) {
		return result;
	}
	SplitGenericOptions(*generic_copy_option_list, result->parsed_options, result->options, "CONNECT");
	return result;
}

std::unique_ptr<ConnectInfo> PEGTransformerFactory::TransformCatalogSessionTarget(PEGTransformer &transformer,
                                                                             const Identifier &catalog_name) {
	auto result = std::make_unique<ConnectInfo>();
	result->name = catalog_name;
	return result;
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformConnectStatement(PEGTransformer &transformer,
                                                 std::optional<std::unique_ptr<ConnectInfo>> session_target) {
	auto info = std::make_unique<ConnectInfo>();
	if (session_target) {
		info = std::move(*session_target);
	}
	auto result = std::make_unique<ConnectStatement>();
	result->info = std::move(info);
	return std::move(result);
}

// DisconnectStatement <- 'DISCONNECT'
std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDisconnectStatement(PEGTransformer &transformer) {
	auto result = std::make_unique<DisconnectStatement>();
	result->info = std::make_unique<DisconnectInfo>();
	return std::move(result);
}

} // namespace duckdb
