#include "iresearch/parser/statement/detach_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDetachStatement(PEGTransformer &transformer,
                                                                         const bool &has_result,
                                                                         const std::optional<bool> &if_exists,
                                                                         const Identifier &catalog_name) {
	auto result = std::make_unique<DetachStatement>();
	auto info = std::make_unique<DetachInfo>();
	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	info->name = catalog_name;
	result->info = std::move(info);
	return std::move(result);
}

} // namespace duckdb
