#include "server/parser/statement/checkpoint.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCheckpointStatement(PEGTransformer &transformer,
                                                                             const std::optional<bool> &checkpoint_force,
                                                                             const std::optional<Identifier> &catalog_name) {
	return std::make_unique<CheckpointStatement>(checkpoint_force.has_value(), catalog_name.value_or(Identifier()));
}
bool PEGTransformerFactory::TransformCheckpointForce(PEGTransformer &transformer) {
	return true;
}

} // namespace duckdb
