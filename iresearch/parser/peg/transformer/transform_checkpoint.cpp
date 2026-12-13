#include "iresearch/parser/statement/checkpoint_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

unique_ptr<SQLStatement> PEGTransformerFactory::TransformCheckpointStatement(PEGTransformer &transformer,
                                                                             const optional<bool> &checkpoint_force,
                                                                             const optional<Identifier> &catalog_name) {
	return make_uniq<CheckpointStatement>(checkpoint_force.has_value(), catalog_name.value_or(Identifier()));
}
bool PEGTransformerFactory::TransformCheckpointForce(PEGTransformer &transformer) {
	return true;
}

} // namespace duckdb
