#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/statement/call_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCheckpointStatement(PEGTransformer &transformer,
                                                                             const std::optional<bool> &checkpoint_force,
                                                                             const std::optional<Identifier> &catalog_name) {
	auto checkpoint_name = checkpoint_force ? "force_checkpoint" : "checkpoint";
	auto result = std::make_unique<CallStatement>();
	std::vector<std::unique_ptr<ParsedExpression>> children;
	auto function = std::make_unique<FunctionExpression>(checkpoint_name, std::move(children));
	function->BuiltinMutable() = true;
	if (catalog_name) {
		function->GetArgumentsMutable().emplace_back(ConstantExpression::String(catalog_name->GetIdentifierName()));
	}
	result->function = std::move(function);
	return std::move(result);
}
bool PEGTransformerFactory::TransformCheckpointForce(PEGTransformer &transformer) {
	return true;
}

} // namespace duckdb
