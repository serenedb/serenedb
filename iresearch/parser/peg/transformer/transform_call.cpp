#include "iresearch/function/function.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/statement/call_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformCallStatement(PEGTransformer &transformer,
                                              const QualifiedName &qualified_table_function,
                                              std::vector<FunctionArgument> table_function_arguments) {
	auto result = std::make_unique<CallStatement>();
	auto function_expression =
	    std::make_unique<FunctionExpression>(qualified_table_function, std::move(table_function_arguments));
	result->function = std::move(function_expression);
	return std::move(result);
}

} // namespace duckdb
