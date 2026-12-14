#include "iresearch/function/function.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/statement/call_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

unique_ptr<SQLStatement>
PEGTransformerFactory::TransformCallStatement(PEGTransformer &transformer,
                                              const QualifiedName &qualified_table_function,
                                              vector<FunctionArgument> table_function_arguments) {
	auto result = make_uniq<CallStatement>();
	auto function_expression =
	    make_uniq<FunctionExpression>(qualified_table_function, std::move(table_function_arguments));
	result->function = std::move(function_expression);
	return std::move(result);
}

} // namespace duckdb
