#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/statement/call_statement.hpp"
#include "iresearch/parser/statement/execute_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformExecuteJobStatement(PEGTransformer &transformer,
                                                                             const QualifiedName &qualified_name) {
	std::vector<std::unique_ptr<ParsedExpression>> children;
	children.emplace_back(ConstantExpression::String(qualified_name.ToString()));
	auto function = std::make_unique<FunctionExpression>("execute_job", std::move(children));
	function->BuiltinMutable() = true;
	auto result = std::make_unique<CallStatement>();
	result->function = std::move(function);
	return std::move(result);
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformExecuteStatement(PEGTransformer &transformer, const Identifier &identifier,
                                                 std::optional<std::vector<FunctionArgument>> table_function_arguments) {
	auto result = std::make_unique<ExecuteStatement>();
	result->name = identifier;
	if (!table_function_arguments) {
		return std::move(result);
	}
	idx_t param_idx = 0;
	auto &arguments = *table_function_arguments;
	for (idx_t i = 0; i < arguments.size(); i++) {
		auto &arg = arguments[i];
		if (!arguments[i].GetExpression().IsScalar()) {
			throw InvalidInputException("Only scalar parameters, named parameters or NULL supported for EXECUTE");
		}
		if (!arguments[i].GetName().empty() && param_idx != 0) {
			throw NotImplementedException("Mixing named parameters and positional parameters is not supported yet");
		}
		auto param_name = arg.GetName();
		if (arguments[i].GetName().empty()) {
			param_name = Identifier(absl::StrCat(param_idx + 1));
			if (param_idx != i) {
				throw NotImplementedException("Mixing named parameters and positional parameters is not supported yet");
			}
			param_idx++;
		}
		arg.GetExpressionMutable()->ClearAlias();
		result->named_values[std::move(param_name)] = std::move(arg.GetExpressionMutable());
	}
	return std::move(result);
}

} // namespace duckdb
