#include "iresearch/parser/statement/pragma_statement.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"

namespace duckdb {
std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformPragmaStatement(PEGTransformer &transformer, const Identifier &pragma_name,
                                                std::optional<std::vector<std::unique_ptr<ParsedExpression>>> pragma_parameters) {
	auto result = std::make_unique<PragmaStatement>();
	result->info->name = pragma_name;
	if (!pragma_parameters) {
		return std::move(result);
	}
	for (auto &parameter : *pragma_parameters) {
		if (parameter->GetExpressionType() == ExpressionType::COMPARE_EQUAL) {
			auto &comp = parameter->Cast<ComparisonExpression>();
			if (comp.Left().GetExpressionType() != ExpressionType::COLUMN_REF) {
				throw ParserException("Named parameter requires a column reference on the LHS");
			}
			auto &columnref = comp.Left().Cast<ColumnRefExpression>();
			result->info->named_parameters.insert(
			    std::make_pair(columnref.GetName().GetIdentifierName(), std::move(comp.RightMutable())));
		} else if (parameter->GetExpressionType() == ExpressionType::COLUMN_REF) {
			auto &colref = parameter->Cast<ColumnRefExpression>();
			if (!colref.IsQualified()) {
				result->info->parameters.emplace_back(
				    ConstantExpression::String(colref.GetColumnName().GetIdentifierName()));
			} else {
				result->info->parameters.emplace_back(ConstantExpression::String(parameter->ToString()));
			}
		} else {
			result->info->parameters.emplace_back(std::move(parameter));
		}
	}
	return std::move(result);
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformPragmaParameters(PEGTransformer &transformer,
                                                 std::vector<std::unique_ptr<ParsedExpression>> expression) {
	return expression;
}

} // namespace duckdb
