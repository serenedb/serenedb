#include "iresearch/parser/statement/pragma_statement.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"

namespace duckdb {
std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformPragmaStatement(PEGTransformer &transformer,
                                                std::unique_ptr<SQLStatement> pragma_assign_or_function) {
	return pragma_assign_or_function;
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformPragmaAssign(PEGTransformer &transformer, const Identifier &setting_name,
                                             std::vector<std::unique_ptr<ParsedExpression>> variable_list) {
	// Rule: PragmaAssign <- SettingName '=' Expression
	auto result = std::make_unique<PragmaStatement>();
	auto &info = *result->info;
	info.name = setting_name;
	if (variable_list.size() != 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("PRAGMA statement with assignment should contain exactly one parameter"));
	}
	auto &expr = variable_list[0];
	if (expr->GetExpressionType() == ExpressionType::COLUMN_REF) {
		auto &colref = expr->Cast<ColumnRefExpression>();
		if (!colref.IsQualified()) {
			info.parameters.emplace_back(ConstantExpression::String(colref.GetColumnName().GetIdentifierName()));
		} else {
			info.parameters.emplace_back(ConstantExpression::String(expr->ToString()));
		}
	} else {
		info.parameters.emplace_back(std::move(expr));
	}
	// SQLite does not distinguish between:
	// "PRAGMA table_info='integers'"
	// "PRAGMA table_info('integers')"
	// for compatibility, any pragmas that match the SQLite ones are parsed as calls
	identifier_set_t sqlite_compat_pragmas {"table_info"};
	if (sqlite_compat_pragmas.find(info.name) != sqlite_compat_pragmas.end()) {
		return std::move(result);
	}
	auto set_statement = std::make_unique<SetVariableStatement>(info.name, std::move(info.parameters[0]), SetScope::AUTOMATIC);
	return std::move(set_statement);
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformPragmaFunction(PEGTransformer &transformer, const Identifier &pragma_name,
                                               std::optional<std::vector<std::unique_ptr<ParsedExpression>>> pragma_parameters) {
	// Rule: PragmaFunction <- PragmaName PragmaParameters?
	auto result = std::make_unique<PragmaStatement>();
	result->info->name = pragma_name;
	if (!pragma_parameters) {
		return std::move(result);
	}
	for (auto &parameter : *pragma_parameters) {
		if (parameter->GetExpressionType() == ExpressionType::COMPARE_EQUAL) {
			auto &comp = parameter->Cast<ComparisonExpression>();
			if (comp.Left().GetExpressionType() != ExpressionType::COLUMN_REF) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("Named parameter requires a column reference on the LHS"));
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
