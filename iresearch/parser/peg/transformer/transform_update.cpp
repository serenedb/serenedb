#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformUpdateStatement(
    PEGTransformer &transformer, std::optional<CommonTableExpressionMap> with_clause, std::unique_ptr<TableRef> update_target,
    std::unique_ptr<UpdateSetInfo> update_set_clause, std::optional<std::unique_ptr<TableRef>> from_clause,
    std::optional<std::unique_ptr<ParsedExpression>> where_clause,
    std::optional<std::vector<std::unique_ptr<ParsedExpression>>> returning_clause) {
	auto result = std::make_unique<UpdateStatement>();
	auto &node = *result->node;
	if (with_clause) {
		node.cte_map = std::move(*with_clause);
	}
	node.table = std::move(update_target);
	node.set_info = std::move(update_set_clause);
	if (from_clause) {
		node.from_table = std::move(*from_clause);
	}
	if (where_clause) {
		node.set_info->condition = std::move(*where_clause);
	}
	if (returning_clause) {
		node.returning_list = std::move(*returning_clause);
	}
	return std::move(result);
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformBaseTableSet(PEGTransformer &transformer,
                                                                  std::unique_ptr<BaseTableRef> base_table_name) {
	return std::move(base_table_name);
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformBaseTableAliasSet(PEGTransformer &transformer,
                                                                       std::unique_ptr<BaseTableRef> base_table_name,
                                                                       const std::optional<Identifier> &update_alias) {
	if (update_alias) {
		base_table_name->alias = *update_alias;
	}
	return std::move(base_table_name);
}

Identifier PEGTransformerFactory::TransformUpdateAlias(PEGTransformer &transformer, const bool &has_result,
                                                       const Identifier &col_id) {
	return Identifier(col_id);
}

std::unique_ptr<UpdateSetInfo> PEGTransformerFactory::TransformUpdateSetTuple(PEGTransformer &transformer,
                                                                         const std::vector<Identifier> &column_name,
                                                                         std::unique_ptr<ParsedExpression> expression) {
	auto result = std::make_unique<UpdateSetInfo>();
	result->columns = column_name;

	bool is_row_assignment = false;
	if (expression->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func_ref = expression->Cast<FunctionExpression>();
		if (func_ref.FunctionName() == "row") {
			is_row_assignment = true;
		}
	}

	if (is_row_assignment) {
		auto &func_expr = expression->Cast<FunctionExpression>();
		if (func_expr.GetArguments().size() != result->columns.size()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Could not perform assignment, expected ", result->columns.size(), " values, got ",
			                        func_expr.GetArguments().size()));
		}
		for (auto &arg : func_expr.GetArgumentsMutable()) {
			result->expressions.push_back(std::move(arg.GetExpressionMutable()));
		}
	} else {
		result->expressions.reserve(result->columns.size());
		for (idx_t i = 0; i < result->columns.size(); i++) {
			result->expressions.push_back(expression->Copy());
		}
	}

	return result;
}

std::unique_ptr<UpdateSetInfo>
PEGTransformerFactory::TransformUpdateSetElementList(PEGTransformer &transformer,
                                                     std::vector<UpdateSetElement> update_set_element) {
	auto result = std::make_unique<UpdateSetInfo>();
	for (auto &element : update_set_element) {
		result->columns.emplace_back(std::move(element.column));
		result->column_locations.push_back(element.location);
		result->expressions.push_back(std::move(element.expression));
	}
	return result;
}

UpdateSetElement PEGTransformerFactory::TransformUpdateSetElement(PEGTransformer &transformer,
                                                                  const std::string &update_set_column_target,
                                                                  std::unique_ptr<ParsedExpression> expression,
                                                                  optional_idx query_location) {
	return {update_set_column_target, std::move(expression), query_location};
}

std::string PEGTransformerFactory::TransformUpdateSetColumnTarget(PEGTransformer &transformer, const Identifier &column_name,
                                                             const std::optional<std::vector<Identifier>> &dot_identifier) {
	if (dot_identifier) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Qualified column names in UPDATE .. SET not supported"));
	}
	return column_name.GetIdentifierName();
}

} // namespace duckdb
