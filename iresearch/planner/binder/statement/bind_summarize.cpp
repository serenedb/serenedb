#include "iresearch/planner/binder.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/tableref/bound_ref_wrapper.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/expression/star_expression.hpp"

namespace duckdb {

static std::unique_ptr<ParsedExpression> SummarizeWrapUnnest(std::vector<std::unique_ptr<ParsedExpression>> &children,
                                                        const std::string &alias) {
	auto list_function = std::make_unique<FunctionExpression>("list_value", std::move(children));
	std::vector<std::unique_ptr<ParsedExpression>> unnest_children;
	unnest_children.push_back(std::move(list_function));
	auto unnest_function = std::make_unique<FunctionExpression>("unnest", std::move(unnest_children));
	unnest_function->SetAlias(Identifier(alias));
	return std::move(unnest_function);
}

static std::unique_ptr<ParsedExpression> SummarizeCreateAggregate(const std::string &aggregate, Identifier column_name) {
	std::vector<std::unique_ptr<ParsedExpression>> children;
	children.push_back(std::make_unique<ColumnRefExpression>(std::move(column_name)));
	auto aggregate_function = std::make_unique<FunctionExpression>(Identifier(aggregate), std::move(children));
	auto cast_function = std::make_unique<CastExpression>(LogicalType::VARCHAR, std::move(aggregate_function));
	return std::move(cast_function);
}

static std::unique_ptr<ParsedExpression> SummarizeCreateQuartile(Identifier column_name, int64_t quartile) {
	std::vector<std::unique_ptr<ParsedExpression>> children;
	children.push_back(std::make_unique<ColumnRefExpression>(std::move(column_name)));
	children.push_back(ConstantExpression::FromValue(
	    Value::LIST(LogicalType::FLOAT, {Value::FLOAT(0.25), Value::FLOAT(0.5), Value::FLOAT(0.75)})));
	std::vector<std::unique_ptr<ParsedExpression>> extract_children;
	extract_children.push_back(std::make_unique<FunctionExpression>("approx_quantile", std::move(children)));
	extract_children.push_back(ConstantExpression::FromValue(Value::BIGINT(quartile)));
	auto extract = std::make_unique<FunctionExpression>("list_extract", std::move(extract_children));
	return std::make_unique<CastExpression>(LogicalType::VARCHAR, std::move(extract));
}

static std::unique_ptr<ParsedExpression> SummarizeCreateCountStar() {
	std::vector<std::unique_ptr<ParsedExpression>> children;
	auto aggregate_function = std::make_unique<FunctionExpression>("count_star", std::move(children));
	return std::move(aggregate_function);
}

static std::unique_ptr<ParsedExpression> SummarizeCreateBinaryFunction(const std::string &op, std::unique_ptr<ParsedExpression> left,
                                                                  std::unique_ptr<ParsedExpression> right) {
	std::vector<std::unique_ptr<ParsedExpression>> children;
	children.push_back(std::move(left));
	children.push_back(std::move(right));
	auto binary_function = std::make_unique<FunctionExpression>(Identifier(op), std::move(children));
	return std::move(binary_function);
}

static std::unique_ptr<ParsedExpression> SummarizeCreateNullPercentage(Identifier column_name) {
	auto count_star = std::make_unique<CastExpression>(LogicalType::DOUBLE, SummarizeCreateCountStar());
	auto count =
	    std::make_unique<CastExpression>(LogicalType::DOUBLE, SummarizeCreateAggregate("count", std::move(column_name)));
	auto null_percentage = SummarizeCreateBinaryFunction("/", std::move(count), std::move(count_star));
	auto negate_x =
	    SummarizeCreateBinaryFunction("-", ConstantExpression::FromValue(Value::DOUBLE(1)), std::move(null_percentage));
	auto percentage_x =
	    SummarizeCreateBinaryFunction("*", std::move(negate_x), ConstantExpression::FromValue(Value::DOUBLE(100)));

	auto comp_expr = std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_GREATERTHAN, SummarizeCreateCountStar(),
	                                                 ConstantExpression::FromValue(Value::BIGINT(0)));
	auto case_expr = std::make_unique<CaseExpression>();
	CaseCheck check;
	check.when_expr = std::move(comp_expr);
	check.then_expr = std::move(percentage_x);
	case_expr->CaseChecksMutable().push_back(std::move(check));
	case_expr->ElseMutable() = ConstantExpression::Null();

	return std::make_unique<CastExpression>(LogicalType::DECIMAL(9, 2), std::move(case_expr));
}

BoundStatement Binder::BindSummarize(ShowRef &ref) {
	std::unique_ptr<QueryNode> query;
	if (ref.query) {
		query = std::move(ref.query);
	} else {
		auto table_name = QualifiedName::Parse(ref.GetTableName().GetIdentifierName());
		auto node = std::make_unique<SelectNode>();
		node->select_list.push_back(std::make_unique<StarExpression>());
		auto basetableref = std::make_unique<BaseTableRef>();
		basetableref->SetQualifiedName(table_name);
		node->from_table = std::move(basetableref);
		query = std::move(node);
	}

	// Bind the source once to discover its columns and retain the plan for the summarize query.
	auto source_select = std::make_unique<SelectStatement>();
	source_select->node = std::move(query);
	auto source_ref = std::make_unique<SubqueryRef>(std::move(source_select), "summarize_tbl");
	auto child_binder = Binder::CreateBinder(context, this);
	auto plan = child_binder->Bind(*source_ref);
	D_ASSERT(plan.types.size() == plan.names.size());
	ErrorData error;
	auto source_binding = child_binder->bind_context.GetBinding(BindingAlias(source_ref->alias), error);
	if (!source_binding) {
		error.Throw();
	}
	const auto &keys = source_binding->GetColumnNames();
	std::vector<std::unique_ptr<ParsedExpression>> name_children;
	std::vector<std::unique_ptr<ParsedExpression>> type_children;
	std::vector<std::unique_ptr<ParsedExpression>> min_children;
	std::vector<std::unique_ptr<ParsedExpression>> max_children;
	std::vector<std::unique_ptr<ParsedExpression>> unique_children;
	std::vector<std::unique_ptr<ParsedExpression>> avg_children;
	std::vector<std::unique_ptr<ParsedExpression>> std_children;
	std::vector<std::unique_ptr<ParsedExpression>> q25_children;
	std::vector<std::unique_ptr<ParsedExpression>> q50_children;
	std::vector<std::unique_ptr<ParsedExpression>> q75_children;
	std::vector<std::unique_ptr<ParsedExpression>> count_children;
	std::vector<std::unique_ptr<ParsedExpression>> null_percentage_children;
	for (idx_t i = 0; i < plan.names.size(); i++) {
		name_children.push_back(ConstantExpression::String(plan.names[i].GetIdentifierName()));
		type_children.push_back(ConstantExpression::String(plan.types[i].ToString()));
		min_children.push_back(SummarizeCreateAggregate("min", keys[i]));
		max_children.push_back(SummarizeCreateAggregate("max", keys[i]));
		unique_children.push_back(
		    std::make_unique<CastExpression>(LogicalType::BIGINT, SummarizeCreateAggregate("approx_count_distinct", keys[i])));
		if (plan.types[i].IsNumeric() || plan.types[i].IsTemporal()) {
			avg_children.push_back(SummarizeCreateAggregate("avg", keys[i]));
		} else {
			avg_children.push_back(ConstantExpression::Null());
		}
		if (plan.types[i].IsNumeric()) {
			std_children.push_back(SummarizeCreateAggregate("stddev", keys[i]));
		} else {
			std_children.push_back(ConstantExpression::Null());
		}
		if (plan.types[i].IsNumeric() || plan.types[i].IsTemporal()) {
			q25_children.push_back(SummarizeCreateQuartile(keys[i], 1));
			q50_children.push_back(SummarizeCreateQuartile(keys[i], 2));
			q75_children.push_back(SummarizeCreateQuartile(keys[i], 3));
		} else {
			q25_children.push_back(ConstantExpression::Null());
			q50_children.push_back(ConstantExpression::Null());
			q75_children.push_back(ConstantExpression::Null());
		}
		count_children.push_back(SummarizeCreateCountStar());
		null_percentage_children.push_back(SummarizeCreateNullPercentage(keys[i]));
	}

	auto select_node = std::make_unique<SelectNode>();
	select_node->select_list.push_back(SummarizeWrapUnnest(name_children, "column_name"));
	select_node->select_list.push_back(SummarizeWrapUnnest(type_children, "column_type"));
	select_node->select_list.push_back(SummarizeWrapUnnest(min_children, "min"));
	select_node->select_list.push_back(SummarizeWrapUnnest(max_children, "max"));
	select_node->select_list.push_back(SummarizeWrapUnnest(unique_children, "approx_unique"));
	select_node->select_list.push_back(SummarizeWrapUnnest(avg_children, "avg"));
	select_node->select_list.push_back(SummarizeWrapUnnest(std_children, "std"));
	select_node->select_list.push_back(SummarizeWrapUnnest(q25_children, "q25"));
	select_node->select_list.push_back(SummarizeWrapUnnest(q50_children, "q50"));
	select_node->select_list.push_back(SummarizeWrapUnnest(q75_children, "q75"));
	select_node->select_list.push_back(SummarizeWrapUnnest(count_children, "count"));
	select_node->select_list.push_back(SummarizeWrapUnnest(null_percentage_children, "null_percentage"));
	MoveCorrelatedExpressions(*child_binder);
	select_node->from_table = std::make_unique<BoundRefWrapper>(std::move(plan), std::move(child_binder));

	auto select_stmt = std::make_unique<SelectStatement>();
	select_stmt->node = std::move(select_node);
	auto subquery = std::make_unique<SubqueryRef>(std::move(select_stmt));
	return Bind(*subquery);
}

} // namespace duckdb
