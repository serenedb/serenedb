#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"

namespace duckdb {

LogicalFilter::LogicalFilter(std::unique_ptr<Expression> expression) : LogicalOperator(LogicalOperatorType::LOGICAL_FILTER) {
	expressions.push_back(std::move(expression));
	SplitPredicates(expressions);
}

LogicalFilter::LogicalFilter() : LogicalOperator(LogicalOperatorType::LOGICAL_FILTER) {
}

void LogicalFilter::ResolveTypes() {
	types = MapTypes(children[0]->types, projection_map);
}

std::vector<ColumnBinding> LogicalFilter::GetColumnBindings() {
	return GetDerivedColumnBindings();
}

optional_ptr<LogicalOperator> LogicalFilter::GetBindingChild() {
	return children[0].get();
}

void LogicalFilter::DeriveColumnBindings(std::vector<ColumnBinding> &bindings) {
	if (!projection_map.empty()) {
		bindings = MapBindings(bindings, projection_map);
	}
}

// Split the predicates separated by AND statements
// These are the predicates that are safe to push down because all of them MUST
// be true
bool LogicalFilter::SplitPredicates(std::vector<std::unique_ptr<Expression>> &expressions) {
	bool found_conjunction = false;
	for (idx_t i = 0; i < expressions.size(); i++) {
		if (expressions[i]->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
			auto &conjunction = expressions[i]->Cast<BoundConjunctionExpression>();
			found_conjunction = true;
			// AND expression, append the other children
			for (idx_t k = 1; k < conjunction.GetChildrenMutable().size(); k++) {
				expressions.push_back(std::move(conjunction.GetChildrenMutable()[k]));
			}
			// replace this expression with the first child of the conjunction
			expressions[i] = std::move(conjunction.GetChildrenMutable()[0]);
			// we move back by one so the right child is checked again
			// in case it is an AND expression as well
			i--;
		}
	}
	return found_conjunction;
}

std::unique_ptr<LogicalOperator> LogicalFilter::SelectColumns(std::unique_ptr<LogicalOperator> op,
                                                              const std::vector<ColumnBinding> &columns) {
	const auto bindings = op->GetColumnBindings();
	if (bindings == columns) {
		return op;
	}
	const ColumnPositions positions(bindings);
	auto filter = std::make_unique<LogicalFilter>();
	filter->projection_map.reserve(columns.size());
	for (auto &column : columns) {
		filter->projection_map.emplace_back(positions.Find(column).GetIndex());
	}
	if (op->has_estimated_cardinality) {
		filter->SetEstimatedCardinality(op->estimated_cardinality);
	}
	filter->children.push_back(std::move(op));
	return filter;
}

} // namespace duckdb
