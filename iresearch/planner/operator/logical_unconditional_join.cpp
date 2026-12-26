////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/planner/operator/logical_unconditional_join.hpp"

namespace duckdb {

LogicalUnconditionalJoin::LogicalUnconditionalJoin(LogicalOperatorType logical_type, std::unique_ptr<LogicalOperator> left,
                                                   std::unique_ptr<LogicalOperator> right)
    : LogicalOperator(logical_type) {
	D_ASSERT(left);
	D_ASSERT(right);
	children.push_back(std::move(left));
	children.push_back(std::move(right));
}

std::vector<ColumnBinding> LogicalUnconditionalJoin::GetColumnBindings() {
	return GetDerivedColumnBindings();
}

optional_ptr<LogicalOperator> LogicalUnconditionalJoin::GetBindingChild() {
	return children[0].get();
}

void LogicalUnconditionalJoin::DeriveColumnBindings(std::vector<ColumnBinding> &bindings) {
	auto right_bindings = children[1]->GetColumnBindings();
	bindings.insert(bindings.end(), right_bindings.begin(), right_bindings.end());
}

void LogicalUnconditionalJoin::ResolveTypes() {
	types.insert(types.end(), children[0]->types.begin(), children[0]->types.end());
	types.insert(types.end(), children[1]->types.begin(), children[1]->types.end());
}

} // namespace duckdb
