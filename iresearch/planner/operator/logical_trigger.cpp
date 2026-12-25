#include "iresearch/planner/operator/logical_trigger.hpp"

namespace duckdb {

LogicalTrigger::LogicalTrigger(CorrelatedColumns correlated_columns_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_TRIGGER), correlated_columns(std::move(correlated_columns_p)) {
}

std::vector<ColumnBinding> LogicalTrigger::GetColumnBindings() {
	return GetDerivedColumnBindings();
}

void LogicalTrigger::ResolveTypes() {
	types = children[0]->types;
}

} // namespace duckdb
