#include "iresearch/planner/operator/logical_aggregate.hpp"

#include "iresearch/common/string_util.hpp"
#include "iresearch/main/config.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

LogicalAggregate::LogicalAggregate(TableIndex group_index, TableIndex aggregate_index,
                                   vector<unique_ptr<Expression>> select_list)
    : LogicalOperator(LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY, std::move(select_list)),
      group_index(group_index), aggregate_index(aggregate_index),
      distinct_validity(TupleDataValidityType::CAN_HAVE_NULL_VALUES) {
}

const Expression &LogicalAggregate::GetExpression(ColumnBinding binding) const {
	if (binding.table_index == group_index) {
		return *groups[binding.column_index];
	}
	if (binding.table_index == aggregate_index) {
		return *expressions[binding.column_index];
	}
	if (binding.table_index == groupings_index) {
		throw InternalException("Groupings function does not have an expression defined");
	}
	throw InternalException("LogicalAggregate::GetExpression - incorrect table index");
}

const Expression &LogicalAggregate::GetGroupExpression(ProjectionIndex group_col_idx) const {
	return GetExpression(ColumnBinding(group_index, group_col_idx));
}

void LogicalAggregate::ResolveTypes() {
	D_ASSERT(groupings_index.IsValid() || grouping_functions.empty());
	for (auto &expr : groups) {
		types.push_back(expr->GetReturnType());
	}
	// get the chunk types from the projection list
	for (auto &expr : expressions) {
		types.push_back(expr->GetReturnType());
	}
	for (idx_t i = 0; i < grouping_functions.size(); i++) {
		types.emplace_back(LogicalType::BIGINT);
	}
}

vector<ColumnBinding> LogicalAggregate::GetColumnBindings() {
	D_ASSERT(groupings_index.IsValid() || grouping_functions.empty());
	vector<ColumnBinding> result;
	result.reserve(groups.size() + expressions.size() + grouping_functions.size());
	for (auto group_col_idx : ProjectionIndex::GetIndexes(groups.size())) {
		result.emplace_back(group_index, group_col_idx);
	}
	for (auto aggr_col_idx : ProjectionIndex::GetIndexes(expressions.size())) {
		result.emplace_back(aggregate_index, aggr_col_idx);
	}
	for (auto grouping_col_idx : ProjectionIndex::GetIndexes(grouping_functions.size())) {
		result.emplace_back(groupings_index, grouping_col_idx);
	}
	return result;
}

InsertionOrderPreservingMap<string> LogicalAggregate::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	const auto append_name = [](string *out, const unique_ptr<Expression> &expr) {
		out->append(expr->GetName().GetIdentifierName());
	};
	result["Groups"] = absl::StrJoin(groups, "\n", append_name);
	result["Expressions"] = absl::StrJoin(expressions, "\n", append_name);
	SetParamsEstimatedCardinality(result);
	return result;
}

idx_t LogicalAggregate::EstimateCardinality(ClientContext &context) {
	if (groups.empty()) {
		// ungrouped aggregate
		return 1;
	}
	return LogicalOperator::EstimateCardinality(context);
}

vector<TableIndex> LogicalAggregate::GetTableIndex() const {
	vector<TableIndex> result {group_index, aggregate_index};
	if (groupings_index.IsValid()) {
		result.push_back(groupings_index);
	}
	return result;
}

string LogicalAggregate::GetName() const {
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings) {
		return absl::StrCat(LogicalOperator::GetName(), " #", group_index.index, ", #", aggregate_index.index, ", #",
		                    groupings_index.index);
	}
#endif
	return LogicalOperator::GetName();
}

} // namespace duckdb
