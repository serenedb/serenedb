#include "iresearch/execution/operator/aggregate/grouped_aggregate_data.hpp"

namespace duckdb {

idx_t GroupedAggregateData::GroupCount() const {
	return groups.size();
}

const vector<vector<ProjectionIndex>> &GroupedAggregateData::GetGroupingFunctions() const {
	return grouping_functions;
}

namespace {

bool HasUncollatedComparison(const LogicalType &type, bool collated) {
	if (StructType::IsStruct(type)) {
		for (auto &child : StructType::GetChildTypes(type)) {
			if (HasUncollatedComparison(child.second, collated && !type.HasAlias())) {
				return true;
			}
		}
		return false;
	}
	switch (type.id()) {
	case LogicalTypeId::INTERVAL:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::BIT:
	case LogicalTypeId::VARIANT:
		return !collated;
	case LogicalTypeId::LIST:
		return HasUncollatedComparison(ListType::GetChildType(type), collated && !type.HasAlias());
	case LogicalTypeId::ARRAY:
		return HasUncollatedComparison(ArrayType::GetChildType(type), collated && !type.HasAlias());
	case LogicalTypeId::MAP:
		return HasUncollatedComparison(MapType::KeyType(type), false) ||
		       HasUncollatedComparison(MapType::ValueType(type), false);
	case LogicalTypeId::UNION:
		for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
			if (HasUncollatedComparison(UnionType::GetMemberType(type, i), false)) {
				return true;
			}
		}
		return false;
	default:
		return false;
	}
}

} // namespace

bool GroupedAggregateData::CanLimitGroups(const vector<unique_ptr<Expression>> &groups,
                                          const vector<unique_ptr<Expression>> &aggregates,
                                          const vector<GroupingSet> &grouping_sets, bool has_grouping_functions) {
	if (groups.empty() || grouping_sets.size() > 1 || has_grouping_functions) {
		return false;
	}
	D_ASSERT(grouping_sets.empty() || grouping_sets[0].size() == groups.size());
	for (auto &aggregate : aggregates) {
		auto &bound = aggregate->Cast<BoundAggregateExpression>();
		if (bound.IsDistinct() || bound.GetOrderBys()) {
			return false;
		}
	}
	return true;
}

bool GroupedAggregateData::SortKeysMatchValues(const vector<unique_ptr<Expression>> &keys) {
	for (auto &key : keys) {
		if (HasUncollatedComparison(key->GetReturnType(), true)) {
			return false;
		}
	}
	return true;
}

void GroupedAggregateData::InitializeGroupby(vector<unique_ptr<Expression>> groups,
                                             vector<unique_ptr<Expression>> expressions,
                                             vector<unsafe_vector<ProjectionIndex>> grouping_functions) {
	InitializeGroupbyGroups(std::move(groups));
	vector<LogicalType> payload_types_filters;

	SetGroupingFunctions(grouping_functions);

	filter_count = 0;
	for (auto &expr : expressions) {
		D_ASSERT(expr->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE);
		D_ASSERT(expr->IsAggregate());
		auto &aggr = expr->Cast<BoundAggregateExpression>();
		bindings.push_back(&aggr);

		aggregate_return_types.push_back(aggr.GetReturnType());
		for (auto &child : aggr.GetChildren()) {
			payload_types.push_back(child->GetReturnType());
		}
		if (aggr.GetFilter()) {
			filter_count++;
			payload_types_filters.push_back(aggr.GetFilter()->GetReturnType());
		}
		if (!aggr.Function().HasStateCombineCallback()) {
			throw InternalException("Aggregate function %s is missing a combine method", aggr.Function().GetName());
		}
		aggregates.push_back(std::move(expr));
	}
	for (const auto &pay_filters : payload_types_filters) {
		payload_types.push_back(pay_filters);
	}
}

void GroupedAggregateData::InitializeDistinct(const unique_ptr<Expression> &aggregate,
                                              const vector<unique_ptr<Expression>> *groups_p) {
	auto &aggr = aggregate->Cast<BoundAggregateExpression>();
	D_ASSERT(aggr.IsDistinct());

	// Add the (empty in ungrouped case) groups of the aggregates
	InitializeDistinctGroups(groups_p);

	// bindings.push_back(&aggr);
	filter_count = 0;
	aggregate_return_types.push_back(aggr.GetReturnType());
	for (idx_t i = 0; i < aggr.GetChildren().size(); i++) {
		auto &child = aggr.GetChildren()[i];
		group_types.push_back(child->GetReturnType());
		groups.push_back(child->Copy());
		payload_types.push_back(child->GetReturnType());
		if (aggr.GetFilter()) {
			filter_count++;
		}
	}
	if (!aggr.Function().HasStateCombineCallback()) {
		throw InternalException("Aggregate function %s is missing a combine method", aggr.Function().GetName());
	}
}

void GroupedAggregateData::InitializeDistinctGroups(const vector<unique_ptr<Expression>> *groups_p) {
	if (!groups_p) {
		return;
	}
	for (auto &expr : *groups_p) {
		group_types.push_back(expr->GetReturnType());
		groups.push_back(expr->Copy());
	}
}

void GroupedAggregateData::InitializeGroupbyGroups(vector<unique_ptr<Expression>> groups) {
	// Add all the expressions of the group by clause
	for (auto &expr : groups) {
		group_types.push_back(expr->GetReturnType());
	}
	this->groups = std::move(groups);
}

void GroupedAggregateData::SetGroupingFunctions(vector<unsafe_vector<ProjectionIndex>> &functions) {
	grouping_functions.reserve(functions.size());
	for (idx_t i = 0; i < functions.size(); i++) {
		grouping_functions.push_back(std::move(functions[i]));
	}
}

} // namespace duckdb
