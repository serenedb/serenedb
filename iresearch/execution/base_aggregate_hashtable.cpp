#include "iresearch/execution/base_aggregate_hashtable.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/storage/buffer_manager.hpp"

namespace duckdb {

BaseAggregateHashTable::BaseAggregateHashTable(ClientContext &context, Allocator &allocator,
                                               const std::vector<AggregateObject> &aggregates,
                                               std::vector<LogicalType> payload_types_p)
    : allocator(allocator), buffer_manager(BufferManager::GetBufferManager(context)),
      layout_ptr(std::make_shared<TupleDataLayout>()), payload_types(std::move(payload_types_p)) {
	filter_set.Initialize(context, aggregates, payload_types);
}

bool BaseAggregateHashTable::AllAggregatesClustered(const std::vector<AggregateObject> &aggregates) {
	if (aggregates.empty()) {
		return false;
	}
	for (auto &aggregate : aggregates) {
		if (aggregate.filter || !aggregate.function.GetStateClusterUpdateCallback()) {
			return false;
		}
	}
	return true;
}

idx_t BaseAggregateHashTable::CountAggregatesClustered(const std::vector<AggregateObject> &aggregates) {
	idx_t count = 0;
	for (auto &aggregate : aggregates) {
		if (!aggregate.filter && aggregate.function.GetStateClusterUpdateCallback()) {
			count++;
		}
	}
	return count;
}

idx_t BaseAggregateHashTable::SetDictionaryAddresses(const uintptr_t entries[], const SelectionVector &offsets,
                                                     idx_t row, idx_t count, uintptr_t addresses[]) {
#pragma clang loop unroll_count(4)
	for (; row < count; row++) {
		const auto address = entries[offsets.get_index(row)];
		if (!address) [[unlikely]] {
			break;
		}
		addresses[row] = address;
	}
	return row;
}

} // namespace duckdb
