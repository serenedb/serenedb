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

#include "iresearch/common/sorting/sort_strategy.hpp"
#include "iresearch/common/sorting/clustered_sort.hpp"
#include "iresearch/common/sorting/full_sort.hpp"
#include "iresearch/common/sorting/hashed_sort.hpp"
#include "iresearch/common/sorting/natural_sort.hpp"
#include "iresearch/common/sorting/partitioned_sort.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// SortStrategy
//===--------------------------------------------------------------------===//
SortStrategy::SortStrategy(const Types &input_types) : payload_types(input_types) {
	// The payload prefix is the same as the input schema
	for (column_t i = 0; i < payload_types.size(); ++i) {
		scan_ids.emplace_back(i);
	}
}

void SortStrategy::Synchronize(ClientContext &client, const GlobalSinkState &source, GlobalSinkState &target) const {
}

void SortStrategy::SortColumnData(ExecutionContext &context, hash_t hash_bin,
                                  OperatorSinkFinalizeInput &finalize) const {
	//	Nothing to sort
	return;
}

std::vector<idx_t> SortStrategy::GetPartitionBegins(idx_t hash_bin, OperatorSourceInput &source) const {
	return {};
}

std::unique_ptr<LocalSourceState> SortStrategy::GetLocalSourceState(ExecutionContext &context,
                                                               GlobalSourceState &gstate) const {
	return std::make_unique<LocalSourceState>();
}

std::unique_ptr<SortStrategy> SortStrategy::Factory(ClientContext &client,
                                               const std::vector<std::unique_ptr<Expression>> &partition_bys,
                                               const std::vector<BoundOrderByNode> &order_bys, const Types &payload_types,
                                               const std::vector<std::unique_ptr<BaseStatistics>> &partitions_stats,
                                               const OperatorPartitionInfo &partition_info, idx_t estimated_cardinality,
                                               bool require_payload, bool for_window) {
	const auto may_be_ordered =
	    for_window && (partition_info.RequiresBatchIndex() || TaskScheduler::QueryThreads(client) == 1);
	if (partition_info.RequiresPartitionColumns()) {
		return std::make_unique<PartitionedSort>(client, order_bys, payload_types, partition_info, require_payload);
	} else if (!partition_bys.empty() && may_be_ordered) {
		return std::make_unique<ClusteredSort>(client, partition_bys, order_bys, payload_types, partitions_stats,
		                                       estimated_cardinality, require_payload);
	} else if (!partition_bys.empty()) {
		return std::make_unique<HashedSort>(client, partition_bys, order_bys, payload_types, partitions_stats,
		                             estimated_cardinality, require_payload, for_window);
	} else if (!order_bys.empty()) {
		return std::make_unique<FullSort>(client, order_bys, payload_types, require_payload, may_be_ordered);
	} else {
		return std::make_unique<NaturalSort>(payload_types);
	}
}

//===--------------------------------------------------------------------===//
// NextBatch
//===--------------------------------------------------------------------===//
SinkNextBatchType SortStrategy::NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &batch) const {
	return SinkNextBatchType::READY;
}

void SortStrategy::RegisterHyperLogLog(LocalSinkState &, ParallelHyperLogLogLocalState &) const {
	// NOP for all but HashedSort
}

} // namespace duckdb
