//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/sorting/full_sort.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/sorting/sort_strategy.hpp"

namespace duckdb {

class FullSort : public SortStrategy {
public:
	using Orders = std::vector<BoundOrderByNode>;

	struct Run {
		idx_t batch;
		idx_t ordinal;
		std::unique_ptr<ColumnDataCollection> rows;
	};

	FullSort(ClientContext &client, const std::vector<BoundOrderByNode> &order_bys, const Types &payload_types,
	         bool may_be_ordered = false, idx_t partition_key_count = 0);

public:
	//===--------------------------------------------------------------------===//
	// Sink Interface
	//===--------------------------------------------------------------------===//
	std::unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const final;
	std::unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &client) const final;
	SinkNextBatchType NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &batch) const final;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const final;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const final;
	SinkFinalizeType Finalize(ClientContext &client, OperatorSinkFinalizeInput &finalize) const final;
	ProgressData GetSinkProgress(ClientContext &context, GlobalSinkState &gstate,
	                             const ProgressData source_progress) const final;

	DataChunk &ComputePayload(DataChunk &chunk, LocalSinkState &lstate) const;
	bool TryCollect(OperatorSinkInput &input) const;
	bool IsOrdered(const GlobalSinkState &gstate) const;
	idx_t GetCollectedSize(const LocalSinkState &lstate) const;
	std::vector<Run> TakeRuns(GlobalSinkState &gstate, optional_ptr<LocalSinkState> owner = nullptr) const;
	bool HasOrder() const {
		return orders.size() > partition_key_count;
	}

public:
	//===--------------------------------------------------------------------===//
	// Source Interface
	//===--------------------------------------------------------------------===//
	std::unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context, GlobalSinkState &sink) const final;

public:
	//===--------------------------------------------------------------------===//
	// Non-Standard Interface
	//===--------------------------------------------------------------------===//
	void SortColumnData(ExecutionContext &context, hash_t hash_bin, OperatorSinkFinalizeInput &finalize) const final;
	SourceResultType MaterializeColumnData(ExecutionContext &context, idx_t hash_bin,
	                                       OperatorSourceInput &source) const final;
	HashGroupPtr GetColumnData(idx_t hash_bin, OperatorSourceInput &source) const final;

	SortedGroup GetSortedGroup(idx_t hash_bin, GlobalSinkState &gstate) const final;

	const ChunkRows &GetHashGroups(GlobalSourceState &global_state) const final;

public:
	// OVER(...) (sorting)
	Orders orders;
	const bool may_be_ordered;
	const idx_t partition_key_count;
	//! Common sort description
	std::unique_ptr<Sort> sort;
};

} // namespace duckdb
