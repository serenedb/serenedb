//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/sorting/hashed_sort.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/sorting/sort_strategy.hpp"

namespace duckdb {

class HashedSort : public SortStrategy {
public:
	using Orders = std::vector<BoundOrderByNode>;
	using Types = std::vector<LogicalType>;
	using HashGroupPtr = std::unique_ptr<ColumnDataCollection>;

	static void GenerateOrderings(Orders &partitions, Orders &orders,
	                              const std::vector<std::unique_ptr<Expression>> &partition_bys, const Orders &order_bys,
	                              const std::vector<std::unique_ptr<BaseStatistics>> &partitions_stats);

	HashedSort(ClientContext &context, const std::vector<std::unique_ptr<Expression>> &partition_bys,
	           const std::vector<BoundOrderByNode> &order_bys, const Types &payload_types,
	           const std::vector<std::unique_ptr<BaseStatistics>> &partitions_stats, idx_t estimated_cardinality,
	           bool group_partitions = false);

public:
	//===--------------------------------------------------------------------===//
	// Sink Interface
	//===--------------------------------------------------------------------===//
	std::unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const final;
	std::unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &client) const final;
	SinkNextBatchType NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &batch) const final;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const final;
	SinkResultType SinkPayload(ExecutionContext &context, const DataChunk &payload, OperatorSinkInput &input) const;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const final;
	SinkFinalizeType Finalize(ClientContext &client, OperatorSinkFinalizeInput &finalize) const final;
	void Synchronize(ClientContext &client, const GlobalSinkState &source, GlobalSinkState &target) const final;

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
	std::vector<idx_t> GetPartitionBegins(idx_t hash_bin, OperatorSourceInput &source) const final;

	SortedGroup GetSortedGroup(idx_t hash_bin, GlobalSinkState &gstate) const final;

	const ChunkRows &GetHashGroups(GlobalSourceState &global_state) const final;

	void RegisterHyperLogLog(LocalSinkState &local_state, ParallelHyperLogLogLocalState &hll_state) const final;

public:
	//! The host's estimated row count
	const idx_t estimated_cardinality;
	const bool group_partitions;
	const bool in_scan_order;

	//! The PARTITION BY sorting
	Orders partitions;
	//! The ORDER BY sorting
	Orders orders;
	//! The partition columns
	std::vector<column_t> partition_ids;
	//! The payload columns corresponding to the PARTITION BY keys
	std::vector<column_t> partition_key_ids;
	//! The PARTITION BY key types
	std::vector<LogicalType> partition_key_types;
	//! The number of PARTITION BY keys
	idx_t partition_key_count = 0;
	//! Whether single-key hash groups can skip sorting
	bool can_bypass_single_key_sort = false;
	//! Common sort description
	std::unique_ptr<Sort> sort;
};

} // namespace duckdb
