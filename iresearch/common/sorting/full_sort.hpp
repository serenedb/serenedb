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

	FullSort(ClientContext &client, const std::vector<BoundOrderByNode> &order_bys, const Types &payload_types,
	         bool require_payload = false);

public:
	//===--------------------------------------------------------------------===//
	// Sink Interface
	//===--------------------------------------------------------------------===//
	std::unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;
	std::unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &client) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(ClientContext &client, OperatorSinkFinalizeInput &finalize) const override;
	ProgressData GetSinkProgress(ClientContext &context, GlobalSinkState &gstate,
	                             const ProgressData source_progress) const override;

public:
	//===--------------------------------------------------------------------===//
	// Source Interface
	//===--------------------------------------------------------------------===//
	std::unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context, GlobalSinkState &sink) const override;

public:
	//===--------------------------------------------------------------------===//
	// Non-Standard Interface
	//===--------------------------------------------------------------------===//
	SourceResultType MaterializeColumnData(ExecutionContext &context, idx_t hash_bin,
	                                       OperatorSourceInput &source) const override;
	HashGroupPtr GetColumnData(idx_t hash_bin, OperatorSourceInput &source) const override;

	SourceResultType MaterializeSortedRun(ExecutionContext &context, idx_t hash_bin,
	                                      OperatorSourceInput &source) const override;
	SortedRunPtr GetSortedRun(ClientContext &client, idx_t hash_bin, OperatorSourceInput &source) const override;

	const ChunkRows &GetHashGroups(GlobalSourceState &global_state) const override;

public:
	// OVER(...) (sorting)
	Orders orders;
	//! Are we creating a dummy payload column?
	bool force_payload = false;
	// Key columns that must be computed
	std::vector<std::unique_ptr<Expression>> sort_exprs;
	//! Common sort description
	std::unique_ptr<Sort> sort;

private:
	SourceResultType MaterializeSortedData(ExecutionContext &context, bool build_runs,
	                                       OperatorSourceInput &source) const;
};

} // namespace duckdb
