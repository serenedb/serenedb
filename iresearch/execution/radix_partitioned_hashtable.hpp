//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/radix_partitioned_hashtable.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/grouping_set_table.hpp"

namespace duckdb {
class GlobalSinkState;
class LocalSinkState;

struct AggregatePartition;

class RadixPartitionedHashTable final : public GroupingSetTable {
public:
	RadixPartitionedHashTable(GroupingSet &grouping_set, const GroupedAggregateData &op,
	                          TupleDataValidityType group_validity);

public:
	bool ReturnsTopGroups() const final {
		return false;
	}
	void AddParams(InsertionOrderPreservingMap<std::string> &result) const final;

public:
	//! Sink Interface
	std::unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const final;
	std::unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const final;
	void ResetGlobalSinkState(ClientContext &context, GlobalSinkState &gstate, idx_t thread_count) const final;
	void ResetLocalSinkState(ExecutionContext &context, GlobalSinkState &gstate, LocalSinkState &lstate) const final;

	void Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input, DataChunk &aggregate_input_chunk,
	          const std::vector<idx_t> &filter) const final;
	void Combine(ExecutionContext &context, GlobalSinkState &gstate, LocalSinkState &lstate) const final;
	void Finalize(ClientContext &context, GlobalSinkState &gstate) const final;
	static void SetMultiScan(GlobalSinkState &sink);

public:
	//! Source interface
	std::unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const final;
	std::unique_ptr<LocalSourceState> GetLocalSourceState(ExecutionContext &context) const final;
	void ResetGlobalSourceState(ClientContext &context, GlobalSourceState &gstate) const final;
	void ResetLocalSourceState(ExecutionContext &context, LocalSourceState &lstate) const final;

	SourceResultType GetData(ExecutionContext &context, DataChunk &chunk, GlobalSinkState &sink,
	                         OperatorSourceInput &input) const final;

	ProgressData GetProgress(ClientContext &context, GlobalSinkState &sink_p, GlobalSourceState &gstate) const final;

	idx_t MaxThreads(GlobalSinkState &sink) const final;
};

} // namespace duckdb
