//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/grouping_set_table.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/insertion_order_preserving_map.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/execution/physical_operator_states.hpp"
#include "iresearch/execution/operator/aggregate/grouped_aggregate_data.hpp"
#include "iresearch/execution/progress_data.hpp"
#include "iresearch/parser/group_by_node.hpp"

namespace duckdb {

class GroupingSetTable {
public:
	GroupingSetTable(GroupingSet &grouping_set, const GroupedAggregateData &op, TupleDataValidityType group_validity);
	virtual ~GroupingSetTable() = default;

	unique_ptr<GroupedAggregateHashTable> CreateHT(ClientContext &context, const idx_t capacity,
	                                               const idx_t radix_bits) const;
	shared_ptr<TupleDataLayout> GetLayoutPtr() const;
	const TupleDataLayout &GetLayout() const;
	vector<LogicalType> ScanChunkTypes() const;
	void PopulateOutput(DataChunk &scan_chunk, DataChunk &chunk) const;

public:
	GroupingSet &grouping_set;
	//! The indices specified in the groups_count that do not appear in the grouping_set
	unsafe_vector<idx_t> null_groups;
	const GroupedAggregateData &op;
	vector<LogicalType> group_types;
	//! The GROUPING values that belong to this hash table
	vector<Value> grouping_values;
	//! Whether there are no NULLs in the groups
	const TupleDataValidityType group_validity;

public:
	virtual bool ReturnsTopGroups() const = 0;
	virtual void AddParams(InsertionOrderPreservingMap<string> &result) const = 0;

public:
	//! Sink Interface
	virtual unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const = 0;
	virtual unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const = 0;
	virtual void ResetGlobalSinkState(ClientContext &context, GlobalSinkState &gstate, idx_t thread_count) const = 0;
	virtual void ResetLocalSinkState(ExecutionContext &context, GlobalSinkState &gstate,
	                                 LocalSinkState &lstate) const = 0;

	virtual void Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input,
	                  DataChunk &aggregate_input_chunk, const unsafe_vector<idx_t> &filter) const = 0;
	virtual void Combine(ExecutionContext &context, GlobalSinkState &gstate, LocalSinkState &lstate) const = 0;
	virtual void Finalize(ClientContext &context, GlobalSinkState &gstate) const = 0;
	virtual void SetMultiScan(GlobalSinkState &sink) const = 0;

public:
	//! Source interface
	virtual unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const = 0;
	virtual unique_ptr<LocalSourceState> GetLocalSourceState(ExecutionContext &context) const = 0;
	virtual void ResetGlobalSourceState(ClientContext &context, GlobalSourceState &gstate) const = 0;
	virtual void ResetLocalSourceState(ExecutionContext &context, LocalSourceState &lstate) const = 0;

	virtual SourceResultType GetData(ExecutionContext &context, DataChunk &chunk, GlobalSinkState &sink,
	                                 OperatorSourceInput &input) const = 0;
	virtual ProgressData GetProgress(ClientContext &context, GlobalSinkState &sink,
	                                 GlobalSourceState &gstate) const = 0;
	virtual idx_t MaxThreads(GlobalSinkState &sink) const = 0;

protected:
	void PopulateGroupChunk(DataChunk &group_chunk, DataChunk &input_chunk) const;

private:
	void SetGroupingValues();

	shared_ptr<TupleDataLayout> layout_ptr;
};

} // namespace duckdb
