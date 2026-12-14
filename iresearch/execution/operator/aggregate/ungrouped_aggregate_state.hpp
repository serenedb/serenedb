//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/aggregate/ungrouped_aggregate_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/execution/operator/aggregate/aggregate_object.hpp"

namespace duckdb {
struct DistinctAggregateData;
struct LocalUngroupedAggregateState;

struct UngroupedAggregateState {
	UngroupedAggregateState() = default;
	explicit UngroupedAggregateState(const vector<unique_ptr<Expression>> &aggregate_expressions);
	UngroupedAggregateState(const UngroupedAggregateState &global_state);
	~UngroupedAggregateState();

	void Move(UngroupedAggregateState &other);

public:
	//! The aggregate values
	vector<unsafe_unique_array<data_t>> aggregate_data;
	//! The bind data
	vector<unique_ptr<FunctionData>> bind_data;
	//! Copies of aggregate functions (owns the callbacks and state size)
	vector<BoundAggregateFunction> functions;
	//! Aggregate types (distinct vs non-distinct)
	vector<AggregateType> aggregate_types;
	//! Number of arguments per aggregate (children count)
	vector<idx_t> argument_counts;
	//! Counts (used for verification)
	//! Note: these are either thread-local, or only modified while holding the global state's lock
	unique_array<idx_t> counts;
};

struct GlobalUngroupedAggregateState {
public:
	GlobalUngroupedAggregateState(irs::TrackedAllocator<> client_allocator, const vector<unique_ptr<Expression>> &aggregates)
	    : client_allocator(client_allocator), allocator(client_allocator), state(aggregates) {
	}
	~GlobalUngroupedAggregateState();

	mutable mutex lock;
	//! Client allocator
	irs::TrackedAllocator<> client_allocator;
	//! Global arena allocator
	ArenaAllocator allocator;
	//! Allocator pool
	mutable vector<unique_ptr<ArenaAllocator>> stored_allocators;
	//! The global aggregate state
	UngroupedAggregateState state;

public:
	void Combine(LocalUngroupedAggregateState &other);
	void CombineDistinct(LocalUngroupedAggregateState &other, DistinctAggregateData &distinct_data);
	void Finalize(DataChunk &result, idx_t column_offset = 0);

private:
	struct PendingState {
		PendingState *next = nullptr;
		unique_ptr<ArenaAllocator> allocator;
		UngroupedAggregateState state;
	};

	void MergePending();

	atomic<PendingState *> pending {nullptr};
};

struct LocalUngroupedAggregateState {
public:
	explicit LocalUngroupedAggregateState(GlobalUngroupedAggregateState &gstate);

	unique_ptr<ArenaAllocator> owned_allocator;
	//! Local arena allocator
	ArenaAllocator &allocator;
	//! The local aggregate state
	UngroupedAggregateState state;
	//! Reusable flat state-pointer vector for generic update callbacks
	Vector repeated_state_vector;

public:
	void Sink(DataChunk &payload_chunk, idx_t payload_idx, idx_t aggr_idx, idx_t count);
};

struct UngroupedAggregateExecuteState {
public:
	UngroupedAggregateExecuteState(ClientContext &context, const vector<unique_ptr<Expression>> &aggregates,
	                               const vector<LogicalType> &child_types);

	//! The set of aggregates
	const vector<unique_ptr<Expression>> &aggregates;
	//! The executor
	ExpressionExecutor child_executor;
	//! The payload chunk, containing all the Vectors for the aggregates
	DataChunk aggregate_input_chunk;
	vector<idx_t> written_columns;
	//! Aggregate filter data set
	AggregateFilterDataSet filter_set;

public:
	void Sink(LocalUngroupedAggregateState &state, DataChunk &input);
	void Reset();
};

} // namespace duckdb
