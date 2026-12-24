//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/execution/base_aggregate_hashtable.hpp"
#include "iresearch/common/reference_map.hpp"

namespace duckdb {
class ClientContext;
class PerfectAggregateHashTable;

//! PhysicalPerfectHashAggregate performs a group-by and aggregation using a perfect hash table
class PhysicalPerfectHashAggregate : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::PERFECT_HASH_GROUP_BY;

public:
	PhysicalPerfectHashAggregate(PhysicalPlan &physical_plan, ClientContext &context, std::vector<LogicalType> types,
	                             std::vector<std::unique_ptr<Expression>> aggregates, std::vector<std::unique_ptr<Expression>> groups,
	                             const std::vector<std::unique_ptr<BaseStatistics>> &group_stats, std::vector<idx_t> required_bits,
	                             idx_t estimated_cardinality);

	//! The groups
	std::vector<std::unique_ptr<Expression>> groups;
	//! The aggregates that have to be computed
	std::vector<std::unique_ptr<Expression>> aggregates;
	//! The number of groups after which the threads stop, if they only look for groups
	optional_idx group_limit;

	void TrySetGroupLimit(idx_t limit);

public:
	// Source interface
	std::unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override;
	ProgressData GetProgress(ClientContext &context, GlobalSourceState &gstate) const override;
	void SourceFinished(ClientContext &context, GlobalSourceState &gstate) const override;
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}
	OrderPreservationType SourceOrder() const override {
		return OrderPreservationType::NO_ORDER;
	}

public:
	// Sink interface
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;

	std::unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;
	std::unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;

	InsertionOrderPreservingMap<std::string> ParamsToString() const override;

	//! Create a perfect aggregate hash table for this node
	std::unique_ptr<PerfectAggregateHashTable> CreateHT(Allocator &allocator, ClientContext &context) const;

	bool IsSink() const override {
		return true;
	}
	PipelineSourceConsumption GetSourceConsumption() const override {
		return group_limit.IsValid() ? PipelineSourceConsumption::MAY_STOP_EARLY : PipelineSourceConsumption::ALL_INPUT;
	}

	bool ParallelSink() const override {
		return true;
	}
	PipelineExternalInputSupport GetExternalInputSupport() const override {
		return PipelineExternalInputSupport::SUPPORTED;
	}

	bool SinkOrderDependent() const override {
		return false;
	}

public:
	//! The group types
	std::vector<LogicalType> group_types;
	//! The payload types
	std::vector<LogicalType> payload_types;
	//! The aggregates to be computed
	std::vector<AggregateObject> aggregate_objects;
	//! The minimum value of each of the groups
	std::vector<Value> group_minima;
	//! The number of bits we need to completely cover each of the groups
	std::vector<idx_t> required_bits;

	reference_map_t<const Expression, size_t> filter_indexes;
};

} // namespace duckdb
