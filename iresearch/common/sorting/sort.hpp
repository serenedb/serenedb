//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/sorting/sort.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/sorting/keyed_rows.hpp"
#include "iresearch/common/sorting/row_format.hpp"
#include "iresearch/common/sorting/sorted_rows.hpp"
#include "iresearch/execution/physical_operator_states.hpp"
#include "iresearch/execution/progress_data.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"

namespace duckdb {

class ColumnDataCollection;

//! Class that sorts the data, follows the PhysicalOperator interface
class Sort {
public:
	Sort(ClientContext &client_context, const std::vector<BoundOrderByNode> &orders, const std::vector<LogicalType> &input_types,
	     const std::vector<idx_t> &projection_map);

	Sort(const Sort &) = delete;
	Sort &operator=(const Sort &) = delete;

public:
	//===--------------------------------------------------------------------===//
	// Sink Interface
	//===--------------------------------------------------------------------===//
	std::unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context, GlobalSinkState &gstate) const;
	std::unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const;
	SinkFinalizeType Finalize(ClientContext &context, OperatorSinkFinalizeInput &input) const;
	ProgressData GetSinkProgress(ClientContext &context, GlobalSinkState &gstate,
	                             const ProgressData source_progress) const;
	//! The number of tuples that have been sorted so far
	idx_t GetSortedCount(GlobalSinkState &gstate) const;
	//! Sink progress of a sort: half of the effort is sinking, half is sorting the sunk tuples
	static ProgressData GetSinkProgress(const ProgressData &source_progress, idx_t sorted_count, idx_t sunk_count,
	                                    MonotonicProgress &monotonic_progress);

public:
	//===--------------------------------------------------------------------===//
	// Source Interface
	//===--------------------------------------------------------------------===//
	std::unique_ptr<LocalSourceState> GetLocalSourceState(ExecutionContext &context, GlobalSourceState &gstate) const;
	std::unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context, GlobalSinkState &sink,
	                                                        optional_idx batch_size = optional_idx()) const;
	SourceResultType GetData(ExecutionContext &context, DataChunk &chunk, OperatorSourceInput &input) const;
	OperatorPartitionData GetPartitionData(ExecutionContext &context, DataChunk &chunk, GlobalSourceState &gstate,
	                                       LocalSourceState &lstate, const OperatorPartitionInfo &partition_info) const;
	ProgressData GetProgress(ClientContext &context, GlobalSourceState &gstate) const;

public:
	//===--------------------------------------------------------------------===//
	// Non-Standard Interface
	//===--------------------------------------------------------------------===//
	SourceResultType MaterializeColumnData(ExecutionContext &context, OperatorSourceInput &input) const;
	std::unique_ptr<ColumnDataCollection> GetColumnData(OperatorSourceInput &input) const;

	std::vector<irs::KeyRange> GetKeyRanges(GlobalSinkState &sink) const;
	std::unique_ptr<irs::SortedRows> GetSortedRows(ClientContext &context, GlobalSinkState &sink,
	                                               std::span<const irs::KeyRange> ranges) const;
	const irs::RowFormat &Format() const {
		return format;
	}
	const std::vector<column_t> &OutputColumns() const {
		return projection.output;
	}

private:
	struct Projection {
		Projection(const std::vector<LogicalType> &input_types, const std::vector<idx_t> &projection_map);

		std::vector<LogicalType> PayloadTypes(const std::vector<LogicalType> &input_types) const;

		std::vector<idx_t> payload;
		std::vector<column_t> output;
		std::vector<std::optional<size_t>> payload_column;
	};

	ClientContext &client_context;
	std::vector<std::unique_ptr<Expression>> order_expressions;
	const Projection projection;
	const irs::KeyedRows rows;
	const irs::RowFormat format;
};

} // namespace duckdb
