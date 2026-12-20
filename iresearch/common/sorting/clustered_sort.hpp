////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/sorting/full_sort.hpp"
#include "iresearch/common/sorting/hashed_sort.hpp"

#include <span>

namespace duckdb {

class ClusteredSort : public SortStrategy {
public:
	using Orders = std::vector<BoundOrderByNode>;

	ClusteredSort(ClientContext &client, const std::vector<std::unique_ptr<Expression>> &partition_bys,
	              const Orders &order_bys, const Types &input_types,
	              const std::vector<std::unique_ptr<BaseStatistics>> &partition_stats, idx_t estimated_cardinality);

	std::unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const final;
	std::unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &client) const final;
	SinkNextBatchType NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &batch) const final;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &sink) const final;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &combine) const final;
	SinkFinalizeType Finalize(ClientContext &client, OperatorSinkFinalizeInput &finalize) const final;
	ProgressData GetSinkProgress(ClientContext &client, GlobalSinkState &gstate,
	                             const ProgressData source_progress) const final;

	std::unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &client, GlobalSinkState &sink) const final;

	void SortColumnData(ExecutionContext &context, hash_t hash_bin, OperatorSinkFinalizeInput &finalize) const final;
	SourceResultType MaterializeColumnData(ExecutionContext &context, idx_t hash_bin,
	                                       OperatorSourceInput &source) const final;
	HashGroupPtr GetColumnData(idx_t hash_bin, OperatorSourceInput &source) const final;
	std::vector<idx_t> GetPartitionBegins(idx_t hash_bin, OperatorSourceInput &source) const final;
	const ChunkRows &GetHashGroups(GlobalSourceState &gstate) const final;

	void HashRuns(ClientContext &client, std::span<FullSort::Run> runs, GlobalSinkState &hashed_state) const;

private:
	void HashRuns(ExecutionContext &context, std::span<FullSort::Run> runs, OperatorSinkInput &hashed_sink) const;
	std::unique_ptr<LocalSinkState> MoveToHashed(ExecutionContext &context, OperatorSinkInput &sink) const;

	const HashedSort hashed;
	const FullSort ordered;
};

} // namespace duckdb
