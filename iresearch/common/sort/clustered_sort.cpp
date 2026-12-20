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

#include "iresearch/common/sorting/clustered_sort.hpp"

#include "iresearch/common/sorting/sorted_run.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/utils/system_compiler.hpp"

namespace duckdb {

class ClusteredSortGlobalSinkState : public GlobalSinkState {
public:
	ClusteredSortGlobalSinkState(ClientContext &client, const HashedSort &hashed_sort, const FullSort &ordered_sort)
	    : max_thread_size(PhysicalOperator::GetMaxThreadMemory(client)),
	      ordered(ordered_sort.GetGlobalSinkState(client)), client(client), hashed_sort(hashed_sort),
	      ordered_sort(ordered_sort) {
		if (Settings::Get<DebugForceExternalSetting>(client)) {
			TryHash();
		}
	}

	bool TryHash() {
		absl::MutexLock guard(lock);
		if (is_combined) {
			return false;
		}
		if (!is_hashed) {
			hashed = hashed_sort.GetGlobalSinkState(client);
			is_hashed = true;
		}
		return true;
	}

	bool TryCombineOrdered() {
		if (!ordered_sort.IsOrdered(*ordered)) {
			TryHash();
		}
		absl::MutexLock guard(lock);
		is_combined = !is_hashed;
		return is_combined;
	}

	const SortStrategy &ChosenSort() const {
		if (is_hashed) {
			return hashed_sort;
		}
		return ordered_sort;
	}
	GlobalSinkState &ChosenState() const {
		return is_hashed ? *hashed : *ordered;
	}

	const idx_t max_thread_size;
	std::unique_ptr<GlobalSinkState> ordered;
	std::unique_ptr<GlobalSinkState> hashed;
	std::atomic<bool> is_hashed {false};

private:
	ClientContext &client;
	const HashedSort &hashed_sort;
	const FullSort &ordered_sort;
	absl::Mutex lock;
	bool is_combined = false;
};

class ClusteredSortLocalSinkState : public LocalSinkState {
public:
	explicit ClusteredSortLocalSinkState(std::unique_ptr<LocalSinkState> ordered) : ordered(std::move(ordered)) {
	}

	std::unique_ptr<LocalSinkState> ordered;
	std::unique_ptr<LocalSinkState> hashed;
	bool has_rows = false;
};

class ClusteredSortGlobalSourceState : public GlobalSourceState {
public:
	ClusteredSortGlobalSourceState(const SortStrategy &sort, std::unique_ptr<GlobalSourceState> state)
	    : sort(sort), state(std::move(state)) {
	}

	const SortStrategy &sort;
	std::unique_ptr<GlobalSourceState> state;
};

static std::vector<BoundOrderByNode> GetClusteredOrders(const std::vector<std::unique_ptr<Expression>> &partition_bys,
                                                        const std::vector<BoundOrderByNode> &order_bys,
                                                        const std::vector<std::unique_ptr<BaseStatistics>> &stats) {
	std::vector<BoundOrderByNode> partitions;
	std::vector<BoundOrderByNode> orders;
	HashedSort::GenerateOrderings(partitions, orders, partition_bys, order_bys, stats);
	return orders;
}

ClusteredSort::ClusteredSort(ClientContext &client, const std::vector<std::unique_ptr<Expression>> &partition_bys,
                             const Orders &order_bys, const Types &input_types,
                             const std::vector<std::unique_ptr<BaseStatistics>> &partition_stats,
                             const idx_t estimated_cardinality, const bool require_payload)
    : SortStrategy(input_types), hashed(client, partition_bys, order_bys, input_types, partition_stats,
                                        estimated_cardinality, require_payload, true),
      ordered(client, GetClusteredOrders(partition_bys, order_bys, partition_stats), input_types, require_payload,
              true, partition_bys.size()) {
	D_ASSERT(ordered.payload_types == hashed.payload_types);
	D_ASSERT(ordered.sort_ids == hashed.sort_ids);
	payload_types = hashed.payload_types;
	sort_ids = hashed.sort_ids;
}

std::unique_ptr<GlobalSinkState> ClusteredSort::GetGlobalSinkState(ClientContext &client) const {
	return std::make_unique<ClusteredSortGlobalSinkState>(client, hashed, ordered);
}

std::unique_ptr<LocalSinkState> ClusteredSort::GetLocalSinkState(ExecutionContext &context) const {
	return std::make_unique<ClusteredSortLocalSinkState>(ordered.GetLocalSinkState(context));
}

void ClusteredSort::MoveToHashed(ExecutionContext &context, OperatorSinkInput &sink) const {
	auto &gstate = sink.global_state.Cast<ClusteredSortGlobalSinkState>();
	auto &lstate = sink.local_state.Cast<ClusteredSortLocalSinkState>();
	if (!lstate.ordered) {
		return;
	}
	lstate.hashed = hashed.GetLocalSinkState(context);
	OperatorSinkInput ordered_sink {*gstate.ordered, *lstate.ordered, sink.interrupt_state};
	OperatorSinkInput hashed_sink {*gstate.hashed, *lstate.hashed, sink.interrupt_state};
	OperatorSinkNextBatchInput hashed_batch {*gstate.hashed, *lstate.hashed, sink.interrupt_state};

	DataChunk input;
	input.InitializeEmpty({payload_types.begin(), payload_types.begin() + NumericCast<int64_t>(scan_ids.size())});
	for (auto &run : ordered.TakeRuns(ordered_sink)) {
		lstate.hashed->partition_info.batch_index = run.batch;
		hashed.NextBatch(context, hashed_batch);
		for (auto &chunk : run.rows->Chunks()) {
			for (idx_t i = 0; i < input.ColumnCount(); ++i) {
				input.data[i].Reference(chunk.data[i]);
			}
			input.SetChildCardinality(chunk.size());
			hashed.Sink(context, input, hashed_sink);
		}
		run.rows.reset();
	}
	lstate.hashed->partition_info.batch_index = lstate.partition_info.batch_index;
	hashed.NextBatch(context, hashed_batch);
	lstate.ordered.reset();
}

SinkNextBatchType ClusteredSort::NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &batch) const {
	auto &gstate = batch.global_state.Cast<ClusteredSortGlobalSinkState>();
	auto &lstate = batch.local_state.Cast<ClusteredSortLocalSinkState>();
	if (lstate.ordered) {
		lstate.ordered->partition_info.batch_index = lstate.partition_info.batch_index;
		OperatorSinkNextBatchInput ordered_batch {*gstate.ordered, *lstate.ordered, batch.interrupt_state};
		return ordered.NextBatch(context, ordered_batch);
	}
	lstate.hashed->partition_info.batch_index = lstate.partition_info.batch_index;
	OperatorSinkNextBatchInput hashed_batch {*gstate.hashed, *lstate.hashed, batch.interrupt_state};
	return hashed.NextBatch(context, hashed_batch);
}

SinkResultType ClusteredSort::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &sink) const {
	auto &gstate = sink.global_state.Cast<ClusteredSortGlobalSinkState>();
	auto &lstate = sink.local_state.Cast<ClusteredSortLocalSinkState>();
	lstate.has_rows = true;
	if (!gstate.is_hashed) {
		OperatorSinkInput ordered_sink {*gstate.ordered, *lstate.ordered, sink.interrupt_state};
		if (ordered.TryCollect(chunk, ordered_sink)) {
			if (ordered.GetCollectedSize(*lstate.ordered) > gstate.max_thread_size) {
				gstate.TryHash();
			}
			return SinkResultType::NEED_MORE_INPUT;
		}
		if (!gstate.TryHash()) {
			return ordered.Sink(context, chunk, ordered_sink);
		}
	}
	MoveToHashed(context, sink);
	OperatorSinkInput hashed_sink {*gstate.hashed, *lstate.hashed, sink.interrupt_state};
	return hashed.Sink(context, chunk, hashed_sink);
}

SinkCombineResultType ClusteredSort::Combine(ExecutionContext &context, OperatorSinkCombineInput &combine) const {
	auto &gstate = combine.global_state.Cast<ClusteredSortGlobalSinkState>();
	auto &lstate = combine.local_state.Cast<ClusteredSortLocalSinkState>();
	if (!lstate.has_rows) {
		return SinkCombineResultType::FINISHED;
	}
	if (lstate.ordered) {
		OperatorSinkNextBatchInput last_batch {*gstate.ordered, *lstate.ordered, combine.interrupt_state};
		ordered.NextBatch(context, last_batch);
	}
	if (gstate.TryCombineOrdered()) {
		OperatorSinkCombineInput ordered_combine {*gstate.ordered, *lstate.ordered, combine.interrupt_state};
		return ordered.Combine(context, ordered_combine);
	}
	OperatorSinkInput sink {gstate, lstate, combine.interrupt_state};
	MoveToHashed(context, sink);
	OperatorSinkCombineInput hashed_combine {*gstate.hashed, *lstate.hashed, combine.interrupt_state};
	return hashed.Combine(context, hashed_combine);
}

SinkFinalizeType ClusteredSort::Finalize(ClientContext &client, OperatorSinkFinalizeInput &finalize) const {
	const auto &gstate = finalize.global_state.Cast<ClusteredSortGlobalSinkState>();
	OperatorSinkFinalizeInput chosen {gstate.ChosenState(), finalize.interrupt_state};
	return gstate.ChosenSort().Finalize(client, chosen);
}

ProgressData ClusteredSort::GetSinkProgress(ClientContext &client, GlobalSinkState &gstate_p,
                                            const ProgressData source_progress) const {
	const auto &gstate = gstate_p.Cast<ClusteredSortGlobalSinkState>();
	return gstate.ChosenSort().GetSinkProgress(client, gstate.ChosenState(), source_progress);
}

std::unique_ptr<GlobalSourceState> ClusteredSort::GetGlobalSourceState(ClientContext &client,
                                                                       GlobalSinkState &sink) const {
	const auto &gstate = sink.Cast<ClusteredSortGlobalSinkState>();
	const auto &sort = gstate.ChosenSort();
	return std::make_unique<ClusteredSortGlobalSourceState>(sort,
	                                                        sort.GetGlobalSourceState(client, gstate.ChosenState()));
}

void ClusteredSort::SortColumnData(ExecutionContext &context, const hash_t hash_bin,
                                   OperatorSinkFinalizeInput &finalize) const {
	const auto &gstate = finalize.global_state.Cast<ClusteredSortGlobalSinkState>();
	OperatorSinkFinalizeInput chosen {gstate.ChosenState(), finalize.interrupt_state};
	gstate.ChosenSort().SortColumnData(context, hash_bin, chosen);
}

SourceResultType ClusteredSort::MaterializeColumnData(ExecutionContext &context, const idx_t hash_bin,
                                                      OperatorSourceInput &source) const {
	auto &gsource = source.global_state.Cast<ClusteredSortGlobalSourceState>();
	OperatorSourceInput chosen {*gsource.state, source.local_state, source.interrupt_state};
	return gsource.sort.MaterializeColumnData(context, hash_bin, chosen);
}

ClusteredSort::HashGroupPtr ClusteredSort::GetColumnData(const idx_t hash_bin, OperatorSourceInput &source) const {
	auto &gsource = source.global_state.Cast<ClusteredSortGlobalSourceState>();
	OperatorSourceInput chosen {*gsource.state, source.local_state, source.interrupt_state};
	return gsource.sort.GetColumnData(hash_bin, chosen);
}

std::vector<idx_t> ClusteredSort::GetPartitionBegins(const idx_t hash_bin, OperatorSourceInput &source) const {
	auto &gsource = source.global_state.Cast<ClusteredSortGlobalSourceState>();
	OperatorSourceInput chosen {*gsource.state, source.local_state, source.interrupt_state};
	return gsource.sort.GetPartitionBegins(hash_bin, chosen);
}

SourceResultType ClusteredSort::MaterializeSortedRun(ExecutionContext &, idx_t, OperatorSourceInput &) const {
	SDB_UNREACHABLE();
}

ClusteredSort::SortedRunPtr ClusteredSort::GetSortedRun(ClientContext &, idx_t, OperatorSourceInput &) const {
	SDB_UNREACHABLE();
}

const ClusteredSort::ChunkRows &ClusteredSort::GetHashGroups(GlobalSourceState &gstate) const {
	auto &gsource = gstate.Cast<ClusteredSortGlobalSourceState>();
	return gsource.sort.GetHashGroups(*gsource.state);
}

} // namespace duckdb
