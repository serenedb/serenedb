////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/sorting/sorted_run_merger.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <mutex>

#include "iresearch/common/sorting/sort.hpp"
#include "iresearch/common/sorting/sort_key.hpp"
#include "iresearch/common/sorting/sorted_run.hpp"
#include "iresearch/common/types/row/block_iterator.hpp"
#include "iresearch/common/types/row/tuple_data_collection.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/parallel_destroy_task.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "pdqsort.h"
#include "vergesort.h"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Sorted Run Merger Utility
//===--------------------------------------------------------------------===//
static idx_t SortedRunsTotalCount(
  const std::vector<std::unique_ptr<SortedRun>>& sorted_runs) {
  idx_t total_count = 0;
  for (const auto& sorted_run : sorted_runs) {
    D_ASSERT(sorted_run->finalized);
    total_count += sorted_run->Count();
  }
  return total_count;
}

struct SortedRunPartitionBoundary {
  idx_t begin;
  idx_t end;
};

struct SortedRunMergePartition {
 public:
  SortedRunMergePartition(const SortedRunMerger& merger,
                          const idx_t partition_idx)
    : begin_computed(partition_idx == 0), scanned(false) {
    // Initialize each partition with sensible defaults
    run_boundaries.resize(merger.sorted_runs.size());
    const auto maximum_end = (partition_idx + 1) * merger.partition_size;
    for (idx_t run_idx = 0; run_idx < merger.sorted_runs.size(); run_idx++) {
      const auto end =
        std::min(merger.sorted_runs[run_idx]->Count(), maximum_end);
      run_boundaries[run_idx] = {0, end};
    }
  }

 public:
  std::vector<SortedRunPartitionBoundary>& GetRunBoundaries()
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    return run_boundaries;
  }

  bool GetBeginComputed() const { return begin_computed; }

  void SetBeginComputed() { begin_computed = true; }

 public:
  absl::Mutex lock;

 private:
  std::vector<SortedRunPartitionBoundary> run_boundaries ABSL_GUARDED_BY(lock);
  std::atomic<bool> begin_computed;

 public:
  std::atomic<bool> scanned;
};

enum class SortedRunMergerTask : uint8_t {
  //! Compute boundaries of the assigned partition
  COMPUTE_BOUNDARIES,
  //! Acquire boundaries of the previous partition
  ACQUIRE_BOUNDARIES,
  //! Merge the assigned partition
  MERGE_PARTITION,
  //! Scan the merged partition
  SCAN_PARTITION,
  //! No task
  FINISHED,
};

//===--------------------------------------------------------------------===//
// Local State Header
//===--------------------------------------------------------------------===//
class SortedRunMergerGlobalState;

class SortedRunMergerLocalState : public LocalSourceState {
 public:
  explicit SortedRunMergerLocalState(SortedRunMergerGlobalState& gstate_p);

 public:
  //! Whether this thread has finished the work it has been assigned
  bool TaskFinished() const;
  //! Do the work this thread has been assigned
  SourceResultType ExecuteTask(SortedRunMergerGlobalState& gstate,
                               optional_ptr<DataChunk> chunk);
  //! Clear outstanding allocations
  void Clear();

 private:
  //! Computes upper partition boundaries using K-way Merge Path
  void ComputePartitionBoundaries(SortedRunMergerGlobalState& gstate,
                                  const optional_idx& p_idx);
  template<typename STATE>
  void ComputePartitionBoundariesSwitch(SortedRunMergerGlobalState& gstate,
                                        const optional_idx& p_idx,
                                        std::vector<STATE>& states);
  template<typename STATE, SortKeyType SORT_KEY_TYPE>
  void TemplatedComputePartitionBoundaries(SortedRunMergerGlobalState& gstate,
                                           const optional_idx& p_idx,
                                           std::vector<STATE>& states);

  //! Acquires lower partition boundaries from the global state
  void AcquirePartitionBoundaries(SortedRunMergerGlobalState& gstate);

  //! Merge the partition to obtain the next chunk
  void MergePartition(SortedRunMergerGlobalState& gstate);
  template<typename STATE>
  void MergePartitionSwitch(SortedRunMergerGlobalState& gstate,
                            std::vector<STATE>& states);
  template<typename STATE, SortKeyType SORT_KEY_TYPE>
  void TemplatedMergePartition(SortedRunMergerGlobalState& gstate,
                               std::vector<STATE>& states);

  //! Scan from the merged partition
  void ScanPartition(SortedRunMergerGlobalState& gstate, DataChunk& chunk);
  template<SortKeyType SORT_KEY_TYPE>
  void TemplatedScanPartition(SortedRunMergerGlobalState& gstate,
                              DataChunk& chunk);

  //! Materialize the merge
  void MaterializePartition(SortedRunMergerGlobalState& gstate);
  template<SortKeyType SORT_KEY_TYPE>
  std::unique_ptr<SortedRun> TemplatedMaterializePartition(
    SortedRunMergerGlobalState& gstate);

 public:
  //! Types for templating
  const BlockIteratorStateType iterator_state_type;
  const SortKeyType sort_key_type;

  SortedRunMergerTask task;
  optional_idx partition_idx;

 private:
  //! Computed run boundaries
  std::vector<SortedRunPartitionBoundary> run_boundaries;

  //! States for the iterator types
  std::vector<BlockIteratorState<BlockIteratorStateType::IN_MEMORY>>
    in_memory_states;
  std::vector<BlockIteratorState<BlockIteratorStateType::EXTERNAL>>
    external_states;

  //! Allocation for merging/scanning the partition
  AllocatedData merged_partition;

  //! Variables for scanning
  idx_t merged_partition_count;
  idx_t merged_partition_index;
  //! Rows of the current partition that were added to the global progress
  idx_t progress_scanned;

  //! For scanning
  Vector sort_key_pointers;
  SortedRunScanState sorted_run_scan_state;
};

//===--------------------------------------------------------------------===//
// Global State
//===--------------------------------------------------------------------===//
class SortedRunMergerGlobalState : public GlobalSourceState {
 public:
  explicit SortedRunMergerGlobalState(ClientContext& context_p,
                                      const SortedRunMerger& merger_p)
    : iterator_state_type(GetBlockIteratorStateType(merger_p.external)),
      sort_key_type(merger_p.sort.key_layout->GetSortKeyType()),
      context(context_p),
      num_threads(TaskScheduler::QueryThreads(context)),
      merger(merger_p),
      num_runs(merger.sorted_runs.size()),
      num_partitions((merger.total_count + (merger.partition_size - 1)) /
                     merger.partition_size),
      max_threads(
        std::clamp<idx_t>(MergeThreads(context, merger), 1, num_partitions)),
      next_partition_idx(0),
      total_scanned(0),
      progress_scanned(0),
      destroy_partition_idx(0) {
    // Initialize partitions
    partitions.resize(num_partitions);
    for (idx_t partition_idx = 0; partition_idx < num_partitions;
         partition_idx++) {
      partitions[partition_idx] =
        std::make_unique<SortedRunMergePartition>(merger, partition_idx);
    }
  }

 public:
  bool AssignTask(SortedRunMergerLocalState& lstate) {
    D_ASSERT(!lstate.partition_idx.IsValid());
    D_ASSERT(lstate.task == SortedRunMergerTask::FINISHED);
    absl::MutexLock guard(lock);
    if (next_partition_idx == num_partitions) {
      return false;  // Nothing left to do
    }
    lstate.partition_idx = next_partition_idx++;
    lstate.task = SortedRunMergerTask::COMPUTE_BOUNDARIES;
    return true;
  }

  idx_t MaxThreads() override { return max_threads; }

  void DestroyScannedData() {
    if (!merger.external) {
      return;  // Only need to destroy when doing an external sort
    }

    // Have to do this under lock, but other threads don't have to wait
    std::unique_lock<absl::Mutex> guard(destroy_lock, std::try_to_lock);
    if (!guard.owns_lock()) {
      return;
    }

    // Check how many partitions we can destroy
    idx_t end_partition_idx;
    for (end_partition_idx = destroy_partition_idx;
         end_partition_idx < num_partitions; end_partition_idx++) {
      const auto& partition = *partitions[end_partition_idx];
      if (!partition.scanned) {
        break;
      }
    }

    // Destroying must lag "num_threads" partitions behind to avoid destroying
    // actively used data
    if (end_partition_idx < num_threads) {
      return;
    }
    end_partition_idx -= num_threads;
    if (end_partition_idx <= destroy_partition_idx) {
      return;
    }

    // Compute average number of tuples per partition to destroy
    const auto total_tuples_to_destroy =
      (end_partition_idx - destroy_partition_idx) * merger.partition_size;
    const auto tuples_to_destroy_per_partition =
      total_tuples_to_destroy / num_partitions;

    // Compute max tuples per block
    const auto& run = *merger.sorted_runs[0];
    const auto tuples_per_block = run.payload_data
                                    ? run.payload_data->TuplesPerBlock()
                                    : run.key_data->TuplesPerBlock();

    // Compute number of blocks we can destroy per partition
    const auto blocks_to_destroy_per_partition =
      tuples_to_destroy_per_partition / tuples_per_block;
    if (blocks_to_destroy_per_partition == 0) {
      return;
    }

    for (idx_t run_idx = 0; run_idx < num_runs; run_idx++) {
      idx_t begin_idx = 0;
      if (destroy_partition_idx != 0) {
        auto& begin_partition = *partitions[destroy_partition_idx];
        const absl::MutexLock partition_guard(begin_partition.lock);
        begin_idx = begin_partition.GetRunBoundaries()[run_idx].end;
      }

      idx_t end_idx = merger.sorted_runs[run_idx]->Count();
      if (end_partition_idx != num_partitions) {
        auto& end_partition = *partitions[end_partition_idx];
        const absl::MutexLock partition_guard(end_partition.lock);
        end_idx = end_partition.GetRunBoundaries()[run_idx].end;
      }

      merger.sorted_runs[run_idx]->DestroyData(begin_idx, end_idx);
    }

    destroy_partition_idx = end_partition_idx;
  }

 private:
  static BlockIteratorStateType GetBlockIteratorStateType(
    const bool& external) {
    return external ? BlockIteratorStateType::EXTERNAL
                    : BlockIteratorStateType::IN_MEMORY;
  }

  static idx_t MergeThreads(ClientContext& context,
                            const SortedRunMerger& merger) {
    if (!merger.external) {
      return std::numeric_limits<idx_t>::max();
    }
    idx_t run_bytes = 0;
    for (const auto& run : merger.sorted_runs) {
      run_bytes += run->SizeInBytes();
    }
    static constexpr idx_t BLOCKS_PER_RUN = 3;
    const auto block_size =
      BufferManager::GetBufferManager(context).GetBlockAllocSize();
    const auto partition_bytes =
      merger.partition_size *
        (run_bytes / std::max<idx_t>(merger.total_count, 1)) +
      merger.sorted_runs.size() * BLOCKS_PER_RUN * block_size;
    return merger.memory_budget / std::max<idx_t>(partition_bytes, 1);
  }

 public:
  const BlockIteratorStateType iterator_state_type;
  const SortKeyType sort_key_type;
  ClientContext& context;
  const idx_t num_threads;

  const SortedRunMerger& merger;
  const idx_t num_runs;
  const idx_t num_partitions;
  const idx_t max_threads;

  idx_t next_partition_idx;
  std::vector<std::unique_ptr<SortedRunMergePartition>> partitions;
  std::atomic<idx_t> total_scanned;
  //! Rows scanned so far, updated per chunk (for progress)
  std::atomic<idx_t> progress_scanned;

  absl::Mutex destroy_lock;
  idx_t destroy_partition_idx;

  absl::Mutex materialized_partition_lock;
  std::vector<std::unique_ptr<SortedRun>> materialized_partitions;
};

//===--------------------------------------------------------------------===//
// Local State Implementation
//===--------------------------------------------------------------------===//
SortedRunMergerLocalState::SortedRunMergerLocalState(
  SortedRunMergerGlobalState& gstate)
  : iterator_state_type(gstate.iterator_state_type),
    sort_key_type(gstate.sort_key_type),
    task(SortedRunMergerTask::FINISHED),
    run_boundaries(gstate.num_runs),
    merged_partition_count(DConstants::INVALID_INDEX),
    merged_partition_index(DConstants::INVALID_INDEX),
    progress_scanned(0),
    sort_key_pointers(LogicalType::POINTER),
    sorted_run_scan_state(gstate.context, gstate.merger.sort) {
  for (const auto& run : gstate.merger.sorted_runs) {
    auto& key_data = *run->key_data;
    switch (iterator_state_type) {
      case BlockIteratorStateType::IN_MEMORY:
        in_memory_states.emplace_back(key_data);
        break;
      case BlockIteratorStateType::EXTERNAL:
        external_states.emplace_back(key_data, run->payload_data.get());
        break;
      default:
        throw NotImplementedException(
          "SortedRunMergerLocalState::SortedRunMergerLocalState for %s",
          magic_enum::enum_name(iterator_state_type));
    }
  }
}

void SortedRunMergerLocalState::Clear() {
  in_memory_states.clear();
  external_states.clear();
  merged_partition.Reset();
  sorted_run_scan_state.Clear();
}

bool SortedRunMergerLocalState::TaskFinished() const {
  switch (task) {
    case SortedRunMergerTask::COMPUTE_BOUNDARIES:
    case SortedRunMergerTask::ACQUIRE_BOUNDARIES:
    case SortedRunMergerTask::MERGE_PARTITION:
    case SortedRunMergerTask::SCAN_PARTITION:
      D_ASSERT(partition_idx.IsValid());
      return false;
    case SortedRunMergerTask::FINISHED:
      D_ASSERT(!partition_idx.IsValid());
      return true;
    default:
      throw NotImplementedException(
        "SortedRunMergerLocalState::TaskFinished for task");
  }
}

SourceResultType SortedRunMergerLocalState::ExecuteTask(
  SortedRunMergerGlobalState& gstate, optional_ptr<DataChunk> chunk) {
  D_ASSERT(task != SortedRunMergerTask::FINISHED);
  switch (task) {
    case SortedRunMergerTask::COMPUTE_BOUNDARIES:
      ComputePartitionBoundaries(gstate, partition_idx);
      task = SortedRunMergerTask::ACQUIRE_BOUNDARIES;
      break;
    case SortedRunMergerTask::ACQUIRE_BOUNDARIES:
      AcquirePartitionBoundaries(gstate);
      task = SortedRunMergerTask::MERGE_PARTITION;
      break;
    case SortedRunMergerTask::MERGE_PARTITION:
      MergePartition(gstate);
      task = SortedRunMergerTask::SCAN_PARTITION;
      break;
    case SortedRunMergerTask::SCAN_PARTITION:
      if (chunk) {
        ScanPartition(gstate, *chunk);
        gstate.progress_scanned.fetch_add(chunk->size(),
                                          std::memory_order_relaxed);
        progress_scanned += chunk->size();
      } else {
        MaterializePartition(gstate);
      }
      if (!chunk || chunk->size() == 0) {
        gstate.progress_scanned.fetch_add(
          merged_partition_count - progress_scanned, std::memory_order_relaxed);
        progress_scanned = 0;
        gstate.DestroyScannedData();
        gstate.partitions[partition_idx.GetIndex()]->scanned = true;
        // fetch_add returns the _previous_ value!
        const auto scan_count_before_adding =
          gstate.total_scanned.fetch_add(merged_partition_count);
        const auto scan_count_after_adding =
          scan_count_before_adding + merged_partition_count;
        partition_idx = optional_idx::Invalid();
        task = SortedRunMergerTask::FINISHED;
        if (scan_count_after_adding == gstate.merger.total_count) {
          return SourceResultType::FINISHED;
        }
      }
      break;
    default:
      throw NotImplementedException(
        "SortedRunMergerLocalState::ExecuteTask for task");
  }
  return SourceResultType::HAVE_MORE_OUTPUT;
}

void SortedRunMergerLocalState::ComputePartitionBoundaries(
  SortedRunMergerGlobalState& gstate, const optional_idx& p_idx) {
  D_ASSERT(p_idx.IsValid());
  D_ASSERT(task == SortedRunMergerTask::COMPUTE_BOUNDARIES);

  // Copy over the run boundaries from the assigned partition (under lock)
  auto& current_partition = *gstate.partitions[p_idx.GetIndex()];
  bool begin_computed;
  {
    const absl::MutexLock current_partition_guard(current_partition.lock);
    begin_computed = current_partition.GetBeginComputed();
    run_boundaries = current_partition.GetRunBoundaries();
  }

  if (!begin_computed) {
    // We can use information from previous partitions to speed up computing
    // this partition
    for (idx_t prev = p_idx.GetIndex(); prev > 1; prev--) {
      auto& prev_partition = *gstate.partitions[prev - 1];
      if (!prev_partition.GetBeginComputed()) {
        continue;
      }
      const absl::MutexLock prev_partition_guard(prev_partition.lock);
      const auto& prev_partition_run_boundaries =
        prev_partition.GetRunBoundaries();
      for (idx_t run_idx = 0; run_idx < gstate.num_runs; run_idx++) {
        run_boundaries[run_idx].begin =
          prev_partition_run_boundaries[run_idx].begin;
      }
      break;
    }
  }

  // Compute the end partition boundaries (lock-free)
  switch (iterator_state_type) {
    case BlockIteratorStateType::IN_MEMORY:
      ComputePartitionBoundariesSwitch<
        BlockIteratorState<BlockIteratorStateType::IN_MEMORY>>(
        gstate, p_idx, in_memory_states);
      break;
    case BlockIteratorStateType::EXTERNAL:
      ComputePartitionBoundariesSwitch<
        BlockIteratorState<BlockIteratorStateType::EXTERNAL>>(gstate, p_idx,
                                                              external_states);
      break;
    default:
      throw NotImplementedException(
        "SortedRunMergerLocalState::ComputePartitionBoundaries for "
        "SortedRunIteratorType");
  }

  // The computed boundaries of the current partition may be the start
  // boundaries of the next partition Another thread depends on this, set them
  // first
  if (p_idx.GetIndex() != gstate.num_partitions - 1) {
    auto& next_partition = *gstate.partitions[p_idx.GetIndex() + 1];
    if (!next_partition.GetBeginComputed()) {
      absl::MutexLock next_partition_guard(next_partition.lock);
      if (!next_partition.GetBeginComputed()) {
        auto& next_partition_run_boundaries = next_partition.GetRunBoundaries();
        for (idx_t run_idx = 0; run_idx < gstate.num_runs; run_idx++) {
          const auto& computed_boundary = run_boundaries[run_idx];
          D_ASSERT(computed_boundary.begin == computed_boundary.end);
          next_partition_run_boundaries[run_idx].begin =
            computed_boundary.begin;
        }
        next_partition.SetBeginComputed();
      }
    }
  }

  // Set the computed end partition boundaries of the current partition
  {
    absl::MutexLock current_partition_guard(current_partition.lock);
    auto& current_partition_run_boundaries =
      current_partition.GetRunBoundaries();
    for (idx_t run_idx = 0; run_idx < gstate.num_runs; run_idx++) {
      const auto& computed_boundary = run_boundaries[run_idx];
      D_ASSERT(computed_boundary.begin == computed_boundary.end);
      current_partition_run_boundaries[run_idx].end = computed_boundary.end;
    }
  }
}

template<typename STATE>
void SortedRunMergerLocalState::ComputePartitionBoundariesSwitch(
  SortedRunMergerGlobalState& gstate, const optional_idx& p_idx,
  std::vector<STATE>& states) {
  switch (sort_key_type) {
#define DUCKDB_SORT_KEY_CASE(SORT_KEY_TYPE)                                 \
  case SortKeyType::SORT_KEY_TYPE:                                          \
    return TemplatedComputePartitionBoundaries<STATE,                       \
                                               SortKeyType::SORT_KEY_TYPE>( \
      gstate, p_idx, states);
    DUCKDB_FOR_EACH_SORT_KEY_TYPE(DUCKDB_SORT_KEY_CASE)
#undef DUCKDB_SORT_KEY_CASE
    default:
      throw NotImplementedException(
        "SortedRunMergerLocalState::ComputePartitionBoundariesSwitch for %s",
        magic_enum::enum_name(sort_key_type));
  }
}

static idx_t ComputeBoundaryDelta(
  const idx_t& total_remaining, const idx_t& k,
  const SortedRunPartitionBoundary& run_boundary) {
  D_ASSERT(run_boundary.begin < run_boundary.end);
  const auto run_remaining = run_boundary.end - run_boundary.begin;
  return std::min(AlignValue(total_remaining, k) / k, run_remaining);
}

template<typename STATE, SortKeyType SORT_KEY_TYPE>
void SortedRunMergerLocalState::TemplatedComputePartitionBoundaries(
  SortedRunMergerGlobalState& gstate, const optional_idx& p_idx,
  std::vector<STATE>& states) {
  using SORT_KEY = SortKey<SORT_KEY_TYPE>;
  using BLOCK_ITERATOR = block_iterator_t<STATE, SORT_KEY>;

  D_ASSERT(run_boundaries.size() == gstate.num_runs);

  // Check if last partition: boundary is always end of each sorted run
  if (p_idx == gstate.num_partitions - 1) {
    for (idx_t run_idx = 0; run_idx < gstate.num_runs; run_idx++) {
      run_boundaries[run_idx].begin =
        gstate.merger.sorted_runs[run_idx]->Count();
    }
    return;
  }

  // Initialize "total_remaining", i.e., how much we still need to update the
  // boundaries until we're done
  idx_t total_remaining = (p_idx.GetIndex() + 1) * gstate.merger.partition_size;

  // Initialize iterators, and track of which runs are actively being used in
  // the computation, i.e., not yet fixed
  std::vector<BLOCK_ITERATOR> run_iterators;
  run_iterators.reserve(gstate.num_runs);
  std::vector<idx_t> active_run_idxs;
  active_run_idxs.reserve(gstate.num_runs);
  for (idx_t run_idx = 0; run_idx < gstate.num_runs; run_idx++) {
    auto& state = states[run_idx];
    state.SetKeepPinned(false);
    state.SetPinPayload(false);

    run_iterators.emplace_back(state);
    const auto& run_boundary = run_boundaries[run_idx];
    if (run_boundary.begin != run_boundary.end) {
      active_run_idxs.emplace_back(run_idx);
    }

    // Reduce total remaining by what we already have (from previous partition)
    D_ASSERT(run_boundaries[run_idx].begin <= total_remaining);
    total_remaining -= run_boundaries[run_idx].begin;
  }

  D_ASSERT(total_remaining <
           gstate.merger.total_count);  // This is not the last partition, so
                                        // should be less than total
  while (total_remaining != 0) {
    D_ASSERT(!active_run_idxs.empty());
    const idx_t k = active_run_idxs.size();

    // Compute step size for each run: ceil(total_remaining / k), or less if run
    // has less remaining
    auto min_idx = active_run_idxs[0];
    auto min_delta =
      ComputeBoundaryDelta(total_remaining, k, run_boundaries[min_idx]);
    std::reference_wrapper<SORT_KEY> min_value =
      run_iterators[min_idx][run_boundaries[min_idx].begin + min_delta - 1];
    for (idx_t i = 1; i < active_run_idxs.size(); i++) {
      const auto& active_run_idx = active_run_idxs[i];
      const auto& run_boundary = run_boundaries[active_run_idx];
      const auto run_delta =
        ComputeBoundaryDelta(total_remaining, k, run_boundary);
      auto& run_value =
        run_iterators[active_run_idx][run_boundary.begin + run_delta - 1];
      if (run_value < min_value.get()) {
        min_idx = active_run_idx;
        min_delta = run_delta;
        min_value = run_value;
      }
    }

    // Increment boundary begin value of the min run by the delta
    auto& min_run_boundary = run_boundaries[min_idx];
    min_run_boundary.begin += min_delta;

    // Erase from active if begin is equal to end
    if (min_run_boundary.begin == min_run_boundary.end) {
      auto it = absl::c_find(active_run_idxs, min_idx);
      D_ASSERT(it != active_run_idxs.end());
      active_run_idxs.erase(it);
    }

    // Update total remaining accordingly
    D_ASSERT(min_delta <= total_remaining);
    total_remaining -= min_delta;
  }

  // End of boundary is meaningless now, just set equal to begin so there's no
  // confusion
  for (auto& run_boundary : run_boundaries) {
    run_boundary.end = run_boundary.begin;
  }
}

void SortedRunMergerLocalState::AcquirePartitionBoundaries(
  SortedRunMergerGlobalState& gstate) {
  D_ASSERT(partition_idx.IsValid());
  D_ASSERT(task == SortedRunMergerTask::ACQUIRE_BOUNDARIES);
  auto& current_partition = *gstate.partitions[partition_idx.GetIndex()];
  if (current_partition.GetBeginComputed()) {
    // Begin has been computed, boundaries are ready to use. Copy to local
    absl::MutexLock guard(current_partition.lock);
    run_boundaries = current_partition.GetRunBoundaries();
    return;
  }

  // Begin has not yet been computed by another thread, let this thread do it
  task = SortedRunMergerTask::COMPUTE_BOUNDARIES;
  ComputePartitionBoundaries(gstate, partition_idx.GetIndex() - 1);
  task = SortedRunMergerTask::ACQUIRE_BOUNDARIES;

  // Copy to local
  absl::MutexLock guard(current_partition.lock);
  D_ASSERT(current_partition.GetBeginComputed());
  run_boundaries = current_partition.GetRunBoundaries();
}

void SortedRunMergerLocalState::MergePartition(
  SortedRunMergerGlobalState& gstate) {
  switch (iterator_state_type) {
    case BlockIteratorStateType::IN_MEMORY:
      MergePartitionSwitch<
        BlockIteratorState<BlockIteratorStateType::IN_MEMORY>>(
        gstate, in_memory_states);
      break;
    case BlockIteratorStateType::EXTERNAL:
      MergePartitionSwitch<
        BlockIteratorState<BlockIteratorStateType::EXTERNAL>>(gstate,
                                                              external_states);
      break;
    default:
      throw NotImplementedException(
        "SortedRunMergerLocalState::MergePartition for %s",
        magic_enum::enum_name(iterator_state_type));
  }
}

template<typename STATE>
void SortedRunMergerLocalState::MergePartitionSwitch(
  SortedRunMergerGlobalState& gstate, std::vector<STATE>& states) {
  switch (sort_key_type) {
#define DUCKDB_SORT_KEY_CASE(SORT_KEY_TYPE)                                   \
  case SortKeyType::SORT_KEY_TYPE:                                            \
    return TemplatedMergePartition<STATE, SortKeyType::SORT_KEY_TYPE>(gstate, \
                                                                      states);
    DUCKDB_FOR_EACH_SORT_KEY_TYPE(DUCKDB_SORT_KEY_CASE)
#undef DUCKDB_SORT_KEY_CASE
    default:
      throw NotImplementedException(
        "SortedRunMergerLocalState::MergePartitionSwitch for %s",
        magic_enum::enum_name(sort_key_type));
  }
}

template<typename STATE, SortKeyType SORT_KEY_TYPE>
void SortedRunMergerLocalState::TemplatedMergePartition(
  SortedRunMergerGlobalState& gstate, std::vector<STATE>& states) {
  using SORT_KEY = SortKey<SORT_KEY_TYPE>;
  using BLOCK_ITERATOR = block_iterator_t<STATE, SORT_KEY>;

  if (!merged_partition.IsSet()) {
    merged_partition =
      BufferAllocator::Get(gstate.context)
        .Allocate(gstate.merger.partition_size * sizeof(SORT_KEY));
  }
  auto merged_partition_keys =
    reinterpret_cast<SORT_KEY*>(merged_partition.get());
  merged_partition_count = 0;
  merged_partition_index = 0;

  idx_t active_runs = 0;
  for (idx_t run_idx = 0; run_idx < gstate.num_runs; run_idx++) {
    auto& state = states[run_idx];
    state.SetKeepPinned(true);
    state.SetPinPayload(true);

    // Keep track of how many runs are actively being merged
    const auto& run_boundary = run_boundaries[run_idx];
    if (run_boundary.begin == run_boundary.end) {
      continue;
    }
    active_runs++;

    for (auto it = BLOCK_ITERATOR(state, run_boundary.begin);
         it != BLOCK_ITERATOR(state, run_boundary.end); ++it) {
      merged_partition_keys[merged_partition_count++] = *it;
    }
  }

  if (active_runs == 1 || gstate.merger.is_index_sort) {
    return;  // Only one active run, no need to sort (or index sort, which is
             // approximate sorting)
  }

  // Seems counter-intuitive to re-sort instead of merging, but modern sorting
  // algorithms detect and merge
  static const auto fallback = [](SORT_KEY* begin, SORT_KEY* end) {
    duckdb_pdqsort::pdqsort_branchless(begin, end);
  };
  duckdb_vergesort::vergesort(merged_partition_keys,
                              merged_partition_keys + merged_partition_count,
                              std::less<SORT_KEY>(), fallback);
}

void SortedRunMergerLocalState::ScanPartition(
  SortedRunMergerGlobalState& gstate, DataChunk& chunk) {
  switch (sort_key_type) {
#define DUCKDB_SORT_KEY_CASE(SORT_KEY_TYPE) \
  case SortKeyType::SORT_KEY_TYPE:          \
    return TemplatedScanPartition<SortKeyType::SORT_KEY_TYPE>(gstate, chunk);
    DUCKDB_FOR_EACH_SORT_KEY_TYPE(DUCKDB_SORT_KEY_CASE)
#undef DUCKDB_SORT_KEY_CASE
    default:
      throw NotImplementedException(
        "SortedRunMergerLocalState::ScanPartition for %s",
        magic_enum::enum_name(sort_key_type));
  }
}

template<SortKeyType SORT_KEY_TYPE>
void SortedRunMergerLocalState::TemplatedScanPartition(
  SortedRunMergerGlobalState& gstate, DataChunk& chunk) {
  using SORT_KEY = SortKey<SORT_KEY_TYPE>;
  const auto count = std::min<idx_t>(
    merged_partition_count - merged_partition_index, STANDARD_VECTOR_SIZE);

  // Grab pointers to sort keys
  const auto merged_partition_keys =
    reinterpret_cast<SORT_KEY*>(merged_partition.get()) +
    merged_partition_index;
  {
    auto writer = FlatVector::Writer<SORT_KEY*>(sort_key_pointers, count);
    for (idx_t i = 0; i < count; i++) {
      writer.WriteValue(&merged_partition_keys[i]);
    }
  }
  merged_partition_index += count;

  // Scan
  sorted_run_scan_state.Scan(*gstate.merger.sorted_runs[0], sort_key_pointers,
                             chunk);
}

void SortedRunMergerLocalState::MaterializePartition(
  SortedRunMergerGlobalState& gstate) {
  std::unique_ptr<SortedRun> sorted_run;
  switch (sort_key_type) {
#define DUCKDB_SORT_KEY_CASE(SORT_KEY_TYPE)                              \
  case SortKeyType::SORT_KEY_TYPE:                                       \
    sorted_run =                                                         \
      TemplatedMaterializePartition<SortKeyType::SORT_KEY_TYPE>(gstate); \
    break;
    DUCKDB_FOR_EACH_SORT_KEY_TYPE(DUCKDB_SORT_KEY_CASE)
#undef DUCKDB_SORT_KEY_CASE
    default:
      throw NotImplementedException(
        "SortedRunMergerLocalState::MaterializePartition for %s",
        magic_enum::enum_name(sort_key_type));
  }

  // Add to global state
  absl::MutexLock guard(gstate.materialized_partition_lock);
  if (gstate.materialized_partitions.size() < partition_idx.GetIndex() + 1) {
    gstate.materialized_partitions.resize(partition_idx.GetIndex() + 1);
  }
  gstate.materialized_partitions[partition_idx.GetIndex()] =
    std::move(sorted_run);
}

template<SortKeyType SORT_KEY_TYPE>
std::unique_ptr<SortedRun>
SortedRunMergerLocalState::TemplatedMaterializePartition(
  SortedRunMergerGlobalState& gstate) {
  using SORT_KEY = SortKey<SORT_KEY_TYPE>;
  const auto merged_partition_keys =
    reinterpret_cast<SORT_KEY*>(merged_partition.get()) +
    merged_partition_index;

  TupleDataChunkState key_data_input;
  const auto key_locations =
    FlatVector::GetDataMutable<data_ptr_t>(key_data_input.row_locations);
  const auto key_heap_locations =
    FlatVector::GetDataMutable<data_ptr_t>(key_data_input.heap_locations);
  const auto key_heap_sizes =
    FlatVector::GetDataMutable<idx_t>(key_data_input.heap_sizes);

  TupleDataChunkState payload_data_input;
  const auto payload_locations =
    FlatVector::GetDataMutable<data_ptr_t>(payload_data_input.row_locations);

  auto sorted_run = gstate.merger.sorted_runs[0]->CreateRunForMaterialization();

  while (merged_partition_index < merged_partition_count) {
    const auto count = std::min<idx_t>(
      merged_partition_count - merged_partition_index, STANDARD_VECTOR_SIZE);
    for (idx_t i = 0; i < count; i++) {
      auto& key = merged_partition_keys[merged_partition_index + i];
      key_locations[i] = data_ptr_cast(&key);
      if (!SORT_KEY::CONSTANT_SIZE) {
        key_heap_locations[i] = key.GetData();
        key_heap_sizes[i] = key.GetHeapSize();
      }
      if (SORT_KEY::HAS_PAYLOAD) {
        payload_locations[i] = key.GetPayload();
      }
    }

    if (SORT_KEY::HAS_PAYLOAD) {
      if (!sorted_run->payload_data->GetLayout().AllConstant()) {
        sorted_run->payload_data->FindHeapPointers(payload_data_input, count);
      }
      sorted_run->payload_append_state.chunk_state.heap_sizes.Reference(
        payload_data_input.heap_sizes);
      sorted_run->payload_data->TakeRows(sorted_run->payload_append_state,
                                         count);
      sorted_run->payload_data->CopyRows(
        sorted_run->payload_append_state.chunk_state, payload_data_input,
        *FlatVector::IncrementalSelectionVector(), count);

      const auto new_payload_locations = FlatVector::GetData<const data_ptr_t>(
        sorted_run->payload_append_state.chunk_state.row_locations);
      for (idx_t i = 0; i < count; i++) {
        auto& key = merged_partition_keys[merged_partition_index + i];
        key.SetPayload(new_payload_locations[i]);
      }
    }

    sorted_run->key_append_state.chunk_state.heap_sizes.Reference(
      key_data_input.heap_sizes);
    sorted_run->key_data->TakeRows(sorted_run->key_append_state, count);
    sorted_run->key_data->CopyRows(
      sorted_run->key_append_state.chunk_state, key_data_input,
      *FlatVector::IncrementalSelectionVector(), count);

    merged_partition_index += count;
  }

  sorted_run->key_data->FinishAppend(sorted_run->key_append_state);
  if (sorted_run->payload_data) {
    sorted_run->payload_data->FinishAppend(sorted_run->payload_append_state);
  }

  return sorted_run;
}

//===--------------------------------------------------------------------===//
// Sorted Run Merger
//===--------------------------------------------------------------------===//
SortedRunMerger::SortedRunMerger(
  const Sort& sort_p, std::vector<std::unique_ptr<SortedRun>>&& sorted_runs_p,
  idx_t partition_size_p, bool external_p, bool is_index_sort_p,
  idx_t memory_budget_p)
  : scheduler(irs::Runtime::Get().Scheduler()),
    sort(sort_p),
    sorted_runs(std::move(sorted_runs_p)),
    total_count(SortedRunsTotalCount(sorted_runs)),
    partition_size(partition_size_p),
    external(external_p),
    is_index_sort(is_index_sort_p),
    memory_budget(memory_budget_p) {}

SortedRunMerger::~SortedRunMerger() {
  static constexpr idx_t PARALLEL_DESTROY_THRESHOLD = 1048576;
  if (total_count > PARALLEL_DESTROY_THRESHOLD) {
    ParallelDestroyTask<decltype(sorted_runs)>::Schedule(scheduler,
                                                         sorted_runs);
  }
}

std::unique_ptr<LocalSourceState> SortedRunMerger::GetLocalSourceState(
  ExecutionContext&, GlobalSourceState& gstate_p) const {
  auto& gstate = downCast<SortedRunMergerGlobalState>(gstate_p);
  absl::MutexLock guard(gstate.lock);
  return std::make_unique<SortedRunMergerLocalState>(gstate);
}

std::unique_ptr<GlobalSourceState> SortedRunMerger::GetGlobalSourceState(
  ClientContext& context) const {
  return std::make_unique<SortedRunMergerGlobalState>(context, *this);
}

SourceResultType SortedRunMerger::GetData(ExecutionContext&, DataChunk& chunk,
                                          OperatorSourceInput& input) const {
  auto& gstate = downCast<SortedRunMergerGlobalState>(input.global_state);
  auto& lstate = downCast<SortedRunMergerLocalState>(input.local_state);

  while (chunk.size() == 0) {
    if (!lstate.TaskFinished() || gstate.AssignTask(lstate)) {
      lstate.ExecuteTask(gstate, &chunk);
    } else {
      break;
    }
  }

  if (chunk.size() != 0) {
    return SourceResultType::HAVE_MORE_OUTPUT;
  }

  // Done
  lstate.Clear();
  return SourceResultType::FINISHED;
}

OperatorPartitionData SortedRunMerger::GetPartitionData(
  ExecutionContext&, DataChunk&, GlobalSourceState&, LocalSourceState& lstate_p,
  const OperatorPartitionInfo&) const {
  auto& lstate = downCast<SortedRunMergerLocalState>(lstate_p);
  return OperatorPartitionData(lstate.partition_idx.GetIndex());
}

ProgressData SortedRunMerger::GetProgress(ClientContext&,
                                          GlobalSourceState& gstate_p) const {
  auto& gstate = downCast<SortedRunMergerGlobalState>(gstate_p);
  ProgressData res;
  res.done =
    static_cast<double>(std::min<idx_t>(gstate.progress_scanned, total_count));
  res.total = static_cast<double>(total_count);
  res.invalid = false;
  return res;
}

bool SortedRunMerger::IsFinished(GlobalSourceState& gstate_p) const {
  auto& gstate = downCast<SortedRunMergerGlobalState>(gstate_p);
  return gstate.total_scanned == total_count;
}

//===--------------------------------------------------------------------===//
// Non-Standard Interface
//===--------------------------------------------------------------------===//
SourceResultType SortedRunMerger::MaterializeSortedRun(
  ExecutionContext&, OperatorSourceInput& input) const {
  auto& gstate = downCast<SortedRunMergerGlobalState>(input.global_state);
  auto& lstate = downCast<SortedRunMergerLocalState>(input.local_state);

  SourceResultType res = SourceResultType::HAVE_MORE_OUTPUT;
  while (true) {
    if (!lstate.TaskFinished() || gstate.AssignTask(lstate)) {
      res = lstate.ExecuteTask(gstate, nullptr);
    } else {
      break;
    }
  }
  lstate.Clear();  // Done

  // The thread that completes the materialization returns FINISHED, all other
  // threads return HAVE_MORE_OUTPUT
  return res;
}

std::unique_ptr<SortedRun> SortedRunMerger::GetSortedRun(
  GlobalSourceState& global_state) {
  auto& gstate = downCast<SortedRunMergerGlobalState>(global_state);
  D_ASSERT(total_count != 0);
  absl::MutexLock guard(gstate.materialized_partition_lock);
  if (gstate.materialized_partitions.empty()) {
    return nullptr;
  }
  auto& target = *gstate.materialized_partitions[0];
  for (idx_t i = 1; i < gstate.materialized_partitions.size(); i++) {
    auto& source = gstate.materialized_partitions[i];
    target.key_data->Combine(*source->key_data);
    if (target.payload_data) {
      target.payload_data->Combine(*source->payload_data);
    }
    source.reset();
  }
  auto res = std::move(gstate.materialized_partitions[0]);
  gstate.materialized_partitions.clear();
  return res;
}

}  // namespace duckdb
