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

#include "iresearch/execution/group_top_n_table.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <mutex>
#include <numeric>
#include <optional>
#include <span>
#include <utility>

#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/radix_partitioning.hpp"
#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/types/row/partitioned_tuple_data.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/group_limits.hpp"
#include "iresearch/execution/ht_entry.hpp"
#include "iresearch/execution/operator/order/physical_top_n.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "iresearch/utils/containers/free_memory.hpp"
#include "iresearch/utils/cpu_groups.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/distinct_estimate.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/parallel_for.hpp"
#include "iresearch/utils/relax.hpp"

namespace duckdb {
namespace {

idx_t MemoryPerGroup(const GroupedAggregateData& data,
                     const TupleDataLayout& layout) {
  static constexpr idx_t ROWS_PER_GROUP = 4;
  static constexpr idx_t UNKNOWN_TEXT = 128;
  auto bytes = ROWS_PER_GROUP * (layout.GetRowWidth() + sizeof(ht_entry_t));
  for (idx_t i = 0; i < data.groups.size(); i++) {
    if (data.groups[i]->GetReturnType().InternalType() !=
        PhysicalType::VARCHAR) {
      continue;
    }
    const auto stats =
      data.group_stats.empty() ? nullptr : data.group_stats[i].get();
    bytes += stats && StringStats::HasMaxStringLength(*stats)
               ? StringStats::MaxStringLength(*stats)
               : UNKNOWN_TEXT;
  }
  return bytes;
}

bool MayShareTables(const idx_t threads) {
  static constexpr idx_t LEAST_THREADS_PER_TABLE = 2;
  return threads >=
         LEAST_THREADS_PER_TABLE * irs::CpuGroups::OfProcess().Count();
}

idx_t MostCopiesOfGroups(const GroupedAggregateData& data,
                         const idx_t threads) {
  return data.KeepsValues() || !MayShareTables(threads)
           ? threads
           : irs::CpuGroups::OfProcess().Count();
}

bool HoldsStatesApart(const TupleDataLayout& layout,
                      const ArenaAllocator& allocator) {
  return layout.HasDestructor() || allocator.SizeInBytes() != 0;
}

struct KeptGroups {
  ~KeptGroups() {
    if (data) {
      GroupedAggregateHashTable::DestroyStates(*data);
    }
  }

  const TupleDataCollection& Groups() const {
    return *data->GetPartitions()[0];
  }
  bool HoldsStatesApart() const {
    return data && duckdb::HoldsStatesApart(data->GetLayout(), *allocator);
  }
  bool IsNeeded() const {
    return !rows.empty() || gave_groups || HoldsStatesApart();
  }
  void Partition(idx_t hash_offset, idx_t radix_bits);
  std::span<const data_ptr_t> RowsOf(idx_t part, idx_t parts) const;
  bool TakeGroupsOf(KeptGroups& other,
                    const irs::Published<std::string>& newest,
                    const std::atomic<idx_t>& sinking);

  idx_t cpu_group = 0;
  std::unique_ptr<GroupedAggregateHashTable> table;
  std::shared_ptr<ArenaAllocator> allocator;
  std::unique_ptr<PartitionedTupleData> data;
  std::string first_key;
  irs::Published<std::string>::Reader bound;
  std::vector<data_ptr_t> rows;
  std::vector<idx_t> partition_ends;
  bool gave_groups = false;
};

void KeptGroups::Partition(const idx_t hash_offset, const idx_t radix_bits) {
  partition_ends.assign(RadixPartitioning::NumberOfPartitions(radix_bits), 0);
  irs::ScratchVector<uint16_t> partitions(rows.size());
  for (idx_t i = 0; i < rows.size(); i++) {
    const auto partition = RadixPartitioning::ApplyMask(
      Load<hash_t>(rows[i] + hash_offset), radix_bits);
    partitions[i] = UnsafeNumericCast<uint16_t>(partition);
    partition_ends[partition]++;
  }
  std::exclusive_scan(partition_ends.begin(), partition_ends.end(),
                      partition_ends.begin(), idx_t(0));
  std::vector<data_ptr_t> partitioned(rows.size());
  for (idx_t i = 0; i < rows.size(); i++) {
    partitioned[partition_ends[partitions[i]]++] = rows[i];
  }
  rows = std::move(partitioned);
}

bool KeptGroups::TakeGroupsOf(KeptGroups& other,
                              const irs::Published<std::string>& newest,
                              const std::atomic<idx_t>& sinking) {
  static constexpr idx_t ROWS_PER_STEP = 512;
  const std::span added(other.rows);
  const auto held = rows.size();
  auto shares_most = true;
  idx_t done = 0;
  while (shares_most && done != added.size() &&
         sinking.load(std::memory_order_relaxed) != 0) {
    const auto count = std::min<idx_t>(ROWS_PER_STEP, added.size() - done);
    const auto before = rows.size();
    table->MergeRows(Groups(), added.subspan(done), count, rows);
    shares_most = 2 * (rows.size() - before) <= count;
    done += count;
  }
  if (done != 0) {
    partition_ends.clear();
    first_key = std::min(first_key, other.first_key);
    if (bound.IsNewest(newest)) {
      bound = other.bound;
    }
  }
  other.rows.erase(other.rows.begin(), other.rows.begin() + done);
  for (auto& end : other.partition_ends) {
    end -= std::min(end, done);
  }
  other.table.reset();
  other.gave_groups = other.gave_groups || rows.size() != held;
  return shares_most;
}

std::span<const data_ptr_t> KeptGroups::RowsOf(const idx_t part,
                                               const idx_t parts) const {
  const bool is_partitioned = !partition_ends.empty();
  const auto row_at = [&](const idx_t position) {
    const auto cut =
      position * (is_partitioned ? partition_ends.size() : rows.size()) / parts;
    return !is_partitioned || cut == 0 ? cut : partition_ends[cut - 1];
  };
  const auto begin = row_at(part);
  return std::span(rows).subspan(begin, row_at(part + 1) - begin);
}

class GroupTopNRun {
 public:
  GroupTopNRun(ClientContext& context, const GroupTopNTable& top_n,
               irs::GroupBound& bound, idx_t parts = 1);

  void SeekBound(bool seeks);
  idx_t CountAhead(irs::GroupsInBound& in_bound, DataChunk& groups,
                   DataChunk& payload) {
    return bounded.CountAhead(*table, in_bound, groups, payload);
  }
  template<typename GROUPS>
  void Sink(GROUPS& groups, const std::vector<idx_t>& filter,
            idx_t rows_in_bound);
  void EstimateGroups(double growth = std::numeric_limits<double>::infinity());
  idx_t SharableBytes() const;
  std::unique_ptr<GroupedAggregateHashTable> TakeTable() {
    return std::move(table);
  }
  std::unique_ptr<KeptGroups> Finish();

 private:
  std::unique_ptr<GroupedAggregateHashTable> CreateTable() const;
  idx_t MostGroups() const;
  void Grow();
  void MakeRoom();
  void Clean();
  void DropGroups(idx_t capacity);
  void MoveRows(std::vector<data_ptr_t>& rows, idx_t capacity);

  ClientContext& context;
  const GroupTopNTable& top_n;
  const irs::GroupBound& bound;
  const idx_t threads;
  const idx_t cached_bytes;
  irs::BoundedGroups bounded;
  std::unique_ptr<GroupedAggregateHashTable> table;
  const double most_groups;
  idx_t lookups = 0;
  irs::DistinctSeen seen;
  irs::DistinctLooks looks;
  idx_t expected_groups = 0;
  double expected_rows_per_group = 0;
  bool knows_groups = false;
  bool seeks_bound = true;
};

GroupTopNRun::GroupTopNRun(ClientContext& context_p,
                           const GroupTopNTable& top_n_p,
                           irs::GroupBound& bound_p, const idx_t parts)
  : context(context_p),
    top_n(top_n_p),
    bound(bound_p),
    threads(TaskScheduler::QueryThreads(context)),
    cached_bytes(
      parts == 1 ? irs::CpuGroups::OfProcess().LeastCacheBytesPerThread(threads)
                 : irs::CpuGroups::OfProcess().CacheBytes() / parts),
    bounded(BufferAllocator::Get(context), bound_p, threads, parts),
    table(CreateTable()),
    most_groups(static_cast<double>(bound.limit) / static_cast<double>(parts)) {
}

std::unique_ptr<GroupedAggregateHashTable> GroupTopNRun::CreateTable() const {
  static constexpr idx_t DEAD_GROUP_FACTOR = 2;
  const auto groups =
    DEAD_GROUP_FACTOR *
    (std::min<idx_t>(bound.limit, STANDARD_VECTOR_SIZE) + STANDARD_VECTOR_SIZE);
  return top_n.CreateHT(
    context, GroupedAggregateHashTable::GetCapacityForCount(groups), 0);
}

void GroupTopNRun::SeekBound(const bool seeks) {
  if (std::exchange(seeks_bound, seeks) != seeks) {
    bounded.KeepAllGroups(*table, !seeks);
    table->EnableHLL(!seeks);
  }
}

template<typename GROUPS>
void GroupTopNRun::Sink(GROUPS& groups, const std::vector<idx_t>& filter,
                        const idx_t rows_in_bound) {
  const auto count = groups.Count();
  const auto is_full = table->Count() + count > MostGroups();
  if (!bound.boundary.Key().HasValue()) {
    if (is_full) {
      Grow();
    }
  } else if (is_full) {
    MakeRoom();
  } else {
    Clean();
  }
  lookups += count;
  seen.draws += static_cast<double>(groups.CountOfRuns());
  seen.distinct +=
    static_cast<double>(bounded.AddTo(*table, groups, filter, rows_in_bound));
}

void GroupTopNRun::EstimateGroups(const double growth) {
  static constexpr double MOST_LIMITS = 16;
  static constexpr double LEAST_PART_SEEN = 0.25;
  static constexpr double LEAST_GROUPS_PER_KEPT = 1.1;
  if (!looks.IsDue(seen)) {
    return;
  }
  const auto most = std::max(MOST_LIMITS * most_groups, 2 * seen.distinct);
  const auto groups = looks.RareValues(seen, most);
  looks.Note(seen);
  const auto expected_draws =
    growth * irs::DrawsForDistinct(seen.distinct, groups);
  knows_groups = groups < most;
  expected_rows_per_group =
    static_cast<double>(threads) * expected_draws / groups;
  expected_groups = LossyNumericCast<idx_t>(
    std::min(most_groups, irs::ExpectedDistinct(groups, expected_draws)));
  const auto keeps_nearly_all =
    seen.distinct >= LEAST_PART_SEEN * most_groups &&
    groups <= LEAST_GROUPS_PER_KEPT * most_groups;
  bounded.KeepAllGroups(*table, !seeks_bound || keeps_nearly_all);
}

idx_t GroupTopNRun::SharableBytes() const {
  static constexpr double LEAST_ROWS_PER_GROUP = 4;
  static constexpr double MANY_ROWS_OF_THREAD = 10;
  static constexpr idx_t BYTES_OF_CORE_CACHE = 1280 * 1024;
  const auto& layout = table->GetLayout();
  if (!knows_groups || expected_rows_per_group < LEAST_ROWS_PER_GROUP ||
      HoldsStatesApart(layout, *table->GetAggregateAllocator())) {
    return 0;
  }
  const auto capacity =
    std::max(table->Capacity(),
             GroupedAggregateHashTable::GetCapacityForCount(expected_groups));
  const auto slots = std::min(capacity * sizeof(ht_entry_t),
                              expected_groups * ABSL_CACHELINE_SIZE);
  const auto bytes = slots + expected_groups * layout.GetRowWidth();
  const auto rows_of_thread =
    expected_rows_per_group / static_cast<double>(threads);
  return bytes <= BYTES_OF_CORE_CACHE && rows_of_thread >= MANY_ROWS_OF_THREAD
           ? 0
           : bytes;
}

idx_t GroupTopNRun::MostGroups() const {
  static constexpr double MANY_ROWS_OF_THREAD = 8;
  const auto rows_of_thread =
    expected_rows_per_group / static_cast<double>(threads);
  return knows_groups && rows_of_thread >= MANY_ROWS_OF_THREAD
           ? GroupedAggregateHashTable::RoomyThreshold(table->Capacity(),
                                                       cached_bytes)
           : table->ResizeThreshold();
}

void GroupTopNRun::Grow() {
  static constexpr idx_t MOST_GROWTH = 4;
  const auto wanted = GroupedAggregateHashTable::GetCapacityForCount(
    expected_groups + STANDARD_VECTOR_SIZE);
  const auto most =
    knows_groups ? wanted : std::min(wanted, MOST_GROWTH * table->Capacity());
  table->Resize(std::max(most, 2 * table->Capacity()));
}

void GroupTopNRun::MakeRoom() {
  lookups = 0;
  bounded.ReadNewGroups(*table);
  const auto keeps_most = bounded.KeptPart(*table) > 0.5;
  DropGroups(keeps_most ? 2 * table->Capacity() : table->Capacity());
}

void GroupTopNRun::Clean() {
  static constexpr idx_t LOOKUPS_PER_GROUP = 4;
  static constexpr idx_t SLOTS_PER_GROUP = 3;
  if (lookups < LOOKUPS_PER_GROUP * table->Count()) {
    return;
  }
  lookups = 0;
  bounded.ReadNewGroups(*table);
  bounded.KnowOwnBest(*table);
  if (SLOTS_PER_GROUP * table->Count() >= table->Capacity() &&
      bounded.KeptPart(*table) < 0.75) {
    DropGroups(table->Capacity());
  }
}

void GroupTopNRun::DropGroups(const idx_t capacity) {
  auto best = bounded.BestRows(*table);
  if (table->GetMaterializedCount() < 2 * capacity) {
    table->KeepRows(best.data(), best.size(), capacity);
  } else {
    MoveRows(best, capacity);
    bounded.MovedTo(best);
  }
}

void GroupTopNRun::MoveRows(std::vector<data_ptr_t>& rows,
                            const idx_t capacity) {
  if (table->GetAggregateAllocator()->SizeInBytes() == 0) {
    TupleDataChunkState moved;
    table->CompactRows(moved, rows.data(), rows.size(), capacity);
  } else {
    auto copy = top_n.CreateHT(context, capacity, 0);
    copy->CopyRows(*table, rows.data(), rows.size());
    table = std::move(copy);
  }
}

std::unique_ptr<KeptGroups> GroupTopNRun::Finish() {
  static constexpr idx_t FEW_ROWS = 4 * STANDARD_VECTOR_SIZE;
  auto first_key = bounded.Finish(*table);
  if (table->Count() == 0 || !bound.Contains(first_key)) {
    return nullptr;
  }
  auto kept = std::make_unique<KeptGroups>();
  kept->first_key = std::move(first_key);
  kept->bound.Refresh(bound.boundary.Key());
  kept->rows = bounded.RowsInBound(*table);
  if (bound.limit > STANDARD_VECTOR_SIZE &&
      table->GetMaterializedCount() > 2 * kept->rows.size() + FEW_ROWS) {
    MoveRows(kept->rows,
             GroupedAggregateHashTable::GetCapacityForCount(kept->rows.size()));
  }
  kept->allocator = table->GetAggregateAllocator();
  kept->data = table->TakePinnedData();
  kept->table = std::move(table);
  return kept;
}

struct ABSL_CACHELINE_ALIGNED SharedRun {
  absl::Mutex lock;
  std::unique_ptr<GroupTopNRun> run ABSL_GUARDED_BY(lock);
};

struct TopGroups {
  std::vector<data_ptr_t> rows;
  bool is_merged = false;
};

enum class LimitedBy : uint8_t {
  UNDECIDED,
  BOUND,
  FIRST_GROUPS,
};

class GroupTopNGlobalSinkState : public GlobalSinkState {
 public:
  GroupTopNGlobalSinkState(ClientContext& context, const GroupTopNTable& top_n,
                           const AggregateInput& input)
    : bound(BufferAllocator::Get(context), top_n.group_types, top_n.Limit()),
      threads(TaskScheduler::QueryThreads(context)),
      radix_bits(RadixBitsFor(threads)),
      hash_offset(top_n.GetLayout().GetOffsets()[top_n.group_types.size()]),
      input(input),
      cpus(irs::CpuGroups::OfProcess()),
      shared_runs(cpus.Count() * MostParts(cpus)) {
    StartJudging(top_n);
    if (bound.limit > STANDARD_VECTOR_SIZE) {
      temporary_memory_state =
        TemporaryMemoryManager::Get(context).Register(context);
      Reserve(context, top_n);
    }
  }

  void Reserve(ClientContext& context, const GroupTopNTable& top_n);
  void Clear(ClientContext& context, const GroupTopNTable& top_n,
             idx_t thread_count);
  void Release();
  LimitedBy Limiter() const {
    return limited_by.load(std::memory_order_acquire);
  }
  LimitedBy Judge(ClientContext& context, const GroupTopNTable& top_n,
                  irs::GroupsInBound& groups) ABSL_NO_THREAD_SAFETY_ANALYSIS;
  void StopJudging();
  void ForgetSample() { sample.reset(); }
  double GrowthAfter(idx_t rows_of_thread) const;
  void ShareRunsOf(idx_t bytes);
  bool SharesRuns() const {
    return shares_runs.load(std::memory_order_relaxed);
  }
  idx_t SharedRadixBits() const {
    static constexpr idx_t PARTS_PER_THREAD = 2;
    return std::bit_width(
      PARTS_PER_THREAD * std::min<idx_t>(threads, cpus.Cores()) - 1);
  }
  void SinkShared(ClientContext& context, const GroupTopNTable& top_n,
                  irs::GroupsInBound& groups, const std::vector<idx_t>& filter)
    ABSL_NO_THREAD_SAFETY_ANALYSIS;
  void KeepSharedRuns(ClientContext& context, const GroupTopNTable& top_n);
  void StartSinking() { sinking.fetch_add(1, std::memory_order_relaxed); }
  void StopSinking() { sinking.fetch_sub(1, std::memory_order_relaxed); }
  void Add(std::unique_ptr<KeptGroups> run);
  std::unique_ptr<KeptGroups> TakeRunWithTable(idx_t cpu_group);
  std::unique_ptr<KeptGroups> MergeWithOthers(std::unique_ptr<KeptGroups> run);
  void Collect(ClientContext& context, const GroupTopNTable& top_n,
               std::unique_ptr<KeptGroups> run);
  void Keep(ClientContext& context, const GroupTopNTable& top_n,
            GroupTopNRun& run);
  void Split(ClientContext& context);
  void Sort(ClientContext& context, const GroupTopNTable& top_n);

  std::unique_ptr<TemporaryMemoryState> temporary_memory_state;
  irs::GroupBound bound;
  idx_t threads;
  idx_t radix_bits;
  const idx_t hash_offset;
  const AggregateInput input;
  std::unique_ptr<GlobalSinkState> first_groups;
  std::vector<std::shared_ptr<ArenaAllocator>> allocators;
  std::vector<std::unique_ptr<KeptGroups>> runs;
  irs::PairwiseMerge<std::vector<data_ptr_t>> collected;
  std::vector<TopGroups> parts;
  idx_t row_count = 0;
  bool may_exceed_bound = false;

 private:
  void StartJudging(const GroupTopNTable& top_n);

  static idx_t RadixBitsFor(const idx_t threads) {
    static constexpr idx_t PARTITIONS_PER_THREAD = 4;
    return std::clamp<idx_t>(
      std::bit_width(PARTITIONS_PER_THREAD * threads - 1), 4, 10);
  }

  static idx_t MostParts(const irs::CpuGroups& cpus) {
    static constexpr idx_t PARTS_PER_CORE = 2;
    return std::bit_ceil(PARTS_PER_CORE * cpus.Cores());
  }

  std::atomic<LimitedBy> limited_by{LimitedBy::BOUND};
  absl::Mutex judge_lock;
  std::unique_ptr<irs::RowSample> sample;
  const irs::CpuGroups& cpus;
  std::vector<SharedRun> shared_runs;
  std::atomic<bool> shares_runs{false};
  std::atomic<idx_t> sinking{0};
};

class GroupMerger {
 public:
  GroupMerger(ClientContext& context_p, const GroupTopNTable& top_n_p,
              GroupTopNGlobalSinkState& sink_p)
    : context(context_p),
      top_n(top_n_p),
      sink(sink_p),
      filter(BufferAllocator::Get(context), sink.bound) {}

  void Cut(const TupleDataCollection& groups, std::vector<data_ptr_t>& rows) {
    filter.Keep(groups, rows);
  }
  void Merge(const TupleDataCollection& groups, std::vector<data_ptr_t>& rows,
             idx_t most_groups);
  idx_t MergePart(idx_t part);

 private:
  bool CutsMany(const TupleDataCollection& groups,
                const std::vector<data_ptr_t>& rows);

  ClientContext& context;
  const GroupTopNTable& top_n;
  GroupTopNGlobalSinkState& sink;
  irs::GroupBoundFilter filter;
  std::unique_ptr<GroupedAggregateHashTable> table;
};

void GroupMerger::Merge(const TupleDataCollection& groups,
                        std::vector<data_ptr_t>& rows,
                        const idx_t most_groups) {
  const auto capacity = GroupedAggregateHashTable::GetCapacityForCount(
    std::min<idx_t>(rows.size(), most_groups));
  if (table) {
    table->Abandon(capacity);
  } else {
    table = top_n.CreateHT(context, capacity, 0);
    const absl::MutexLock guard{sink.lock};
    sink.allocators.push_back(table->GetAggregateAllocator());
  }
  table->MergeRows(groups, rows);
}

bool GroupMerger::CutsMany(const TupleDataCollection& groups,
                           const std::vector<data_ptr_t>& rows) {
  static constexpr idx_t SAMPLED_ROWS = 64;
  std::vector<data_ptr_t> sample;
  const auto step = rows.size() / SAMPLED_ROWS + 1;
  sample.reserve(rows.size() / step + 1);
  for (idx_t i = 0; i < rows.size(); i += step) {
    sample.push_back(rows[i]);
  }
  return !sample.empty() && filter.KeptPart(groups, std::move(sample)) < 0.75;
}

idx_t GroupMerger::MergePart(const idx_t part) {
  auto& merged = sink.parts[part].rows;
  idx_t run_count = 0;
  for (const auto& run : sink.runs) {
    const auto added = run->RowsOf(part, sink.parts.size());
    merged.insert(merged.end(), added.begin(), added.end());
    run_count += !added.empty();
  }
  const auto row_count = merged.size();
  const auto& groups = sink.runs[0]->Groups();
  const auto cuts_first =
    sink.may_exceed_bound && (run_count == 1 || CutsMany(groups, merged));
  if (cuts_first) {
    Cut(groups, merged);
  }
  if (run_count > 1) {
    Merge(groups, merged, 2 * sink.bound.limit / sink.parts.size());
  }
  if (sink.may_exceed_bound && !cuts_first) {
    Cut(groups, merged);
  }
  sink.parts[part].is_merged = true;
  return row_count - merged.size();
}

void GroupTopNGlobalSinkState::Reserve(ClientContext& context,
                                       const GroupTopNTable& top_n) {
  if (temporary_memory_state) {
    const auto most_groups =
      MostCopiesOfGroups(top_n.op, threads) * bound.limit;
    temporary_memory_state->SetRemainingSizeAndUpdateReservation(
      context, most_groups * MemoryPerGroup(top_n.op, top_n.GetLayout()));
  }
}

void GroupTopNGlobalSinkState::Release() {
  for (auto& shared : shared_runs) {
    const absl::MutexLock guard{shared.lock};
    shared.run.reset();
  }
  const absl::MutexLock guard{lock};
  for (auto& part : parts) {
    irs::containers::FreeMemory(part.rows);
  }
  runs.clear();
  allocators.clear();
}

void GroupTopNGlobalSinkState::StartJudging(const GroupTopNTable& top_n) {
  const auto may_take_first_groups =
    top_n.TableOfFirstGroups() && input.rows != 0;
  if (may_take_first_groups) {
    sample = std::make_unique<irs::RowSample>(input.LikelyRows(), threads);
  }
  limited_by.store(
    may_take_first_groups ? LimitedBy::UNDECIDED : LimitedBy::BOUND,
    std::memory_order_relaxed);
}

LimitedBy GroupTopNGlobalSinkState::Judge(ClientContext& context,
                                          const GroupTopNTable& top_n,
                                          irs::GroupsInBound& groups) {
  if (!sample->KnowsEnough()) {
    sample->Add(groups.HashesOfRuns(), groups.Count());
    if (!sample->KnowsEnough()) {
      return Limiter();
    }
  }
  const std::unique_lock guard{judge_lock, std::try_to_lock};
  if (const auto limiter = Limiter();
      !guard || limiter != LimitedBy::UNDECIDED) {
    return limiter;
  }
  const auto rare_part = sample->RarePart();
  const auto rows_per_group = sample->RowsPerRareGroup();
  const auto expected_groups = rare_part * input.LikelyRows() / rows_per_group;
  const auto part_of_groups =
    static_cast<double>(bound.limit) / expected_groups;
  const auto cheapest = irs::CheapestLimiter(
    {.threads = threads,
     .threads_share_cores = cpus.ShareCores(threads),
     .is_partitioned = false,
     .in_key_order = false,
     .has_bound = true,
     .row_bytes = top_n.GetLayout().GetRowWidth(),
     .rare_part = rare_part,
     .rows_per_group = rows_per_group,
     .part_of_groups = part_of_groups,
     .part_of_frequent_within_bound =
       groups.PartOfFrequentWithin(*sample, part_of_groups),
     .part_of_lookups_missed =
       irs::SharedGroups::PartOfLookupsMissed(bound.limit, threads),
     .saved_work = top_n.Limit().SavedWork()});
  const auto limiter = cheapest == irs::GroupLimiter::Bound
                         ? LimitedBy::BOUND
                         : LimitedBy::FIRST_GROUPS;
  if (limiter == LimitedBy::FIRST_GROUPS) {
    temporary_memory_state->SetZero();
    first_groups =
      top_n.TableOfFirstGroups()->GetGlobalSinkState(context, input);
    RadixPartitionedHashTable::DecideLimit(*first_groups, cheapest,
                                           expected_groups);
  }
  limited_by.store(limiter, std::memory_order_release);
  return limiter;
}

void GroupTopNGlobalSinkState::StopJudging() {
  const absl::MutexLock guard{judge_lock};
  if (limited_by.load(std::memory_order_relaxed) == LimitedBy::UNDECIDED) {
    limited_by.store(LimitedBy::BOUND, std::memory_order_release);
  }
}

void GroupTopNGlobalSinkState::Clear(ClientContext& context,
                                     const GroupTopNTable& top_n,
                                     const idx_t thread_count) {
  Release();
  parts.clear();
  collected.Take();
  row_count = 0;
  may_exceed_bound = false;
  shares_runs.store(false, std::memory_order_relaxed);
  sinking.store(0, std::memory_order_relaxed);
  threads = thread_count;
  radix_bits = RadixBitsFor(threads);
  bound.Reset();
  first_groups.reset();
  StartJudging(top_n);
  Reserve(context, top_n);
}

double GroupTopNGlobalSinkState::GrowthAfter(const idx_t rows_of_thread) const {
  static constexpr double LEAST_GROWTH = 2;
  return std::max(LEAST_GROWTH,
                  static_cast<double>(input.rows) /
                    static_cast<double>(threads * rows_of_thread));
}

void GroupTopNGlobalSinkState::ShareRunsOf(const idx_t bytes) {
  static constexpr double MOST_PART_OF_CACHES = 0.4;
  const auto caches = static_cast<double>(cpus.Count() * cpus.CacheBytes());
  if (MayShareTables(threads) &&
      static_cast<double>(threads * bytes) > MOST_PART_OF_CACHES * caches) {
    shares_runs.store(true, std::memory_order_relaxed);
  }
}

void GroupTopNGlobalSinkState::SinkShared(ClientContext& context,
                                          const GroupTopNTable& top_n,
                                          irs::GroupsInBound& groups,
                                          const std::vector<idx_t>& filter) {
  static constexpr idx_t MOST_IDLE_ROUNDS = 1024;
  const auto seat = cpus.CurrentSeat();
  const auto parts = idx_t(1) << SharedRadixBits();
  const auto runs =
    std::span(shared_runs).subspan(seat.group * MostParts(cpus), parts);
  const auto first = seat.seat * parts / seat.seats;

  std::array<idx_t, irs::GroupsInBound::kMostParts> left;
  idx_t left_count = 0;
  for (idx_t i = 0; i < parts; i++) {
    left[left_count] = (first + i) % parts;
    left_count += groups.HasPart(left[left_count]);
  }
  const auto sinks = [&](const idx_t part,
                         const bool waits) ABSL_NO_THREAD_SAFETY_ANALYSIS {
    auto& shared = runs[part];
    std::unique_lock guard{shared.lock, std::defer_lock};
    if (waits) {
      guard.lock();
    } else if (!guard.try_lock()) {
      return false;
    }
    auto run = shared.run
                 ? std::move(shared.run)
                 : std::make_unique<GroupTopNRun>(context, top_n, bound, parts);
    run->Sink(groups.TakePart(part), filter, groups.Count());
    run->EstimateGroups();
    shared.run = std::move(run);
    return true;
  };
  for (idx_t idle_rounds = 0; left_count != 0; idle_rounds++) {
    idx_t still_left = 0;
    for (const auto part : std::span(left).first(left_count)) {
      left[still_left] = part;
      still_left += !sinks(part, idle_rounds == MOST_IDLE_ROUNDS);
    }
    if (still_left != left_count) {
      left_count = still_left;
      idle_rounds = 0;
    }
    irs::Relax();
  }
}

void GroupTopNGlobalSinkState::Add(std::unique_ptr<KeptGroups> run) {
  if (threads > 1 && !run->rows.empty() && run->partition_ends.empty()) {
    run->Partition(hash_offset, radix_bits);
  }
  const absl::MutexLock guard{lock};
  runs.push_back(std::move(run));
}

std::unique_ptr<KeptGroups> GroupTopNGlobalSinkState::TakeRunWithTable(
  const idx_t cpu_group) {
  const absl::MutexLock guard{lock};
  const auto found = absl::c_find_if(runs, [&](const auto& run) {
    return run->table && run->cpu_group == cpu_group;
  });
  if (found == runs.end()) {
    return nullptr;
  }
  std::swap(*found, runs.back());
  auto run = std::move(runs.back());
  runs.pop_back();
  return run;
}

std::unique_ptr<KeptGroups> GroupTopNGlobalSinkState::MergeWithOthers(
  std::unique_ptr<KeptGroups> run) {
  run->cpu_group = cpus.CurrentSeat().group;
  auto shares_most = true;
  while (shares_most && sinking.load(std::memory_order_relaxed) != 0) {
    auto other = TakeRunWithTable(run->cpu_group);
    if (!other) {
      return run;
    }
    if (2 * run->rows.size() < other->rows.size()) {
      std::swap(run, other);
    }
    shares_most = run->TakeGroupsOf(*other, bound.boundary.Key(), sinking);
    if (other->IsNeeded()) {
      Add(std::move(other));
    }
  }
  run->table.reset();
  return run;
}

void GroupTopNGlobalSinkState::Collect(ClientContext& context,
                                       const GroupTopNTable& top_n,
                                       std::unique_ptr<KeptGroups> run) {
  run->table.reset();
  auto rows = std::move(run->rows);
  const auto& groups = run->Groups();
  {
    const absl::MutexLock guard{lock};
    runs.push_back(std::move(run));
  }
  if (rows.empty()) {
    return;
  }
  std::optional<GroupMerger> merger;
  collected.Add(std::move(rows), [&](std::vector<data_ptr_t>& best,
                                     const std::vector<data_ptr_t>& other) {
    best.insert(best.end(), other.begin(), other.end());
    if (!merger) {
      merger.emplace(context, top_n, *this);
    }
    merger->Cut(groups, best);
    merger->Merge(groups, best, 2 * bound.limit);
  });
}

void GroupTopNGlobalSinkState::Split(ClientContext& context) {
  static constexpr idx_t ROWS_PER_PART = 512;
  auto best = collected.Take();
  const auto are_states_apart = absl::c_any_of(
    runs, [](const auto& run) { return run->HoldsStatesApart(); });
  const auto rows_per_part = are_states_apart ? 1 : ROWS_PER_PART;
  if (!best.empty()) {
    auto run = std::make_unique<KeptGroups>();
    run->bound.Refresh(bound.boundary.Key());
    irs::GroupBoundFilter(BufferAllocator::Get(context), bound)
      .Keep(runs[0]->Groups(), best);
    run->rows = std::move(best);
    Add(std::move(run));
  }
  for (const auto& run : runs) {
    run->table.reset();
    if (!run->rows.empty() && !bound.Contains(run->first_key)) {
      run->rows.clear();
      run->partition_ends.clear();
    }
  }
  std::erase_if(runs, [](const auto& run) { return !run->IsNeeded(); });
  for (const auto& run : runs) {
    if (runs.size() > 1 && !run->rows.empty() && run->partition_ends.empty()) {
      run->Partition(hash_offset, radix_bits);
    }
    row_count += run->rows.size();
    may_exceed_bound =
      may_exceed_bound ||
      (!run->rows.empty() && !run->bound.IsNewest(bound.boundary.Key()));
  }
  parts.resize(
    std::clamp<idx_t>(row_count / rows_per_part, row_count == 0 ? 0 : 1,
                      RadixPartitioning::NumberOfPartitions(radix_bits)));
}

void GroupTopNGlobalSinkState::Sort(ClientContext& context,
                                    const GroupTopNTable& top_n) {
  if (parts.empty()) {
    return;
  }
  const auto has_rows = [](const auto& run) { return !run->rows.empty(); };
  const idx_t run_count = absl::c_count_if(runs, has_rows);
  std::vector<data_ptr_t> rows;
  if (run_count == 1 && !may_exceed_bound) {
    rows = std::move((*absl::c_find_if(runs, has_rows))->rows);
  } else {
    std::atomic<idx_t> next_part{0};
    const auto workers = irs::QueryWorkers(context);
    irs::ParallelFor(
      workers, std::min(workers.width, parts.size()), [&](idx_t) {
        GroupMerger merger(context, top_n, *this);
        for (idx_t part; (part = next_part.fetch_add(
                            1, std::memory_order_relaxed)) < parts.size();) {
          merger.MergePart(part);
        }
      });
    for (const auto& part : parts) {
      rows.insert(rows.end(), part.rows.begin(), part.rows.end());
    }
  }
  rows = irs::FirstRows(context, bound, runs[0]->Groups(), rows);
  rows.erase(rows.begin(),
             rows.begin() + std::min<idx_t>(top_n.Offset(), rows.size()));
  row_count = rows.size();
  parts.clear();
  parts.push_back({std::move(rows), true});
}

void GroupTopNGlobalSinkState::Keep(ClientContext& context,
                                    const GroupTopNTable& top_n,
                                    GroupTopNRun& run) {
  auto kept = run.Finish();
  if (!kept) {
    return;
  }
  if (kept->HoldsStatesApart() &&
      kept->rows.size() * std::bit_width(threads) <= threads) {
    Collect(context, top_n, std::move(kept));
    return;
  }
  Add(threads == 1 ? std::move(kept) : MergeWithOthers(std::move(kept)));
}

void GroupTopNGlobalSinkState::KeepSharedRuns(ClientContext& context,
                                              const GroupTopNTable& top_n) {
  std::vector<std::unique_ptr<GroupTopNRun>> left;
  for (auto& shared : shared_runs) {
    const absl::MutexLock guard{shared.lock};
    if (shared.run) {
      left.push_back(std::move(shared.run));
    }
  }
  irs::ParallelFor(context, left.size(),
                   [&](const idx_t i) { Keep(context, top_n, *left[i]); });
}

class GroupTopNLocalSinkState : public LocalSinkState {
 public:
  explicit GroupTopNLocalSinkState(const GroupTopNTable& top_n) {
    group_chunk.InitializeEmpty(top_n.group_types);
  }

  irs::GroupsInBound& Groups(ClientContext& context,
                             GroupTopNGlobalSinkState& gstate) {
    return groups ? *groups
                  : groups.emplace(BufferAllocator::Get(context), gstate.bound);
  }
  bool HasCollected() const { return collected_groups.size() != 0; }
  bool HasPutAside() const { return HasCollected() && shared_chunks == 0; }
  bool PutAside(ClientContext& context, const GroupTopNTable& top_n,
                const DataChunk& payload, const std::vector<idx_t>& filter);
  LocalSinkState& FirstGroups(ExecutionContext& context,
                              const RadixPartitionedHashTable& table,
                              GroupTopNGlobalSinkState& gstate);
  SinkResultType SinkFirst(ExecutionContext& context,
                           const RadixPartitionedHashTable& table,
                           GroupTopNGlobalSinkState& gstate,
                           DataChunk& group_rows, DataChunk& payload,
                           const std::vector<idx_t>& filter);
  void SinkOwn(ClientContext& context, const GroupTopNTable& top_n,
               GroupTopNGlobalSinkState& gstate, bool is_undecided,
               DataChunk& group_rows, DataChunk& payload,
               const std::vector<idx_t>& filter);
  void SinkShared(ExecutionContext& context, const GroupTopNTable& top_n,
                  GroupTopNGlobalSinkState& gstate, const DataChunk& payload,
                  const std::vector<idx_t>& filter);
  void SinkCollected(ExecutionContext& context, const GroupTopNTable& top_n,
                     GroupTopNGlobalSinkState& gstate);
  void Clear();
  GroupTopNRun& OwnRun(ClientContext& context, const GroupTopNTable& top_n,
                       GroupTopNGlobalSinkState& gstate) {
    if (!run) {
      run = std::make_unique<GroupTopNRun>(context, top_n, gstate.bound);
    }
    return *run;
  }

  DataChunk group_chunk;
  std::optional<irs::GroupsInBound> groups;
  std::unique_ptr<GroupTopNRun> run;
  std::unique_ptr<LocalSinkState> first_groups;
  idx_t rows = 0;
  bool sinks = false;

 private:
  void SplitFrequent(ClientContext& context, const GroupTopNTable& top_n,
                     GroupTopNGlobalSinkState& gstate,
                     const std::vector<idx_t>& filter);
  void StartCollecting(ClientContext& context, const GroupTopNTable& top_n,
                       const DataChunk& payload,
                       const std::vector<idx_t>& filter);
  void DropCollected() {
    collected_groups.Reset();
    collected_payload.Reset();
  }

  DataChunk collected_groups;
  DataChunk collected_payload;
  optional_ptr<const std::vector<idx_t>> collected_filter;
  idx_t shared_chunks = 0;
};

void GroupTopNLocalSinkState::Clear() {
  group_chunk.Reset();
  groups.reset();
  run.reset();
  first_groups.reset();
  rows = 0;
  sinks = false;
  shared_chunks = 0;
  DropCollected();
}

LocalSinkState& GroupTopNLocalSinkState::FirstGroups(
  ExecutionContext& context, const RadixPartitionedHashTable& table,
  GroupTopNGlobalSinkState& gstate) {
  if (!first_groups) {
    first_groups = table.GetLocalSinkState(context);
    if (run) {
      table.TakeTable(*gstate.first_groups, *first_groups, run->TakeTable());
      run.reset();
    }
  }
  return *first_groups;
}

SinkResultType GroupTopNLocalSinkState::SinkFirst(
  ExecutionContext& context, const RadixPartitionedHashTable& table,
  GroupTopNGlobalSinkState& gstate, DataChunk& group_rows, DataChunk& payload,
  const std::vector<idx_t>& filter) {
  InterruptState interrupt_state;
  OperatorSinkInput input{*gstate.first_groups,
                          FirstGroups(context, table, gstate), interrupt_state};
  return table.SinkGroups(context, group_rows, input, payload, filter);
}

void GroupTopNLocalSinkState::SinkOwn(ClientContext& context,
                                      const GroupTopNTable& top_n,
                                      GroupTopNGlobalSinkState& gstate,
                                      const bool is_undecided,
                                      DataChunk& group_rows, DataChunk& payload,
                                      const std::vector<idx_t>& filter) {
  auto& own = OwnRun(context, top_n, gstate);
  own.SeekBound(!is_undecided);
  if (own.CountAhead(*groups, group_rows, payload) == 0) {
    return;
  }
  own.Sink(*groups, filter, groups->Count());
  own.EstimateGroups(gstate.GrowthAfter(rows));
  if (!is_undecided) {
    gstate.ShareRunsOf(own.SharableBytes());
  }
}

void GroupTopNLocalSinkState::SplitFrequent(ClientContext& context,
                                            const GroupTopNTable& top_n,
                                            GroupTopNGlobalSinkState& gstate,
                                            const std::vector<idx_t>& filter) {
  groups->SplitByHash(gstate.SharedRadixBits());
  if (groups->HasFrequent()) {
    OwnRun(context, top_n, gstate)
      .Sink(groups->TakeFrequent(), filter, groups->Count());
  }
}

void GroupTopNLocalSinkState::SinkShared(ExecutionContext& context,
                                         const GroupTopNTable& top_n,
                                         GroupTopNGlobalSinkState& gstate,
                                         const DataChunk& payload,
                                         const std::vector<idx_t>& filter) {
  static constexpr idx_t LEAST_ROWS = STANDARD_VECTOR_SIZE / 2;
  static constexpr idx_t CHUNKS_PER_LOOK = 64;
  if (shared_chunks++ % CHUNKS_PER_LOOK == 0) {
    groups->FindFrequent();
  }
  SplitFrequent(context.client, top_n, gstate, filter);
  const auto& rare = groups->TakeRare();
  if (rare.Count() >= LEAST_ROWS) {
    gstate.SinkShared(context.client, top_n, *groups, filter);
    return;
  }
  StartCollecting(context.client, top_n, payload, filter);
  rare.AppendTo(collected_groups, collected_payload);
  if (collected_groups.size() >= LEAST_ROWS) {
    SinkCollected(context, top_n, gstate);
  }
}

void GroupTopNLocalSinkState::StartCollecting(
  ClientContext& context, const GroupTopNTable& top_n, const DataChunk& payload,
  const std::vector<idx_t>& filter) {
  if (collected_groups.ColumnCount() == 0) {
    collected_groups.Initialize(BufferAllocator::Get(context),
                                top_n.group_types);
    collected_payload.Initialize(BufferAllocator::Get(context),
                                 payload.GetTypes());
    collected_filter = filter;
  }
}

bool GroupTopNLocalSinkState::PutAside(ClientContext& context,
                                       const GroupTopNTable& top_n,
                                       const DataChunk& payload,
                                       const std::vector<idx_t>& filter) {
  if (run || HasCollected()) {
    return false;
  }
  StartCollecting(context, top_n, payload, filter);
  groups->AppendTo(collected_groups, collected_payload);
  return true;
}

void GroupTopNLocalSinkState::SinkCollected(ExecutionContext& context,
                                            const GroupTopNTable& top_n,
                                            GroupTopNGlobalSinkState& gstate) {
  if (!HasCollected()) {
    return;
  }
  const auto limiter = gstate.Limiter();
  if (limiter == LimitedBy::FIRST_GROUPS) {
    SinkFirst(context, *top_n.TableOfFirstGroups(), gstate, collected_groups,
              collected_payload, *collected_filter);
  } else if (groups->Select(collected_groups, collected_payload) != 0) {
    if (gstate.SharesRuns()) {
      SplitFrequent(context.client, top_n, gstate, *collected_filter);
      gstate.SinkShared(context.client, top_n, *groups, *collected_filter);
    } else {
      SinkOwn(context.client, top_n, gstate, limiter == LimitedBy::UNDECIDED,
              collected_groups, collected_payload, *collected_filter);
    }
  }
  DropCollected();
}

class GroupTopNGlobalSourceState : public GlobalSourceState {
 public:
  GroupTopNGlobalSourceState(ClientContext& context,
                             const GroupTopNTable& top_n)
    : column_ids(GroupedAggregateHashTable::GroupColumns(top_n.GetLayout())) {
    if (const auto table = top_n.TableOfFirstGroups()) {
      first_groups = table->GetGlobalSourceState(context);
    }
  }

  const std::vector<column_t> column_ids;
  std::unique_ptr<GlobalSourceState> first_groups;
  std::atomic<idx_t> next_part{0};
  std::atomic<idx_t> done_rows{0};
};

class GroupTopNLocalSourceState : public LocalSourceState {
 public:
  GroupTopNLocalSourceState(ExecutionContext& context,
                            const GroupTopNTable& top_n)
    : aggregate_allocator(BufferAllocator::Get(context.client)),
      row_state(aggregate_allocator) {
    scan_chunk.Initialize(BufferAllocator::Get(context.client),
                          top_n.ScanChunkTypes());
    cast_vectors.resize(top_n.group_types.size());
  }

  ArenaAllocator aggregate_allocator;
  RowOperationsState row_state;
  DataChunk scan_chunk;
  std::vector<std::unique_ptr<Vector>> cast_vectors;
  std::optional<GroupMerger> merger;
  std::span<data_ptr_t> rows;
  std::unique_ptr<LocalSourceState> first_groups;
};

}  // namespace

GroupTopNTable::GroupTopNTable(GroupingSet& grouping_set_p,
                               const GroupedAggregateData& op_p,
                               TupleDataValidityType group_validity_p,
                               GroupLimit group_limit_p, bool is_sorted_p,
                               idx_t offset_p)
  : GroupingSetTable(grouping_set_p, op_p, group_validity_p),
    group_limit(std::move(group_limit_p)),
    is_sorted(is_sorted_p),
    offset(offset_p) {
  if (group_limit.MayTakeFirstGroups() &&
      group_limit.limit.GetIndex() > STANDARD_VECTOR_SIZE) {
    first_groups = std::make_unique<RadixPartitionedHashTable>(
      grouping_set_p, op_p, group_validity_p);
  }
}

static bool RunsOnFewThreads(ClientContext& context) {
  static constexpr idx_t FEW_THREADS = 2;
  return TaskScheduler::QueryThreads(context) <= FEW_THREADS;
}

bool GroupTopNTable::Fits(ClientContext& context,
                          const GroupedAggregateData& data,
                          const TupleDataLayout& layout) {
  static constexpr idx_t MEMORY_DIVISOR = 4;
  static constexpr idx_t NARROW_ROW_BYTES = 32;
  static constexpr idx_t CACHE_PER_GROUP = 40;
  static constexpr idx_t CACHE_PER_GROUP_OF_FEW_THREADS = 100;
  const auto threads = TaskScheduler::QueryThreads(context);
  const auto& cpus = irs::CpuGroups::OfProcess();
  const auto cache_per_group = cpus.ShareCores(threads + 1)
                                 ? CACHE_PER_GROUP
                                 : CACHE_PER_GROUP_OF_FEW_THREADS;
  const auto copies = MostCopiesOfGroups(data, threads);
  const auto memory_of_copy =
    BufferManager::GetBufferManager(context).GetOperatorMemoryLimit() /
    (MEMORY_DIVISOR * copies);
  const auto limit = data.group_limit.limit.GetIndex();
  const auto keys_in_order = data.group_limit.keys_in_order;
  const auto unpartitioned =
    GroupedAggregateData::MostUnpartitionedGroups(context, keys_in_order);
  const auto most_narrow_groups =
    keys_in_order
      ? unpartitioned
      : std::min<idx_t>(unpartitioned, cpus.CacheBytes() / cache_per_group);
  const auto most_groups = std::min(
    unpartitioned, most_narrow_groups *
                     std::max<idx_t>(layout.GetRowWidth(), NARROW_ROW_BYTES) /
                     NARROW_ROW_BYTES);
  if (limit <= STANDARD_VECTOR_SIZE) {
    return true;
  }
  const auto fits_any_limit = (data.group_limit.needs_order || keys_in_order) &&
                              RunsOnFewThreads(context);
  return limit <= memory_of_copy / MemoryPerGroup(data, layout) &&
         (limit <= most_groups || fits_any_limit);
}

bool GroupTopNTable::Sorts(ClientContext& context,
                           const GroupLimit& group_limit) {
  return group_limit.needs_order &&
         (group_limit.limit.GetIndex() <= STANDARD_VECTOR_SIZE ||
          RunsOnFewThreads(context));
}

void GroupTopNTable::AddParams(
  InsertionOrderPreservingMap<std::string>& result) const {
  if (!is_sorted) {
    result["Group Limit"] = absl::StrCat(group_limit.limit.GetIndex());
    return;
  }
  std::vector<PhysicalTopN::OrderParam> order_params;
  order_params.reserve(group_limit.columns.size());
  for (idx_t i = 0; i < group_limit.columns.size(); i++) {
    order_params.emplace_back(op.groups[group_limit.columns[i]]->ToString(),
                              group_limit.order[i].order_type);
  }
  PhysicalTopN::TopNParamsToString(
    result, group_limit.limit.GetIndex() - offset, offset, order_params);
}

std::unique_ptr<GlobalSinkState> GroupTopNTable::GetGlobalSinkState(
  ClientContext& context, const AggregateInput& input) const {
  return std::make_unique<GroupTopNGlobalSinkState>(context, *this, input);
}

std::unique_ptr<LocalSinkState> GroupTopNTable::GetLocalSinkState(
  ExecutionContext&) const {
  return std::make_unique<GroupTopNLocalSinkState>(*this);
}

void GroupTopNTable::ResetGlobalSinkState(ClientContext& context,
                                          GlobalSinkState& gstate,
                                          idx_t thread_count) const {
  downCast<GroupTopNGlobalSinkState>(gstate).Clear(context, *this,
                                                   thread_count);
}

void GroupTopNTable::ResetLocalSinkState(ExecutionContext&, GlobalSinkState&,
                                         LocalSinkState& lstate_p) const {
  downCast<GroupTopNLocalSinkState>(lstate_p).Clear();
}

SinkResultType GroupTopNTable::Sink(ExecutionContext& context, DataChunk& chunk,
                                    OperatorSinkInput& input,
                                    DataChunk& payload_input,
                                    const std::vector<idx_t>& filter) const {
  auto& gstate = downCast<GroupTopNGlobalSinkState>(input.global_state);
  auto& lstate = downCast<GroupTopNLocalSinkState>(input.local_state);
  auto& group_chunk = lstate.group_chunk;
  PopulateGroupChunk(group_chunk, chunk);
  if (lstate.HasPutAside()) {
    lstate.SinkCollected(context, *this, gstate);
  }
  auto limiter = gstate.Limiter();
  if (limiter != LimitedBy::FIRST_GROUPS) {
    if (!std::exchange(lstate.sinks, true)) {
      gstate.StartSinking();
      SDB_PARK_ONCE_ON_FAILURE("pause_first_limited_groups");
    }
    lstate.rows += chunk.size();
    if (lstate.Groups(context.client, gstate)
          .Select(group_chunk, payload_input) == 0) {
      return SinkResultType::NEED_MORE_INPUT;
    }
    if (limiter == LimitedBy::UNDECIDED) {
      limiter = gstate.Judge(context.client, *this, *lstate.groups);
    }
  }
  const auto is_undecided = limiter == LimitedBy::UNDECIDED;
  if (is_undecided &&
      lstate.PutAside(context.client, *this, payload_input, filter)) {
    return SinkResultType::NEED_MORE_INPUT;
  }
  if (limiter == LimitedBy::FIRST_GROUPS) {
    return lstate.SinkFirst(context, *first_groups, gstate, group_chunk,
                            payload_input, filter);
  }
  if (gstate.SharesRuns()) {
    lstate.SinkShared(context, *this, gstate, payload_input, filter);
  } else {
    lstate.SinkOwn(context.client, *this, gstate, is_undecided, group_chunk,
                   payload_input, filter);
  }
  return SinkResultType::NEED_MORE_INPUT;
}

void GroupTopNTable::Combine(ExecutionContext& context,
                             GlobalSinkState& gstate_p,
                             LocalSinkState& lstate_p) const {
  auto& gstate = downCast<GroupTopNGlobalSinkState>(gstate_p);
  auto& lstate = downCast<GroupTopNLocalSinkState>(lstate_p);
  if (lstate.run || lstate.HasCollected()) {
    gstate.StopJudging();
  }
  lstate.SinkCollected(context, *this, gstate);
  if (gstate.Limiter() == LimitedBy::FIRST_GROUPS) {
    first_groups->Combine(context, *gstate.first_groups,
                          lstate.FirstGroups(context, *first_groups, gstate));
    return;
  }
  if (std::exchange(lstate.sinks, false)) {
    gstate.StopSinking();
  }
  if (lstate.run) {
    gstate.Keep(context.client, *this, *lstate.run);
    lstate.run.reset();
  }
}

void GroupTopNTable::Finalize(ClientContext& context,
                              GlobalSinkState& gstate_p) const {
  auto& gstate = downCast<GroupTopNGlobalSinkState>(gstate_p);
  gstate.ForgetSample();
  if (gstate.first_groups) {
    first_groups->Finalize(context, *gstate.first_groups);
    return;
  }
  gstate.KeepSharedRuns(context, *this);
  gstate.bound.known_groups.Reset();
  gstate.Split(context);
  if (is_sorted) {
    gstate.Sort(context, *this);
  }
  if (gstate.temporary_memory_state) {
    gstate.temporary_memory_state->SetZero();
  }
}

std::unique_ptr<GlobalSourceState> GroupTopNTable::GetGlobalSourceState(
  ClientContext& context) const {
  return std::make_unique<GroupTopNGlobalSourceState>(context, *this);
}

std::unique_ptr<LocalSourceState> GroupTopNTable::GetLocalSourceState(
  ExecutionContext& context) const {
  return std::make_unique<GroupTopNLocalSourceState>(context, *this);
}

void GroupTopNTable::ResetGlobalSourceState(ClientContext& context,
                                            GlobalSourceState& gstate_p) const {
  auto& gstate = downCast<GroupTopNGlobalSourceState>(gstate_p);
  gstate.next_part = 0;
  gstate.done_rows = 0;
  if (first_groups) {
    first_groups->ResetGlobalSourceState(context, *gstate.first_groups);
  }
}

void GroupTopNTable::ResetLocalSourceState(ExecutionContext&,
                                           LocalSourceState& lstate_p) const {
  auto& lstate = downCast<GroupTopNLocalSourceState>(lstate_p);
  lstate.aggregate_allocator.Reset();
  lstate.row_state.addresses.reset();
  lstate.scan_chunk.Reset();
  lstate.merger.reset();
  lstate.rows = {};
  lstate.first_groups.reset();
}

SourceResultType GroupTopNTable::GetData(ExecutionContext& context,
                                         DataChunk& chunk,
                                         GlobalSinkState& sink_p,
                                         OperatorSourceInput& input) const {
  auto& sink = downCast<GroupTopNGlobalSinkState>(sink_p);
  auto& gstate = downCast<GroupTopNGlobalSourceState>(input.global_state);
  auto& lstate = downCast<GroupTopNLocalSourceState>(input.local_state);
  if (sink.first_groups) {
    if (!lstate.first_groups) {
      lstate.first_groups = first_groups->GetLocalSourceState(context);
    }
    OperatorSourceInput first_input{*gstate.first_groups, *lstate.first_groups,
                                    input.interrupt_state};
    return first_groups->GetData(context, chunk, *sink.first_groups,
                                 first_input);
  }
  idx_t done_rows = 0;
  while (lstate.rows.empty()) {
    const auto part = gstate.next_part.fetch_add(1, std::memory_order_relaxed);
    if (part >= sink.parts.size()) {
      return SourceResultType::FINISHED;
    }
    if (!sink.parts[part].is_merged) {
      if (!lstate.merger) {
        lstate.merger.emplace(context.client, *this, sink);
      }
      done_rows += lstate.merger->MergePart(part);
    }
    lstate.rows = sink.parts[part].rows;
  }
  const auto count = std::min<idx_t>(lstate.rows.size(), STANDARD_VECTOR_SIZE);
  Vector locations(LogicalType::POINTER, data_ptr_cast(lstate.rows.data()),
                   count);
  lstate.rows = lstate.rows.subspan(count);
  gstate.done_rows.fetch_add(done_rows + count, std::memory_order_relaxed);

  const auto& all = *FlatVector::IncrementalSelectionVector();
  auto& scan_chunk = lstate.scan_chunk;
  scan_chunk.Reset();
  sink.runs[0]->Groups().Gather(locations, all, count, gstate.column_ids,
                                scan_chunk, all, lstate.cast_vectors);
  scan_chunk.SetChildCardinality(count);
  RowOperations::FinalizeStates(lstate.row_state, GetLayout(), locations,
                                scan_chunk, group_types.size());
  PopulateOutput(scan_chunk, chunk);
  return SourceResultType::HAVE_MORE_OUTPUT;
}

void GroupTopNTable::Release(GlobalSinkState& sink) const {
  downCast<GroupTopNGlobalSinkState>(sink).Release();
}

ProgressData GroupTopNTable::GetProgress(ClientContext& context,
                                         GlobalSinkState& sink_p,
                                         GlobalSourceState& gstate_p) const {
  const auto& sink = downCast<GroupTopNGlobalSinkState>(sink_p);
  const auto& gstate = downCast<GroupTopNGlobalSourceState>(gstate_p);
  if (sink.first_groups) {
    return first_groups->GetProgress(context, *sink.first_groups,
                                     *gstate.first_groups);
  }
  const auto rows = sink.row_count;
  const auto done = gstate.done_rows.load(std::memory_order_relaxed);
  return ProgressData{double(done), double(std::max<idx_t>(rows, 1)), false};
}

idx_t GroupTopNTable::MaxThreads(GlobalSinkState& sink_p) const {
  const auto& sink = downCast<GroupTopNGlobalSinkState>(sink_p);
  return sink.first_groups ? first_groups->MaxThreads(*sink.first_groups)
                           : sink.parts.size();
}

}  // namespace duckdb
