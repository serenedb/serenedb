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

#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <atomic>
#include <duckdb.hpp>
#include <duckdb/common/random_engine.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <duckdb/planner/filter/table_filter_functions.hpp>
#include <duckdb/planner/table_filter.hpp>
#include <duckdb/planner/table_filter_state.hpp>
#include <duckdb/storage/external_file_cache/external_file_cache.hpp>
#include <duckdb/storage/table/row_group_reorderer.hpp>
#include <duckdb/storage/table/scan_state.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/segment_columns.hpp>
#include <iresearch/index/column_extract.hpp>
#include <iresearch/index/docs_mask/docs_mask.hpp>
#include <iresearch/index/hit_batcher.hpp>
#include <iresearch/index/index_source.hpp>
#include <iresearch/index/iterators.hpp>
#include <iresearch/index/table_filter_iterator.hpp>
#include <iresearch/search/ann/collector.hpp>
#include <iresearch/search/ann/root.hpp>
#include <iresearch/search/ann/shared_floor.hpp>
#include <iresearch/search/count/root.hpp>
#include <iresearch/search/detail/vector_slots.hpp>
#include <iresearch/search/docs/root.hpp>
#include <iresearch/search/explain/explanation.hpp>
#include <iresearch/search/explain/stats.hpp>
#include <iresearch/search/filters/filter.hpp>
#include <iresearch/search/hits/root.hpp>
#include <iresearch/search/scorers/scorer.hpp>
#include <iresearch/search/top/root.hpp>
#include <iresearch/types.hpp>
#include <iresearch/utils/blocking_once.hpp>
#include <iresearch/utils/containers/bitset.hpp>
#include <iresearch/utils/containers/fixed.hpp>
#include <iresearch/utils/memory_arena.hpp>
#include <iresearch/utils/query_memory.hpp>
#include <iresearch/utils/tracked.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <variant>
#include <vector>

#include "connector/full_scanner.h"
#include "connector/offsets_collector.hpp"
#include "connector/scan/col_filter_verify.h"
#include "connector/scan/scan_bind.h"
#include "connector/scan/scan_function.h"
#include "connector/scan/scan_plan.h"
#include "connector/scan/scan_profile.h"

namespace sdb::connector {

struct ScanBindData;

enum class ScanShape : uint8_t {
  TsDict,
  Count,
  TopK,
  Ann,
  ColScan,
  Stream,
};

struct ScanUnit {
  uint32_t seg = 0;
  uint32_t rg_begin = 0;
  uint32_t rg_end = 0;
  uint32_t live = 0;
  bool whole = true;
};

struct UnitRows {
  uint64_t begin = 0;
  uint64_t end = 0;
};

class ScanUnits {
 public:
  struct Range {
    uint32_t next = 0;
    uint32_t end = 0;
  };
  using Slot = std::atomic_uint64_t;

  explicit ScanUnits(irs::MemoryArena& arena)
    : _runs{arena.Account()},
      _run_groups{arena.Account()},
      _live{arena.Account()},
      _slices{arena.Account()},
      _slice_runs{arena.Account()},
      _slots{arena.Account()},
      _run_keys{arena.Account()},
      _arena{arena},
      _left{arena.Account()},
      _heap{arena.Account()},
      _run_next{arena.Account()} {}

  static constexpr uint64_t Pack(Range range) noexcept {
    return uint64_t{range.end} << 32 | range.next;
  }
  static constexpr Range Unpack(uint64_t packed) noexcept {
    return {
      .next = static_cast<uint32_t>(packed),
      .end = static_cast<uint32_t>(packed >> 32),
    };
  }

  void Reserve(size_t segments) { _runs.reserve(segments); }
  void AddSegment(uint32_t seg, const SegmentRowGroups& groups,
                  std::span<const uint32_t> live, bool whole) {
    const auto count = whole          ? 1U
                       : live.empty() ? groups.Count()
                                      : static_cast<uint32_t>(live.size());
    _runs.push_back({
      .seg = seg,
      .first = _size,
      .count = count,
      .whole = whole,
      .live = whole || live.empty() ? nullptr : live.data(),
      .groups = &groups,
    });
    _size += count;
  }
  void KeepLive(irs::TrackedVector<uint32_t> live) noexcept {
    _live.swap(live);
  }
  void Seal(size_t segments, uint32_t workers);
  void Slice();
  void Order(irs::TrackedVector<duckdb::RowGroupOrderKey> keys);

  uint32_t Size() const noexcept { return _size; }
  ScanUnit At(uint32_t run, uint32_t i) const noexcept {
    const auto& span = _runs[run];
    SDB_ASSERT(span.first <= i && i < span.first + span.count);
    return Unit(span, i - span.first);
  }
  uint32_t RunOf(uint32_t i) const noexcept {
    const auto it = absl::c_upper_bound(
      _runs, i, [](uint32_t at, const Run& run) { return at < run.first; });
    return static_cast<uint32_t>(it - _runs.begin() - 1);
  }
  uint32_t RunEnd(uint32_t run) const noexcept {
    return _runs[run].first + _runs[run].count;
  }
  uint64_t GroupsBefore(uint32_t i) const noexcept {
    if (i == _size) {
      return _run_groups.back();
    }
    const auto run = RunOf(i);
    const auto& span = _runs[run];
    return _run_groups[run] + (span.whole ? 0 : i - span.first);
  }
  uint32_t UnitsCovering(uint64_t groups) const noexcept {
    if (groups == 0) {
      return 0;
    }
    if (groups > _run_groups.back()) {
      return _size;
    }
    const auto last = groups - 1;
    const auto run = static_cast<uint32_t>(
      absl::c_upper_bound(_run_groups, last) - _run_groups.begin() - 1);
    const auto& span = _runs[run];
    return span.first + 1 +
           (span.whole ? 0 : static_cast<uint32_t>(last - _run_groups[run]));
  }
  uint32_t Claimed() const noexcept {
    return _slices[std::min<size_t>(_next.load(std::memory_order_relaxed),
                                    _slices.size() - 1)];
  }
  Range SliceOf(uint32_t slice) const noexcept {
    return slice + 1 < _slices.size()
             ? Range{.next = _slices[slice], .end = _slices[slice + 1]}
             : Range{};
  }
  Slot* SlotOf(uint32_t worker) noexcept {
    return worker < _slots.size() ? &_slots[worker].range : nullptr;
  }

  bool Claim(Slot& own, Range& range, uint32_t& run,
             uint32_t& finished) noexcept;
  template<typename KeysOf, typename Unknown, typename Pruned>
  bool ClaimOrdered(Range& range, uint32_t& run,
                    irs::TrackedAllocator<> scratch, KeysOf&& keys_of,
                    Unknown&& unknown, Pruned&& pruned) {
    _order_mutex.Lock();
    for (;;) {
      if (!_heap.empty() && !unknown(_heap.front().key) &&
          pruned(_heap.front().key)) {
        std::erase_if(
          _heap, [&](const OrderEntry& entry) { return !unknown(entry.key); });
        absl::c_make_heap(_heap, std::greater{});
      }
      if (_heap.empty()) {
        _order_mutex.Unlock();
        return false;
      }
      absl::c_pop_heap(_heap, std::greater{});
      const auto popped = _heap.back().run;
      _heap.pop_back();
      const auto& span = _runs[popped];
      auto& order = *_orders[popped];
      auto& next = _run_next[popped];
      if (next == kUnsorted) {
        _order_mutex.Unlock();
        irs::TrackedVector<ScanUnit> units(span.count, scratch);
        for (uint32_t i = 0; i != span.count; ++i) {
          units[i] = Unit(span, i);
        }
        order.keys.resize(span.count);
        keys_of(_run_keys[popped], std::span<const ScanUnit>{units},
                std::span<duckdb::RowGroupOrderKey>{order.keys});
        SortRun(units, order);
        _order_mutex.Lock();
        next = 0;
        Push(popped, order.keys.front());
        continue;
      }
      const auto unit = span.first + order.offsets[next];
      range = {unit, unit + 1};
      run = popped;
      if (++next < span.count) {
        Push(popped, order.keys[next]);
      }
      _order_mutex.Unlock();
      return true;
    }
  }
  bool Finish(const ScanUnit& unit) noexcept {
    return unit.whole ||
           _left[unit.seg].fetch_sub(1, std::memory_order_acq_rel) == 1;
  }
  void Finished(uint32_t count) noexcept {
    if (count != 0) {
      _done.fetch_add(count, std::memory_order_acq_rel);
    }
  }
  bool Done() const noexcept {
    return _done.load(std::memory_order_acquire) == Size();
  }
  double Progress() const noexcept;

 private:
  struct ABSL_CACHELINE_ALIGNED SlotCell {
    Slot range{0};
  };
  struct Run {
    uint32_t seg = 0;
    uint32_t first = 0;
    uint32_t count = 0;
    bool whole = false;
    const uint32_t* live = nullptr;
    const SegmentRowGroups* groups = nullptr;
  };
  struct RunOrder {
    explicit RunOrder(irs::TrackedAllocator<> account) : budget{account} {}

    irs::LocalBudget budget;
    irs::TrackedVector<uint32_t> offsets{irs::TrackedAllocator<>{budget}};
    irs::TrackedVector<duckdb::RowGroupOrderKey> keys{
      irs::TrackedAllocator<>{budget}};
  };
  struct OrderEntry {
    duckdb::RowGroupOrderKey key;
    uint32_t run = 0;

    auto operator<=>(const OrderEntry&) const = default;
  };
  static constexpr uint32_t kUnsorted = std::numeric_limits<uint32_t>::max();

  static ScanUnit Unit(const Run& run, uint32_t offset) noexcept {
    if (run.whole) {
      const auto count = run.groups->Count();
      return {
        .seg = run.seg,
        .rg_begin = 0,
        .rg_end = count,
        .live = count,
        .whole = true,
      };
    }
    const auto rg = run.live ? run.live[offset] : offset;
    return {
      .seg = run.seg,
      .rg_begin = rg,
      .rg_end = rg + 1,
      .live = 1,
      .whole = false,
    };
  }
  bool Steal(Slot& own, uint32_t& run) noexcept;
  static void SortRun(std::span<const ScanUnit> units, RunOrder& order);
  void Push(uint32_t run, const duckdb::RowGroupOrderKey& key)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_order_mutex) {
    _heap.push_back({key, run});
    absl::c_push_heap(_heap, std::greater{});
  }

  irs::TrackedVector<Run> _runs;
  irs::TrackedVector<uint64_t> _run_groups;
  irs::TrackedVector<uint32_t> _live;
  uint32_t _size = 0;
  irs::TrackedVector<uint32_t> _slices;
  irs::TrackedVector<uint32_t> _slice_runs;
  irs::TrackedVector<SlotCell> _slots;
  irs::TrackedVector<duckdb::RowGroupOrderKey> _run_keys;
  irs::MemoryArena& _arena;
  std::span<RunOrder*> _orders;
  irs::TrackedVector<std::atomic_uint32_t> _left;
  absl::Mutex _order_mutex;
  irs::TrackedVector<OrderEntry> _heap ABSL_GUARDED_BY(_order_mutex);
  irs::TrackedVector<uint32_t> _run_next ABSL_GUARDED_BY(_order_mutex);
  uint32_t _workers = 1;
  ABSL_CACHELINE_ALIGNED std::atomic_uint32_t _next{0};
  ABSL_CACHELINE_ALIGNED std::atomic_uint32_t _done{0};
};

struct ScanOrderBound {
  uint64_t version = 0;
  bool valid = false;
  duckdb::RowGroupOrderKey key;
};

struct TsDictField {
  irs::field_id field_id = irs::field_limits::invalid();
  irs::DictLayout layout = irs::DictLayout::String;
  bool nulls = false;
  TsDictTermUses term_uses = TsDictTermUses::None;
  const irs::Filter* having_filter = nullptr;
  TsDictColumns slots;
  std::vector<duckdb::idx_t> foreign_slots;
};

struct OffsetsOutput {
  duckdb::idx_t slot;
  irs::field_id field;
  size_t limit;
};

enum class FetchedCopy : uint8_t {
  Skip,
  Null,
  Copy,
};

struct ScanSegment {
  SegmentRowGroups groups;
  uint64_t first_row = 0;
  irs::BlockingOnce prepare;
  bool skips = false;
  bool split = false;
};

class ScanBarrier {
 public:
  void Reset(uint32_t total) noexcept {
    _total = total;
    _arrived.store(0, std::memory_order_relaxed);
  }

  bool Arrive() noexcept {
    return _arrived.fetch_add(1, std::memory_order_acq_rel) + 1 == _total;
  }

  bool Released() const noexcept {
    return _state.load(std::memory_order_acquire) != State::Open;
  }

  bool Failed() const noexcept {
    return _state.load(std::memory_order_acquire) == State::Failed;
  }

  void Release(duckdb::TableFunctionInput& input);

  void Abandon() noexcept;

  bool Park(duckdb::TableFunctionInput& input);

  void Wait() const;

 private:
  enum class State : uint32_t {
    Open,
    Released,
    Failed,
  };

  bool Finish(State state) noexcept;

  std::atomic_uint32_t _arrived{0};
  uint32_t _total = 0;
  std::atomic<State> _state{State::Open};
};

struct FetchedHits {
  duckdb::DataChunk chunk;
  std::optional<duckdb::Vector> pk;
};

struct WorkerMemory {
  explicit WorkerMemory(irs::TrackedAllocator<> account)
    : budget{account}, queries{budget} {}

  irs::LocalBudget budget;
  irs::QueryMemory queries;
};

struct ScanGlobalState final : public duckdb::GlobalTableFunctionState {
  explicit ScanGlobalState(duckdb::ClientContext& context);

  irs::TrackedAllocator<> Account() const noexcept {
    return irs::TrackedAllocator<>{shared_budget};
  }

  mutable irs::LocalBudget shared_budget;
  irs::MemoryArena arena{shared_budget};
  std::vector<std::optional<WorkerMemory>> worker_memories;
  const ScanBindData* scan = nullptr;
  duckdb::ClientContext* client_context = nullptr;
  std::span<const irs::SegmentView> reader;
  search::ReadView view;
  size_t total_segments = 0;
  bool remote = false;
  const VectorScorerOptions* vector_scorer = nullptr;
  std::optional<size_t> top_k;
  size_t top_offset = 0;
  bool empty_answer = false;
  std::optional<VectorScorerOptions> owned_vector_scorer;
  duckdb::ScanSamplingInfo sampling;
  duckdb::optional_idx sample_seed;

  std::vector<duckdb::idx_t> projected_columns;
  std::vector<duckdb::LogicalType> projected_types;
  std::vector<duckdb::ColumnIndex> projected_column_indexes;
  duckdb::vector<duckdb::idx_t> output_projection_ids;
  std::vector<bool> in_output;
  std::vector<duckdb::idx_t> bind_slots;
  std::vector<OffsetsOutput> offsets_outputs;
  std::vector<TsDictField> ts_dict_fields;
  std::vector<FetchedCopy> fetched_copy;
  duckdb::idx_t score_output_idx = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t explain_output_idx = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t tableoid_output_idx = duckdb::DConstants::INVALID_INDEX;
  int64_t tableoid_value = 0;
  duckdb::idx_t generated_pk_output_idx = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t doc_address_output_idx = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t file_index_output_idx = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t row_number_output_idx = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t empty_output_idx = duckdb::DConstants::INVALID_INDEX;
  bool has_real_column = false;
  bool has_output_column = false;

  bool ScanScore() const noexcept {
    return score_output_idx != duckdb::DConstants::INVALID_INDEX;
  }

  bool ScanExplain() const noexcept {
    return explain_output_idx != duckdb::DConstants::INVALID_INDEX;
  }

  std::vector<irs::ColumnstoreProjection> cs_projections;
  std::vector<duckdb::idx_t> lookup_projected_columns;
  bool needs_lookup = false;

  const duckdb::TableFilterSet* pushed_filters = nullptr;
  bool has_lookup_filter = false;
  struct ColFilter {
    irs::field_id field;
    const duckdb::TableFilter* filter;
    bool is_score = false;
    bool is_dynamic = false;
    bool optional = false;
    bool row_gather = false;
    irs::NullCheckKind null_check = irs::NullCheckKind::None;
    duckdb::LogicalType type;
    duckdb::unique_ptr<duckdb::TableFilter> not_null;
    std::vector<std::string_view> extract_path;
    std::vector<irs::field_id> row_fields;
    std::vector<duckdb::LogicalType> row_types;
    std::span<const std::shared_ptr<const irs::Filter>> row_leaves;
  };
  std::vector<ColFilter> col_filters;
  std::vector<ColFilter> dual_filters;
  std::vector<duckdb::unique_ptr<duckdb::TableFilter>> emit_score_filters;
  std::vector<duckdb::unique_ptr<duckdb::TableFilter>> dynamic_filters;
  std::vector<duckdb::unique_ptr<duckdb::TableFilter>> deferred_filters;
  std::vector<DeferredCheck> deferred_checks;
  duckdb::shared_ptr<duckdb::DynamicFilterData> score_dynamic_filter;
  duckdb::shared_ptr<duckdb::DynamicFilterData> order_dynamic_filter;
  float score_static_floor = std::numeric_limits<float>::lowest();
  const irs::Scorer* prune_scorer = nullptr;

  const irs::Filter* filter = nullptr;
  irs::Filter::ptr owned_filter;
  std::shared_ptr<const irs::Filter> owned_where;
  std::shared_ptr<const irs::Filter> owned_index_only;
  std::vector<std::shared_ptr<irs::Scorer>> owned_where_scorers;
  std::unique_ptr<irs::Scorer> scorer_obj;
  bool needs_terms = false;
  irs::TrackedVector<irs::QueryBuilder::ptr> queries{Account()};
  std::optional<irs::StatsArena> stats_arena;
  std::optional<irs::PreparedCollector> collector;
  irs::explain::StatsIndex explain_stats{shared_budget};
  const irs::Scorer* stats_scorer = nullptr;
  uint32_t collect_threads = 1;
  std::atomic_uint32_t thread_slots{0};

  bool stats_stage = false;
  uint32_t head_prefetch_min = 0;
  std::atomic_uint32_t prepare_next{0};
  ScanBarrier stats_barrier;

  ScanShape shape = ScanShape::Stream;
  bool splittable = true;
  uint32_t workers = 1;
  uint64_t rg_size = 0;
  uint64_t fold_rgs = 0;
  std::vector<irs::field_id> ahead_fields;
  std::vector<irs::field_id> ahead_projections;
  bool ahead_projected = false;
  uint64_t ahead_bytes = 0;
  uint32_t ahead_rgs = 0;
  std::atomic_uint32_t worker_count{0};

  irs::TrackedVector<uint32_t> segment_order{Account()};
  irs::TrackedVector<ScanSegment> segments{Account()};
  ScanUnits units{arena};
  bool ordered = false;
  ABSL_CACHELINE_ALIGNED std::atomic_uint32_t ahead_unit{0};
  ABSL_CACHELINE_ALIGNED std::atomic_uint64_t counted{0};
  duckdb::LogicalType order_type;
  bool order_strict = false;

  bool Ordered() const noexcept { return ordered; }

  struct TsDictCounts {
    uint64_t* slots = nullptr;
    uint32_t terms = 0;

    std::atomic_ref<uint64_t> Term(uint32_t i) const noexcept {
      return std::atomic_ref{slots[i]};
    }
    std::atomic_ref<uint64_t> Nulls() const noexcept {
      return std::atomic_ref{slots[terms]};
    }
  };

  irs::TrackedVector<uint64_t> ts_dict_slots{Account()};
  irs::TrackedVector<TsDictCounts> ts_dict_field_counts{Account()};
  irs::TrackedVector<std::span<TsDictCounts>> ts_dict_counts{Account()};

  struct TopKState {
    explicit TopKState(irs::MemoryArena& scan_arena)
      : hits{scan_arena.Account()},
        accepted{scan_arena.Account()},
        answer{scan_arena.Account()},
        fetch_units{scan_arena.Account()},
        arena{scan_arena} {}

    std::atomic<irs::score_t> global_kth_score{
      std::numeric_limits<irs::score_t>::lowest()};
    uint32_t pool = 0;
    irs::TrackedVector<irs::ScoreDoc> hits;
    irs::TrackedVector<std::atomic_uint32_t> accepted;
    std::atomic_uint32_t claimers{0};
    std::atomic_uint32_t published{0};
    std::atomic_bool merge_taken{false};

    struct FetchUnit {
      uint32_t seg;
      uint32_t first;
      uint32_t count;
    };
    irs::TrackedVector<irs::ScoreDoc> answer;
    std::span<const irs::ScoreDoc> ranked;
    uint32_t verify_first = std::numeric_limits<uint32_t>::max();
    irs::TrackedVector<FetchUnit> fetch_units;
    std::atomic_uint32_t next_fetch_unit{0};
    irs::MemoryArena& arena;
    irs::containers::Fixed<FetchedHits> fetched;
    duckdb::idx_t offset = 0;
    duckdb::idx_t limit = 0;
  };
  TopKState topk{arena};

  struct AnnState {
    explicit AnnState(irs::TrackedAllocator<> account)
      : budget{account},
        best{irs::TrackedAllocator<>{budget}},
        rescored{irs::TrackedAllocator<>{budget}} {}

    bool rescore = false;
    std::optional<irs::ann::SharedFloor> floor;
    ABSL_CACHELINE_ALIGNED std::atomic<irs::score_t> rescore_bar{
      std::numeric_limits<irs::score_t>::lowest()};
    ABSL_CACHELINE_ALIGNED absl::Mutex best_mutex;
    irs::LocalBudget budget ABSL_GUARDED_BY(best_mutex);
    irs::TrackedVector<irs::ScoreDoc> best ABSL_GUARDED_BY(best_mutex);
    irs::TrackedVector<irs::ScoreDoc> rescored ABSL_GUARDED_BY(best_mutex);
  };
  AnnState ann{Account()};

  std::unique_ptr<ScanProfile> profile;

  duckdb::idx_t MaxThreads() const final { return workers; }

  const ScanBindData& Bind() const noexcept { return *scan; }
  std::shared_ptr<const irs::Filter> ClaimedWhere() const {
    return scan->plan_cache.deferred ? owned_where : scan->search.filter;
  }
  std::shared_ptr<const irs::Filter> ClaimedIndexOnly() const {
    return scan->plan_cache.deferred ? owned_index_only
                                     : scan->search.index_only;
  }
  UnitRows RowsOf(const ScanUnit& unit) const noexcept;
  irs::DocRange RangeOf(const ScanUnit& unit) const noexcept;
  irs::doc_id_t UnitSpan(const ScanUnit& unit) const noexcept;
};

struct RowGroupCheck {
  const irs::ColumnReader* reader;
  const duckdb::ExpressionFilter* filter;
  duckdb::TableFilterState* state;
  irs::BlockWindow window;
};

struct RowGroupChecks {
  std::vector<RowGroupCheck> columns;
  std::vector<MultiColumnCheck> multi;

  void Clear() noexcept {
    columns.clear();
    multi.clear();
  }
  bool Empty() const noexcept { return columns.empty() && multi.empty(); }
};

struct ScanLocalState : public duckdb::LocalTableFunctionState {
  explicit ScanLocalState(WorkerMemory& memory)
    : budget{irs::TrackedAllocator<>{memory.budget}},
      query_memory{memory.queries},
      plan_memory{budget},
      filter_states{budget} {}

  irs::TrackedAllocator<> Account() noexcept {
    return irs::TrackedAllocator<>{budget};
  }

  irs::LocalBudget budget;
  irs::QueryMemory& query_memory;
  irs::PlanMemory plan_memory;
  duckdb::DataChunk scan_chunk;
  uint32_t worker = std::numeric_limits<uint32_t>::max();
  uint32_t thread_slot = std::numeric_limits<uint32_t>::max();
  irs::ColFilterStateCache filter_states;
  uint32_t classified_seg = std::numeric_limits<uint32_t>::max();
  irs::ColFilterClassification seg_cls;
  irs::ColFilterClassification column_form_cls;
  uint32_t checked_seg = std::numeric_limits<uint32_t>::max();
  RowGroupChecks rg_checks;
  ScanUnits::Range claimed;
  uint32_t claimed_run = 0;
  ScanUnits::Slot* slot = nullptr;
  ScanUnits::Slot private_slot{0};
  uint32_t finished = 0;
  ScanOrderBound order_bound;
  bool has_unit = false;
  ScanUnit unit;
  bool units_exhausted = false;
  uint64_t rg_units = 0;
  uint64_t produced_rows = 0;
  duckdb::RandomEngine sample_random{-1};
  bool sample_seeded = false;
  uint64_t ahead_check = std::numeric_limits<uint64_t>::max();
  uint32_t ahead_seg = std::numeric_limits<uint32_t>::max();
  uint32_t ahead_from = 0;
  uint32_t ahead_rg = 0;
  uint32_t projected_rg = 0;
  uint64_t ahead_rgs = 0;
  uint64_t ahead_produced = 0;
  uint64_t projected_until = std::numeric_limits<uint64_t>::max();
  uint64_t projected_rgs = 0;
  irs::ColFilterClassification ahead_cls;
  RowGroupChecks ahead_checks;
  RowGroupChecks declare_checks;
  irs::TrackedVector<uint32_t> ahead_live{Account()};
  irs::TrackedVector<duckdb::FileRange> ahead_extents{Account()};

  void Classify(ScanGlobalState& g, uint32_t seg);

  virtual void ReleasePlans() {}
};

duckdb::RandomEngine& SampleRandom(const ScanGlobalState& g, ScanLocalState& l);

struct FetchLocalState {
  explicit FetchLocalState(irs::LocalBudget& budget) : fetch_budget{budget} {}

  irs::LocalBudget& fetch_budget;
  irs::TrackedUniquePtr<irs::HitBatcher> hit_batcher;
  OffsetsState offsets{fetch_budget};
  irs::TrackedVector<highlight::HitRange> offsets_doc_scratch{
    irs::TrackedAllocator<>{fetch_budget}};
  uint32_t offsets_prepped_seg = std::numeric_limits<uint32_t>::max();
  irs::TrackedUniquePtr<irs::explain::Explainer> explainer;
  irs::MemoryArena explain_arena{fetch_budget};
  uint32_t explain_seg = std::numeric_limits<uint32_t>::max();
  std::shared_ptr<irs::IndexSource> index_source;
  duckdb::Vector* pk_column = nullptr;

  void EnsureHitBatcher(const ScanGlobalState& g);
  void BindOffsets(const ScanGlobalState& g);
};

struct CountLocalState final : public ScanLocalState {
  using ScanLocalState::ScanLocalState;

  uint64_t local_count = 0;
  uint64_t to_emit = 0;
  ColFilterVerify col_verify;
  irs::count::Root::ptr root = nullptr;
  uint32_t root_seg = std::numeric_limits<uint32_t>::max();
  irs::doc_id_t root_end = 0;
};

struct ColScanLocalState final : public ScanLocalState {
  using ScanLocalState::ScanLocalState;

  uint64_t doc_cursor = 0;
  uint64_t doc_end = 0;
  FullScanner* scanner = nullptr;
  irs::GenericDocsMask mask = irs::MakeGenericDocsMask(nullptr);
  bool has_mask = false;
  std::optional<FullScanner> scanner_slot;
  size_t scanner_seg = 0;
  duckdb::buffer_ptr<duckdb::SelectionData> live_sel_data;
  duckdb::SelectionVector live_sel;
};

struct StreamLocalState final : public ScanLocalState, FetchLocalState {
  explicit StreamLocalState(WorkerMemory& memory)
    : ScanLocalState{memory}, FetchLocalState{budget} {}

  std::variant<irs::docs::Root*, irs::hits::Root*> root;
  bool scored = false;
  irs::MemoryArena fetcher_arena{budget};
  irs::ColumnArgsFetcher score_fetcher{fetcher_arena};
  uint64_t next_row = 0;
  uint64_t stop_row = 0;
  bool unit_done = true;
  bool started = false;
  uint64_t sample_vector = std::numeric_limits<uint64_t>::max();
  bool sample_keeps = false;

  void ReleasePlans() final {
    root = {};
    score_fetcher.Clear();
    plan_memory.Rewind();
  }
};

struct RankedLocalState : public ScanLocalState, FetchLocalState {
  explicit RankedLocalState(WorkerMemory& memory)
    : ScanLocalState{memory}, FetchLocalState{budget} {}

  irs::MemoryArena fetcher_arena{budget};
  irs::ColumnArgsFetcher score_fetcher{fetcher_arena};
  ColFilterVerify col_verify;
  bool claimed = false;
  bool published = false;
  bool emitter = false;
  duckdb::idx_t emitted = 0;
  duckdb::DataChunk fetch_tmp;
  std::unique_ptr<duckdb::DataChunk> answer_chunk;
  irs::TrackedVector<uint32_t> answer_order{Account()};
  duckdb::SelectionVector emit_sel;
  duckdb::buffer_ptr<duckdb::SelectionData> emit_sel_data;
};

struct TopKLocalState final : public RankedLocalState {
  using RankedLocalState::RankedLocalState;

  std::span<irs::ScoreDoc> hit_slice;
  std::optional<irs::LoserScoreCollector> collector;
  irs::top::Root::ptr root = nullptr;
  uint32_t root_seg = std::numeric_limits<uint32_t>::max();
  irs::doc_id_t root_end = 0;

  void ReleasePlans() final {
    root = nullptr;
    score_fetcher.Clear();
    plan_memory.Rewind();
  }
};

struct AnnLocalState final : public RankedLocalState {
  using RankedLocalState::RankedLocalState;

  std::optional<irs::ann::SharedFloor> segment_floor;
  std::optional<irs::ann::Collector> collector;
  irs::ann::Root::ptr root = nullptr;
  uint32_t pool_seg = std::numeric_limits<uint32_t>::max();
  irs::TrackedVector<irs::ScoreDoc> pending{Account()};
  irs::TrackedVector<irs::ScoreDoc> rescored{Account()};
  irs::TrackedVector<std::unique_ptr<irs::detail::RawVectorReader>> rescorers{
    Account()};
  irs::TrackedVector<irs::doc_id_t> rescore_docs{Account()};
  irs::TrackedVector<irs::score_t> rescore_scores{Account()};
  ColFilterVerify column_verify;
  irs::ColFilterClassification dual_cls;
  std::vector<irs::ColFilterSpec> column_specs;

  void ReleasePlans() final {
    root = nullptr;
    score_fetcher.Clear();
    plan_memory.Rewind();
  }
};

struct TsDictLocalState;

const irs::QueryBuilder& EnsureSegmentQuery(ScanGlobalState& g,
                                            ScanLocalState* l,
                                            uint32_t seg_idx);
bool RunPrepareStage(duckdb::TableFunctionInput& input, ScanGlobalState& g,
                     ScanLocalState& l);

void BuildClaimPlan(ScanGlobalState& g, duckdb::ClientContext& context);
bool ClaimUnit(ScanGlobalState& g, ScanLocalState& l);
bool NextLiveUnit(ScanGlobalState& g, ScanLocalState& l);
bool FinishUnit(ScanGlobalState& g, ScanLocalState& l);
void BuildRowGroupChecks(const ScanGlobalState& g,
                         const irs::SegmentView& col_reader,
                         std::span<const irs::ColFilterSpec> active,
                         duckdb::ClientContext& context,
                         irs::ColFilterStateCache& states,
                         RowGroupChecks& checks);
void BuildMultiColumnChecks(const ScanGlobalState& g,
                            const irs::SegmentView& col_reader,
                            std::vector<MultiColumnCheck>& checks);
bool RowGroupLive(duckdb::ClientContext& context, RowGroupChecks& checks,
                  uint64_t begin, uint64_t end);
void PlanReadAhead(ScanGlobalState& g, duckdb::ClientContext& context);
void StartReadAhead(ScanGlobalState& g, ScanLocalState& l);
void MoveReadAhead(ScanGlobalState& g, ScanLocalState& l, uint64_t row);
void DeclareProjected(const ScanGlobalState& g, ScanLocalState& l,
                      uint64_t row);

void ClassifySegmentColFilters(
  const irs::SegmentView& seg, ScanGlobalState& g,
  std::span<const ScanGlobalState::ColFilter> filters,
  irs::ColFilterStateCache& states, irs::ColFilterClassification& out,
  bool prepare_leaves);

bool UsesColumnForms(const ScanGlobalState& g, const irs::SegmentView& seg);

irs::detail::TableFilter* BeginVerify(ColFilterVerify& verify,
                                      const irs::SegmentView& seg,
                                      ScanGlobalState& g, ScanLocalState& l);

irs::detail::TableFilter* BeginColumnVerify(const irs::SegmentView& seg,
                                            ScanGlobalState& g,
                                            AnnLocalState& l);

ScanChecks ColumnChecks(const ScanGlobalState& g);

void WriteVirtualColumns(ScanGlobalState& g, duckdb::idx_t num_rows,
                         duckdb::Vector* scores, duckdb::DataChunk& output);
void WriteRowPositions(const ScanGlobalState& g, uint32_t seg,
                       std::span<const irs::doc_id_t> docs,
                       duckdb::DataChunk& output);
void WriteRowPositions(const ScanGlobalState& g, uint32_t seg,
                       irs::doc_id_t first, const duckdb::SelectionVector* sel,
                       duckdb::idx_t count, duckdb::DataChunk& output);
void WriteChunkOffsets(FetchLocalState& f, const ScanGlobalState& g,
                       uint32_t seg, std::span<const irs::doc_id_t> docs,
                       duckdb::DataChunk& output);
void BuildOffsetsOutputs(ScanGlobalState& g);
void BuildFetchedCopy(ScanGlobalState& g);
duckdb::idx_t EmitReadyBatch(duckdb::ClientContext& ctx, ScanGlobalState& g,
                             FetchLocalState& f, duckdb::DataChunk& output);
duckdb::idx_t FinalizeBatch(duckdb::ClientContext& ctx, ScanGlobalState& g,
                            FetchLocalState& f, duckdb::DataChunk& output,
                            duckdb::idx_t collected);
void AppendHits(duckdb::ClientContext& ctx, ScanGlobalState& g,
                FetchLocalState& l, duckdb::DataChunk& tmp, uint32_t seg,
                std::span<const irs::ScoreDoc> hits, bool rebind,
                duckdb::DataChunk& chunk, std::optional<duckdb::Vector>& pk,
                duckdb::idx_t& appended);
void EnsureIndexSource(duckdb::ClientContext& ctx, const ScanGlobalState& g,
                       FetchLocalState& f);
inline ScoreEmit ScoreEmitOf(const ScanGlobalState& g) noexcept {
  return g.vector_scorer ? g.vector_scorer->score_emit : ScoreEmit::Identity;
}

void RunCountScan(duckdb::TableFunctionInput& input, ScanGlobalState& g,
                  CountLocalState& l, duckdb::DataChunk& output);

void RunColScan(duckdb::ClientContext& ctx, duckdb::TableFunctionInput& input,
                ScanGlobalState& g, ColScanLocalState& l,
                duckdb::DataChunk& output);
void RunStreamScan(duckdb::ClientContext& ctx,
                   duckdb::TableFunctionInput& input, ScanGlobalState& g,
                   StreamLocalState& l, duckdb::DataChunk& output);

struct BetterScore {
  bool operator()(const irs::ScoreDoc& l,
                  const irs::ScoreDoc& r) const noexcept {
    if (l.score != r.score) {
      return l.score > r.score;
    }
    return std::pair{l.segment_idx, l.doc} < std::pair{r.segment_idx, r.doc};
  }
};

void SortByAddress(std::span<irs::ScoreDoc> hits);
irs::TrackedVector<ScanGlobalState::TopKState::FetchUnit> FetchUnitsOf(
  const ScanGlobalState& g, std::span<const irs::ScoreDoc> hits,
  irs::TrackedAllocator<> alloc);
void PrefetchColumns(
  const ScanGlobalState& g, FetchLocalState& l,
  std::span<const irs::ScoreDoc> hits,
  std::span<const ScanGlobalState::TopKState::FetchUnit> units);
void PlanFetch(ScanGlobalState& g, FetchLocalState& l);
void FetchHits(duckdb::ClientContext& ctx, ScanGlobalState& g,
               FetchLocalState& l, duckdb::DataChunk& tmp, uint32_t seg,
               std::span<const irs::ScoreDoc> hits, bool rebind,
               FetchedHits& out);
void MaterializeHits(duckdb::ClientContext& ctx, const ScanGlobalState& g,
                     RankedLocalState& l, const duckdb::DataChunk& fetched,
                     duckdb::Vector& pk, std::span<const irs::ScoreDoc> hits,
                     duckdb::DataChunk& batch,
                     irs::TrackedVector<irs::ScoreDoc>& row_hits);
void VerifyMore(duckdb::ClientContext& ctx, ScanGlobalState& g,
                RankedLocalState& l,
                irs::TrackedVector<irs::ScoreDoc>& row_hits);
void CollectRanked(ScanGlobalState& g, RankedLocalState& l,
                   absl::FunctionRef<void()> collect,
                   absl::FunctionRef<void()> publish);
void RunAnswerStages(duckdb::ClientContext& ctx, ScanGlobalState& g,
                     RankedLocalState& l, duckdb::DataChunk& output,
                     absl::FunctionRef<void()> merge);

void RunTopKScan(duckdb::ClientContext& ctx, duckdb::TableFunctionInput& input,
                 ScanGlobalState& g, TopKLocalState& l,
                 duckdb::DataChunk& output);
void InitTopKGlobal(ScanGlobalState& g, duckdb::ClientContext& context);
void InitTopKLocal(ScanGlobalState& g, TopKLocalState& l);
void RunAnnScan(duckdb::ClientContext& ctx, duckdb::TableFunctionInput& input,
                ScanGlobalState& g, AnnLocalState& l,
                duckdb::DataChunk& output);
void InitAnnGlobal(ScanGlobalState& g, duckdb::ClientContext& context);
void InitAnnLocal(ScanGlobalState& g, AnnLocalState& l);

void BuildTsDictCounts(ScanGlobalState& g);
void BuildTsDictFields(ScanGlobalState& g);

duckdb::unique_ptr<duckdb::LocalTableFunctionState> MakeTsDictLocal(
  const ScanGlobalState& g, WorkerMemory& memory);
void RunTsDictScan(duckdb::ClientContext& ctx, ScanGlobalState& g,
                   duckdb::LocalTableFunctionState& l,
                   duckdb::DataChunk& output);

}  // namespace sdb::connector
