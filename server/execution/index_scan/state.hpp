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

#include <absl/cleanup/cleanup.h>
#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <atomic>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <queue>
#include <span>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/formats/column/codecs/dictionary_block.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/column_extract.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/search/ann/collector.hpp"
#include "iresearch/search/ann/maxsim.hpp"
#include "iresearch/search/ann/root.hpp"
#include "iresearch/search/ann/shared_floor.hpp"
#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/count/root.hpp"
#include "iresearch/search/explain/explanation.hpp"
#include "iresearch/search/explain/stats.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/match/vector_slots.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/search/top/root.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/containers/bitset.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/sort/top_k.hpp"
#include "iresearch/utils/sync/blocking_once.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/execution/index_scan/col_filter_verify.hpp"
#include "server/execution/index_scan/frequent_values.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/execution/index_scan/hit_batcher.hpp"
#include "server/execution/index_scan/offsets_collector.hpp"
#include "server/execution/index_scan/plan.hpp"
#include "server/execution/index_scan/profile.hpp"
#include "server/execution/index_scan/source/index_source.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"
#include "server/execution/scan/row_group_reorderer.hpp"
#include "server/execution/scan/state.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/state.hpp"
#include "server/planner/filter/table_filter.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"
#include "server/storage/full_scanner.hpp"

namespace irs {

class GroupCounts;
class HashRunWriter;
class WinnerReader;

}  // namespace irs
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

constexpr bool EmitsUnits(ScanShape shape) noexcept {
  return shape == ScanShape::ColScan || shape == ScanShape::Stream;
}

struct UnitRows {
  uint64_t begin = 0;
  uint64_t end = 0;
};

struct ScanUnit {
  uint32_t seg = 0;
  uint32_t rg_begin = 0;
  uint32_t rg_end = 0;
  uint32_t live = 0;
  bool whole = true;
  UnitRows rows;
};

class ScanUnits {
 public:
  struct Range {
    uint32_t next = 0;
    uint32_t end = 0;
  };
  using Slot = std::atomic_uint64_t;

  static constexpr uint64_t Pack(Range range) noexcept {
    return uint64_t{range.end} << 32 | range.next;
  }
  static constexpr Range Unpack(uint64_t packed) noexcept {
    return {
      .next = static_cast<uint32_t>(packed),
      .end = static_cast<uint32_t>(packed >> 32),
    };
  }

  void Reserve(size_t runs) { _runs.reserve(runs); }
  bool Add(uint32_t seg, const SegmentRowGroups& groups, UnitRows rows,
           std::span<const uint32_t> live, bool whole, uint64_t rows_before);
  void KeepLive(std::vector<uint32_t> live) noexcept {
    _live = std::move(live);
  }
  void Seal(size_t segments, uint32_t workers);
  void Slice();
  void Order(std::vector<duckdb::RowGroupOrderKey> keys);
  template<typename KeysOf>
  void OrderFewRuns(KeysOf&& keys_of) {
    constexpr uint32_t kFewUnits = 32;
    if (_size > kFewUnits) {
      return;
    }
    for (const auto& run : _sorted_runs) {
      _orders[run.index].sorted.Call([&] { SortRun(run, keys_of); });
    }
  }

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
  uint64_t FirstRow(uint32_t run) const noexcept {
    return _runs[run].rows.begin;
  }
  uint64_t RowsBefore(uint32_t run) const noexcept {
    return _runs[run].rows_before;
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
    const auto next = _next.load(std::memory_order_relaxed);
    return _slices.empty()
             ? std::min(next, _size)
             : _slices[std::min<size_t>(next, _slices.size() - 1)];
  }
  Range SliceOf(uint32_t slice) const noexcept {
    return slice + 1 < _slices.size()
             ? Range{.next = _slices[slice], .end = _slices[slice + 1]}
             : Range{};
  }
  Slot* SlotOf(uint32_t worker) const noexcept {
    return _slots && worker < _workers ? &_slots[worker].range : nullptr;
  }

  bool Claim(Slot& own, Range& range, uint32_t& run,
             uint32_t& finished) noexcept;
  bool ClaimNext(Range& range, uint32_t& run) noexcept {
    const auto unit = _next.fetch_add(1, std::memory_order_relaxed);
    if (unit >= _size) {
      return false;
    }
    while (RunEnd(run) <= unit) {
      ++run;
    }
    range = {unit, unit + 1};
    return true;
  }
  struct OrderEntry {
    duckdb::RowGroupOrderKey key;
    uint32_t index = 0;

    auto operator<=>(const OrderEntry&) const = default;
  };
  struct OrderCursor {
    std::priority_queue<OrderEntry, std::vector<OrderEntry>, std::greater<>>
      runs;
    size_t next_run = 0;
  };
  template<typename KeysOf, typename Pruned>
  bool ClaimOrdered(OrderCursor& cursor, Range& range, uint32_t& run,
                    KeysOf&& keys_of, Pruned&& pruned) {
    auto& [runs, next_run] = cursor;
    std::vector<OrderEntry> busy;
    const auto return_busy = [&] {
      for (const auto& entry : busy) {
        runs.push(entry);
      }
      busy.clear();
    };
    while (true) {
      while (next_run != _sorted_runs.size() &&
             (runs.empty() || _sorted_runs[next_run] < runs.top())) {
        runs.push(_sorted_runs[next_run++]);
      }
      if (runs.empty()) {
        if (busy.empty()) {
          return false;
        }
        _orders[busy[0].index].sorted.Call([&] { SortRun(busy[0], keys_of); });
        return_busy();
      }
      const auto best = runs.top();
      runs.pop();
      if (pruned(best.key)) {
        continue;
      }
      auto& order = _orders[best.index];
      if (order.sorted.Done()) {
        if (TakeUnit(best, cursor, range)) {
          return_busy();
          run = best.index;
          return true;
        }
        continue;
      }
      if (!order.sorted.TryCall([&] { SortRun(best, keys_of); })) {
        busy.push_back(best);
        continue;
      }
      runs.push({order.units.front().key, best.index});
      return_busy();
    }
  }
  uint32_t Left(uint32_t seg) const noexcept {
    return _left[seg].load(std::memory_order_relaxed);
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
    uint32_t first_rg = 0;
    bool whole = false;
    const uint32_t* live = nullptr;
    const SegmentRowGroups* groups = nullptr;
    UnitRows rows;
    uint64_t rows_before = 0;
  };
  struct ABSL_CACHELINE_ALIGNED RunOrder {
    irs::BlockingOnce sorted;
    std::atomic_uint32_t next{0};
    std::vector<OrderEntry> units;
  };

  static ScanUnit Unit(const Run& run, uint32_t offset) noexcept {
    if (run.whole) {
      const auto count = run.groups->Count();
      return {
        .seg = run.seg,
        .rg_begin = 0,
        .rg_end = count,
        .live = count,
        .whole = true,
        .rows = run.rows,
      };
    }
    const auto rg = run.live ? run.live[offset] : run.first_rg + offset;
    const auto first = run.groups->Begin(rg);
    return {
      .seg = run.seg,
      .rg_begin = rg,
      .rg_end = rg + 1,
      .live = run.rows.begin <= first ? 1U : 0U,
      .whole = false,
      .rows = {.begin = std::max(run.rows.begin, first),
               .end = std::min(run.rows.end, run.groups->End(rg))},
    };
  }
  bool Steal(Slot& own, uint32_t& run) noexcept;
  bool TakeUnit(const OrderEntry& expected, OrderCursor& cursor, Range& range);
  template<typename KeysOf>
  void SortRun(const OrderEntry& entry, KeysOf&& keys_of) {
    const auto& run = _runs[entry.index];
    std::vector<ScanUnit> units(run.count);
    for (uint32_t i = 0; i != run.count; ++i) {
      units[i] = Unit(run, i);
    }
    std::vector<duckdb::RowGroupOrderKey> keys(run.count);
    keys_of(entry.key, std::span<const ScanUnit>{units},
            std::span<duckdb::RowGroupOrderKey>{keys});
    auto& sorted = _orders[entry.index].units;
    sorted.reserve(run.count);
    for (uint32_t i = 0; i != run.count; ++i) {
      sorted.push_back({keys[i], run.first + i});
    }
    absl::c_sort(sorted);
  }

  std::vector<Run> _runs;
  std::vector<uint64_t> _run_groups;
  std::vector<uint32_t> _live;
  uint32_t _size = 0;
  std::vector<uint32_t> _slices;
  std::vector<uint32_t> _slice_runs;
  std::unique_ptr<SlotCell[]> _slots;
  std::vector<OrderEntry> _sorted_runs;
  std::unique_ptr<RunOrder[]> _orders;
  std::unique_ptr<std::atomic_uint32_t[]> _left;
  uint32_t _workers = 1;
  ABSL_CACHELINE_ALIGNED std::atomic_uint32_t _next{0};
  ABSL_CACHELINE_ALIGNED std::atomic_uint32_t _done{0};
};

struct ScanOrderBound {
  irs::Published<duckdb::Value>::Reader constant;
  bool valid = false;
  duckdb::RowGroupOrderKey key;
};

using LeastKeys =
  irs::ordering::BestValues<duckdb::RowGroupOrderKey, std::less<>>;

struct ScanKnownKeys {
  LeastKeys wanted;
  absl::Mutex lock;
  LeastKeys least ABSL_GUARDED_BY(lock);
  irs::Published<duckdb::RowGroupOrderKey> last;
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
  irs::BlockingOnce prepare;
  std::optional<irs::detail::SegmentFolds> folds;
  bool skips = false;
  bool split = false;
  bool planned = false;
};

class ScanBarrier {
 public:
  bool Released() const noexcept {
    return _state.load(std::memory_order_acquire) != State::Open;
  }

  bool Passed() const noexcept {
    return _state.load(std::memory_order_acquire) == State::Released;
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

  std::atomic<State> _state{State::Open};
};

struct BetterScore {
  bool operator()(const irs::ScoreDoc& l,
                  const irs::ScoreDoc& r) const noexcept {
    if (l.score != r.score) {
      return l.score > r.score;
    }
    return std::pair{l.segment_idx, l.doc} < std::pair{r.segment_idx, r.doc};
  }
};

enum class StageEnd : uint8_t {
  Open,
  Waits,
  Parks,
};

struct ScanStage {
  bool Agree(StageEnd choice) noexcept;

  std::atomic_uint32_t next{0};
  std::atomic_uint32_t inside{0};
  std::atomic<StageEnd> end{StageEnd::Open};
  ScanBarrier barrier;
};

struct PlainRows {
  uint32_t seg;
  uint64_t begin;
  uint64_t end;
};

struct TopValues {
  std::optional<FrequentValues> frequent;
  std::atomic_uint32_t staying{0};
  std::atomic_uint64_t nulls{0};
  ScanStage counted;
  ScanStage added;
  ScanStage found;
  std::atomic_uint32_t next_part{0};
  std::atomic_uint32_t emitted{0};
  bool cuts = false;
  bool finds = false;
  uint32_t block_parts = 0;
  uint32_t parts = 0;
};

struct ScanGlobalState final : public duckdb::GlobalTableFunctionState {
  ~ScanGlobalState() final {
    if (order_dynamic_filter) {
      order_dynamic_filter->Reset();
    }
  }

  const ScanBindData* scan = nullptr;
  duckdb::ClientContext* client_context = nullptr;
  std::span<const irs::SegmentView> reader;
  search::ReadView view;
  size_t total_segments = 0;
  bool remote = false;
  bool may_stop_early = false;
  const VectorScorerOptions* vector_scorer = nullptr;
  std::optional<size_t> top_k;
  size_t top_offset = 0;
  bool empty_answer = false;
  std::optional<VectorScorerOptions> owned_vector_scorer;
  duckdb::ScanSamplingInfo sampling;
  duckdb::optional_idx sample_seed;
  duckdb::optional_idx row_limit;
  duckdb::optional_idx distinct_limit;
  duckdb::idx_t small_chunk = 0;
  uint64_t small_chunks = 0;

  std::vector<duckdb::idx_t> projected_columns;
  std::vector<duckdb::LogicalType> projected_types;
  std::vector<duckdb::ColumnIndex> projected_column_indexes;
  std::vector<duckdb::idx_t> output_projection_ids;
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
  duckdb::idx_t row_id_output_idx = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t file_index_output_idx = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t row_number_output_idx = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t numbering_output_idx = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t empty_output_idx = duckdb::DConstants::INVALID_INDEX;
  duckdb::idx_t value_count_output_idx = duckdb::DConstants::INVALID_INDEX;
  bool has_real_column = false;
  bool has_output_column = false;

  bool ScanScore() const noexcept {
    return score_output_idx != duckdb::DConstants::INVALID_INDEX;
  }

  bool ScanExplain() const noexcept {
    return explain_output_idx != duckdb::DConstants::INVALID_INDEX;
  }

  bool NumbersRows() const noexcept {
    return numbering_output_idx != duckdb::DConstants::INVALID_INDEX;
  }

  bool CountsValues() const noexcept {
    return value_count_output_idx != duckdb::DConstants::INVALID_INDEX;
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
    std::unique_ptr<const irs::LastingFilter> lasting;
    duckdb::LogicalType type;
    std::unique_ptr<duckdb::TableFilter> not_null;
    std::optional<irs::ScanFilter> split;
    std::vector<std::string_view> extract_path;
    std::vector<irs::field_id> row_fields;
    std::vector<duckdb::LogicalType> row_types;
    std::span<const std::shared_ptr<const irs::Filter>> row_leaves;
  };
  std::vector<ColFilter> col_filters;
  irs::GroupCounts* counts = nullptr;
  std::vector<std::vector<size_t>> first_windows;
  std::vector<ColFilter> dual_filters;
  std::vector<irs::EmptyRows> known_empty;
  std::vector<std::unique_ptr<duckdb::TableFilter>> emit_score_filters;
  std::vector<std::unique_ptr<duckdb::TableFilter>> dynamic_filters;
  std::vector<std::unique_ptr<duckdb::TableFilter>> deferred_filters;
  std::vector<DeferredCheck> deferred_checks;
  std::shared_ptr<duckdb::DynamicFilterData> score_dynamic_filter;
  std::shared_ptr<duckdb::DynamicFilterData> order_dynamic_filter;
  float score_static_floor = std::numeric_limits<float>::lowest();
  const irs::Scorer* prune_scorer = nullptr;

  const irs::Filter* filter = nullptr;
  irs::Filter::ptr owned_filter;
  std::shared_ptr<const irs::Filter> owned_where;
  std::shared_ptr<const irs::Filter> owned_index_only;
  std::vector<std::shared_ptr<irs::Scorer>> owned_where_scorers;
  std::unique_ptr<irs::Scorer> scorer_obj;
  bool needs_terms = false;
  std::vector<irs::QueryBuilder::ptr> queries;
  std::optional<irs::StatsArena> stats_arena;
  std::optional<irs::PreparedCollector> collector;
  irs::explain::StatsIndex explain_stats;
  const irs::Scorer* stats_scorer = nullptr;
  uint32_t collect_threads = 1;
  std::atomic_uint32_t thread_slots{0};

  bool stats_stage = false;
  uint32_t head_prefetch_min = 0;
  ScanStage stats{.end = StageEnd::Parks};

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

  std::vector<uint32_t> segment_order;
  std::unique_ptr<ScanSegment[]> segments;
  ScanUnits units;
  bool ordered = false;
  bool in_order = false;
  ABSL_CACHELINE_ALIGNED std::atomic_uint32_t ahead_unit{0};
  ABSL_CACHELINE_ALIGNED std::atomic_uint64_t counted{0};
  duckdb::LogicalType order_type;
  bool order_strict = false;
  ScanKnownKeys known_keys;

  bool Ordered() const noexcept { return ordered; }

  struct TsDictCounts {
    std::unique_ptr<std::atomic_uint64_t[]> slots;
    uint32_t terms = 0;

    void Reset(uint32_t n) {
      slots = std::make_unique<std::atomic_uint64_t[]>(n + 1);
      terms = n;
      for (uint32_t i = 0; i <= n; ++i) {
        slots[i].store(0, std::memory_order_relaxed);
      }
    }

    std::atomic_uint64_t& Term(uint32_t i) const noexcept { return slots[i]; }
    std::atomic_uint64_t& Nulls() const noexcept { return slots[terms]; }
  };

  std::vector<std::vector<TsDictCounts>> ts_dict_counts;

  struct TopKState {
    std::atomic<irs::score_t> global_kth_score{
      std::numeric_limits<irs::score_t>::lowest()};
    uint32_t pool = 0;
    std::vector<irs::ScoreDoc> hits;
    std::unique_ptr<std::atomic_uint32_t[]> accepted;
    std::atomic_uint32_t claimers{0};
    std::atomic_uint32_t published{0};
    std::atomic_bool merge_taken{false};
    uint32_t verify_first = std::numeric_limits<uint32_t>::max();

    struct FetchUnit {
      uint32_t seg;
      uint32_t first;
      uint32_t count;
    };
    std::vector<irs::ScoreDoc> answer;
    std::span<const irs::ScoreDoc> ranked;
    std::vector<FetchUnit> fetch_units;
    std::atomic_uint32_t next_fetch_unit{0};
    std::vector<std::unique_ptr<duckdb::DataChunk>> fetched;
    std::vector<std::unique_ptr<duckdb::Vector>> fetched_pk;
    duckdb::idx_t offset = 0;
    duckdb::idx_t limit = 0;
  };
  TopKState topk;

  struct AnnState {
    bool rescore = false;
    std::optional<irs::ann::SharedFloor> floor;
    ABSL_CACHELINE_ALIGNED std::atomic<irs::score_t> rescore_bar{
      std::numeric_limits<irs::score_t>::lowest()};
    ABSL_CACHELINE_ALIGNED absl::Mutex best_mutex;
    std::optional<irs::ordering::TopValues<irs::ScoreDoc, BetterScore>> best
      ABSL_GUARDED_BY(best_mutex);
    std::vector<irs::ScoreDoc> rescored ABSL_GUARDED_BY(best_mutex);
  };
  AnnState ann;

  std::vector<PlainRows> plain_rows;
  std::atomic_uint32_t next_plain{0};
  std::unique_ptr<TopValues> top_values;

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
  const irs::EmptyRows* KnownEmpty(uint32_t seg) const noexcept {
    return known_empty.empty() ? nullptr : &known_empty[seg];
  }
  irs::DocRange RangeOf(const ScanUnit& unit) const noexcept;
  irs::detail::FoldReach UnitSpan(const ScanUnit& unit) const noexcept;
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
  const irs::EmptyRows* known_empty = nullptr;

  void Clear() noexcept {
    columns.clear();
    multi.clear();
    known_empty = nullptr;
  }
  bool Empty() const noexcept {
    return columns.empty() && multi.empty() && !known_empty;
  }
};

struct ScanLocalState : public duckdb::LocalTableFunctionState {
  duckdb::DataChunk scan_chunk;
  uint32_t worker = std::numeric_limits<uint32_t>::max();
  uint32_t thread_slot = std::numeric_limits<uint32_t>::max();
  irs::ColFilterStateCache filter_states;
  uint32_t classified_seg = std::numeric_limits<uint32_t>::max();
  uint32_t checked_seg = std::numeric_limits<uint32_t>::max();
  irs::ColFilterClassification seg_cls;
  irs::ColFilterClassification column_form_cls;
  RowGroupChecks rg_checks;
  ScanUnits::Range claimed;
  uint32_t claimed_run = 0;
  uint32_t finished = 0;
  ScanUnits::Slot* slot = nullptr;
  ScanUnits::Slot private_slot{0};
  duckdb::optional_ptr<duckdb::BoundKeeper> bound_keeper;
  ScanOrderBound order_bound;
  irs::Published<duckdb::RowGroupOrderKey>::Reader last_key;
  ScanUnits::OrderCursor order_cursor;
  bool has_unit = false;
  bool units_exhausted = false;
  bool sample_seeded = false;
  bool in_stage = false;
  ScanUnit unit;
  uint64_t batch = 0;
  uint64_t rg_units = 0;
  uint64_t produced_rows = 0;
  duckdb::RandomEngine sample_random{-1};
  uint64_t ahead_check = std::numeric_limits<uint64_t>::max();
  uint32_t ahead_seg = std::numeric_limits<uint32_t>::max();
  uint32_t ahead_from = 0;
  uint32_t ahead_rg = 0;
  uint32_t projected_rg = 0;
  uint64_t ahead_rgs = 0;
  uint64_t ahead_produced = 0;
  uint64_t projected_until = std::numeric_limits<uint64_t>::max();
  uint64_t projected_rgs = 0;
  uint64_t projected_run = 0;
  irs::ColFilterClassification ahead_cls;
  RowGroupChecks ahead_checks;
  RowGroupChecks declare_checks;
  std::vector<uint32_t> ahead_live;
  std::vector<duckdb::FileRange> ahead_extents;

  void Classify(ScanGlobalState& g, uint32_t seg);

  virtual void ReleasePlans() {}
};

duckdb::RandomEngine& SampleRandom(const ScanGlobalState& g, ScanLocalState& l);

struct FetchLocalState {
  std::unique_ptr<irs::HitBatcher> hit_batcher;
  std::vector<FieldEntry> offsets_entries;
  std::vector<highlight::HitRange> offsets_doc_scratch;
  uint32_t offsets_prepped_seg = std::numeric_limits<uint32_t>::max();
  uint32_t explain_seg = std::numeric_limits<uint32_t>::max();
  std::unique_ptr<irs::explain::Explainer> explainer;
  std::vector<irs::explain::Node> explain_rows;
  std::shared_ptr<irs::IndexSource> index_source;
  duckdb::Vector* pk_column = nullptr;

  void EnsureHitBatcher(const ScanGlobalState& g);
  void BindOffsets(const ScanGlobalState& g);
};

struct CountLocalState final : public ScanLocalState {
  uint64_t local_count = 0;
  uint64_t to_emit = 0;
  ColFilterVerify col_verify;
  irs::count::Root::ptr root;
  uint32_t root_seg = std::numeric_limits<uint32_t>::max();
  irs::doc_id_t root_end = 0;
};

struct ValueCounter {
  struct Scan {
    Scan(const irs::SegmentView& segment, const irs::ColumnReader& column,
         uint32_t seg)
      : seg{seg}, ctx{segment.Base().Reader()}, state{column.InitScan(ctx)} {}

    uint32_t seg;
    irs::ReadContext ctx;
    irs::ColumnReader::ScanState state;
  };

  irs::BlockWindow window;
  EntryList few_rows;
  bool counts_block = false;
  bool keeps_blocks = false;
  uint64_t accepted = 0;
  uint64_t rows_seen = 0;
  bool emits = false;
  irs::codecs::DictionaryBlock* block = nullptr;
  std::vector<uint32_t> counts;
  EntryList entries;
  size_t next_entry = 0;
  std::unique_ptr<Scan> scan;
  std::vector<CountedValue*> open;
  std::vector<duckdb::string_t> texts;
  std::vector<uint32_t> found;
};

struct ColScanLocalState final : public ScanLocalState {
  uint64_t doc_cursor = 0;
  uint64_t doc_end = 0;
  uint64_t counted_end = 0;
  uint64_t counted_rows = 0;
  FullScanner* scanner = nullptr;
  irs::GenericDocsMask mask = irs::MakeGenericDocsMask(nullptr);
  uint32_t scanner_seg = std::numeric_limits<uint32_t>::max();
  bool has_mask = false;
  uint64_t chunks = 0;
  std::vector<irs::ColumnReader::CodesPlace> unread_codes;
  std::vector<std::unique_ptr<FullScanner>> full_scanners;
  std::shared_ptr<duckdb::SelectionData> live_sel_data;
  duckdb::SelectionVector live_sel;
  ValueCounter counter;
  uint64_t group_begin = 0;
  uint64_t group_end = 0;
  size_t group_window = 0;
  irs::HashRunWriter* run_writer = nullptr;
  irs::WinnerReader* winner_reader = nullptr;
};

template<bool Scored>
struct StreamLocalState final : public ScanLocalState, FetchLocalState {
  std::conditional_t<Scored, irs::hits::Root::ptr, irs::docs::Root::ptr> root;
  irs::ColumnArgsFetcher score_fetcher;
  uint64_t next_row = 0;
  uint64_t stop_row = 0;
  bool unit_done = true;
  bool started = false;
  uint64_t sample_vector = std::numeric_limits<uint64_t>::max();
  bool sample_keeps = false;

  void ReleasePlans() final { root = nullptr; }
};

struct RankedLocalState : public ScanLocalState, FetchLocalState {
  irs::ColumnArgsFetcher score_fetcher;
  ColFilterVerify col_verify;
  bool claimed = false;
  bool published = false;
  bool emitter = false;
  duckdb::idx_t emitted = 0;
  duckdb::DataChunk fetch_tmp;
  std::unique_ptr<duckdb::DataChunk> answer_chunk;
  std::vector<uint32_t> answer_order;
  duckdb::SelectionVector emit_sel;
  std::shared_ptr<duckdb::SelectionData> emit_sel_data;
};

struct TopKLocalState final : public RankedLocalState {
  std::span<irs::ScoreDoc> hit_slice;
  std::optional<irs::LoserScoreCollector> collector;
  irs::top::Root::ptr root;
  uint32_t root_seg = std::numeric_limits<uint32_t>::max();
  irs::doc_id_t root_end = 0;

  void ReleasePlans() final { root = nullptr; }
};

struct VectorScanLocalState : public RankedLocalState {
  std::vector<std::unique_ptr<irs::detail::RawVectorReader>> rescorers;
  irs::ann::MaxSimCandidates maxsim;

  irs::detail::RawVectorReader* Rescorer(const ScanGlobalState& g,
                                         uint32_t seg);
};

struct AnnLocalState final : public VectorScanLocalState {
  std::optional<irs::ann::SharedFloor> segment_floor;
  std::optional<irs::ann::Collector> collector;
  irs::ann::Root::ptr root;
  uint32_t pool_seg = std::numeric_limits<uint32_t>::max();
  std::vector<irs::ScoreDoc> pending;
  std::vector<irs::ScoreDoc> rescored;
  std::vector<irs::doc_id_t> rescore_docs;
  std::vector<irs::score_t> rescore_scores;
  ColFilterVerify column_verify;
  irs::ColFilterClassification dual_cls;
  std::vector<irs::ColFilterSpec> column_specs;

  void ReleasePlans() final { root = nullptr; }
};

struct TsDictLocalState;

const irs::QueryBuilder& EnsureSegmentQuery(ScanGlobalState& g,
                                            ScanLocalState* l,
                                            uint32_t seg_idx);

enum class StagePiece : uint8_t {
  Done,
  NoneLeft,
  Quit,
};

bool RunStage(duckdb::TableFunctionInput& input, ScanStage& stage, bool& inside,
              absl::FunctionRef<StagePiece()> run_piece,
              absl::FunctionRef<void()> finish);
bool RunPrepareStage(duckdb::TableFunctionInput& input, ScanGlobalState& g,
                     ScanLocalState& l);

void BuildClaimPlan(ScanGlobalState& g, duckdb::ClientContext& context);
bool ClaimUnit(ScanGlobalState& g, ScanLocalState& l);
bool NextLiveUnit(ScanGlobalState& g, ScanLocalState& l);
bool FinishUnit(ScanGlobalState& g, ScanLocalState& l);
void BuildRowGroupChecks(const ScanGlobalState& g, uint32_t seg,
                         std::span<const irs::ColFilterSpec> active,
                         duckdb::ClientContext& context,
                         irs::ColFilterStateCache& states,
                         RowGroupChecks& checks);
void BuildMultiColumnChecks(const ScanGlobalState& g,
                            const irs::SegmentView& col_reader,
                            std::vector<MultiColumnCheck>& checks);
bool RowGroupLive(duckdb::ClientContext& context, RowGroupChecks& checks,
                  uint64_t begin, uint64_t end);
bool MayHaveWinners(const ScanGlobalState& g, uint32_t seg, uint32_t rg);
void PlanReadAhead(ScanGlobalState& g, duckdb::ClientContext& context);
void StartReadAhead(ScanGlobalState& g, ScanLocalState& l);
void MoveReadAhead(ScanGlobalState& g, ScanLocalState& l, uint64_t row);
void DeclareProjected(const ScanGlobalState& g, ScanLocalState& l,
                      uint64_t row);

void ClassifySegmentColFilters(
  const irs::SegmentView& seg, ScanGlobalState& g,
  std::span<const ScanGlobalState::ColFilter> filters,
  irs::ColFilterStateCache& states, irs::ColFilterClassification& out);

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
                duckdb::DataChunk& chunk, std::unique_ptr<duckdb::Vector>& pk,
                duckdb::idx_t& appended);
void EnsureIndexSource(duckdb::ClientContext& ctx, const ScanGlobalState& g,
                       FetchLocalState& f);
inline ScoreEmit ScoreEmitOf(const ScanGlobalState& g) noexcept {
  return g.vector_scorer ? g.vector_scorer->score_emit : ScoreEmit::Identity;
}

void RunCountScan(duckdb::TableFunctionInput& input, ScanGlobalState& g,
                  CountLocalState& l, duckdb::DataChunk& output);

struct ColRows {
  irs::doc_id_t first = 0;
  duckdb::idx_t count = 0;
  duckdb::idx_t kept = 0;
  bool is_written = false;

  explicit operator bool() const noexcept { return kept != 0; }
};

bool NextColUnit(ScanGlobalState& g, ColScanLocalState& l);
void OpenColRows(ScanGlobalState& g, ColScanLocalState& l, uint64_t begin,
                 uint64_t end);
ColRows NextColRows(ScanGlobalState& g, ColScanLocalState& l, uint64_t end,
                    duckdb::DataChunk& output);
duckdb::idx_t EmitValueCounts(ScanGlobalState& g, ColScanLocalState& l,
                              duckdb::DataChunk& output);
void InitValueCounts(ScanGlobalState& g, duckdb::ClientContext& context);
bool PassPlainRows(ScanGlobalState& g, ColScanLocalState& l,
                   duckdb::DataChunk& output);
duckdb::idx_t EmitTopValues(duckdb::TableFunctionInput& input,
                            ScanGlobalState& g, ColScanLocalState& l,
                            duckdb::DataChunk& output);
void RunColScan(duckdb::ClientContext& ctx, duckdb::TableFunctionInput& input,
                ScanGlobalState& g, ColScanLocalState& l,
                duckdb::DataChunk& output);
template<bool Scored>
void RunStreamScan(duckdb::ClientContext& ctx,
                   duckdb::TableFunctionInput& input, ScanGlobalState& g,
                   StreamLocalState<Scored>& l, duckdb::DataChunk& output);

struct FetchedHits {
  std::unique_ptr<duckdb::DataChunk> chunk;
  std::unique_ptr<duckdb::Vector> pk;
};

void SortByAddress(std::span<irs::ScoreDoc> hits);
std::vector<ScanGlobalState::TopKState::FetchUnit> FetchUnitsOf(
  const ScanGlobalState& g, std::span<const irs::ScoreDoc> hits);
void PrefetchColumns(
  const ScanGlobalState& g, FetchLocalState& l,
  std::span<const irs::ScoreDoc> hits,
  std::span<const ScanGlobalState::TopKState::FetchUnit> units);
void PlanFetch(ScanGlobalState& g, FetchLocalState& l);
FetchedHits FetchHits(duckdb::ClientContext& ctx, ScanGlobalState& g,
                      FetchLocalState& l, duckdb::DataChunk& tmp, uint32_t seg,
                      std::span<const irs::ScoreDoc> hits, bool rebind);
void MaterializeHits(duckdb::ClientContext& ctx, const ScanGlobalState& g,
                     RankedLocalState& l, const duckdb::DataChunk& fetched,
                     duckdb::Vector& pk, std::span<const irs::ScoreDoc> hits,
                     duckdb::DataChunk& batch,
                     std::vector<irs::ScoreDoc>& row_hits);
void VerifyMore(duckdb::ClientContext& ctx, ScanGlobalState& g,
                RankedLocalState& l, std::vector<irs::ScoreDoc>& row_hits);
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
VectorScorerOptions& PrepareVectorScorer(ScanGlobalState& state,
                                         duckdb::ClientContext& context,
                                         const VectorScorerOptions& planned);
void InitAnnGlobal(ScanGlobalState& g, duckdb::ClientContext& context);
void InitAnnLocal(ScanGlobalState& g, AnnLocalState& l);

void BuildTsDictCounts(ScanGlobalState& g);
void BuildTsDictFields(ScanGlobalState& g);

std::unique_ptr<duckdb::LocalTableFunctionState> MakeTsDictLocal(
  const ScanGlobalState& g);
void RunTsDictScan(duckdb::ClientContext& ctx, ScanGlobalState& g,
                   duckdb::LocalTableFunctionState& l,
                   duckdb::DataChunk& output);

}  // namespace sdb::connector
