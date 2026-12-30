////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/internal/endian.h>
#include <absl/container/inlined_vector.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/ranked_multiset.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/sort/rank_selection.hpp"
#include "server/function/aggregate/list_aggregate.hpp"
#include "server/function/aggregate/list_segment.hpp"
#include "server/function/aggregate/quantile_sort_tree.hpp"
#include "server/function/aggregate_function.hpp"

namespace duckdb {

//! Flattens the values of a linked list into a contiguous array for
//! interpolation. The flattened values are mutable - the interpolators
//! partially sort them in place. The flattened chunk lives in the finalize's
//! local state, so that it is allocated (at most) once per finalize call
//! instead of once per finalized group - callers that keep the local state
//! alive re-use it across finalize calls.
template<typename INPUT_TYPE>
struct FlattenedQuantileValues : FunctionLocalState {
  FlattenedQuantileValues() {}

  static std::unique_ptr<FunctionLocalState> Init(const BoundAggregateFunction&,
                                                  optional_ptr<FunctionData>) {
    return std::make_unique<FlattenedQuantileValues>();
  }

  //! Flatten the values of the given linked list into the chunk cached in the
  //! finalize local state
  static FlattenedQuantileValues& Flatten(AggregateFinalizeData& finalize_data,
                                          const LinkedList& linked_list) {
    const auto type = PrimitiveToLogicalType<INPUT_TYPE>();
    const auto required_capacity =
      std::max<idx_t>(linked_list.total_capacity, 1);
    D_ASSERT(finalize_data.input.local_state);
    auto& values =
      downCast<FlattenedQuantileValues>(*finalize_data.input.local_state);
    if (values.capacity < required_capacity) {
      // (re-)allocate the cached chunk
      values.capacity = std::bit_ceil(required_capacity);
      values.chunk.Destroy();
      values.chunk.Initialize(Allocator::DefaultAllocator(), {type},
                              values.capacity);
    } else {
      // re-use the allocated chunk - resetting clears the string heap of the
      // previously flattened state
      values.chunk.Reset();
    }
    ListSegmentFunctions functions;
    GetSegmentDataFunctions(functions, type);
    functions.BuildListVector(linked_list, values.chunk.data[0], 0);
    return values;
  }

  INPUT_TYPE* Data() {
    return FlatVector::GetDataMutable<INPUT_TYPE>(chunk.data[0]);
  }

  //! The flattened values (a single-column chunk) - strings are materialized
  //! into the chunk's string heap
  DataChunk chunk;
  //! The allocated capacity of the chunk
  idx_t capacity{0};
};

template<typename INPUT_TYPE>
class QuantileLongList {
 public:
  static bool IsLong(const LinkedList& list) {
    return list.total_capacity >=
           (idx_t(1) << (sizeof(INPUT_TYPE) == 1 ? 11 : 17));
  }

  QuantileLongList(ClientContext& context, const LinkedList& list)
    : context(context) {
    if constexpr (std::is_same_v<INPUT_TYPE, string_t>) {
      ReadStrings(list);
    } else {
      for (const ListSegment* segment = list.first_segment; segment;
           segment = segment->next) {
        values.emplace_back(GetPrimitiveData<INPUT_TYPE>(segment),
                            segment->count);
      }
    }
  }

  template<typename INTERPOLATOR,
           typename ACCESSOR = QuantileDirect<INPUT_TYPE>>
  auto Select(std::span<const INTERPOLATOR> interpolators,
              const ACCESSOR& accessor = ACCESSOR()) const {
    absl::InlinedVector<size_t, 8> ranks;
    ranks.reserve(2 * interpolators.size());
    for (const auto& interp : interpolators) {
      ranks.push_back(interp.lower);
      ranks.push_back(interp.upper);
    }
    const irs::RankSelection<
      std::remove_cvref_t<typename ACCESSOR::RESULT_TYPE>>
      selection(context);
    return selection.template Select<INPUT_TYPE>(values, ranks, accessor);
  }

 private:
  void ReadStrings(const LinkedList& list) {
    ListSegmentFunctions functions;
    GetSegmentDataFunctions(functions, LogicalType::BLOB);
    std::vector<const ListSegment*> segments;
    for (const ListSegment* segment = list.first_segment; segment;
         segment = segment->next) {
      segments.push_back(segment);
      strings.emplace_back(LogicalType::BLOB, segment->count);
    }
    irs::ParallelFor(context, segments.size(), [&](const idx_t i) {
      ListSegmentScanState state;
      state.segment = segments[i];
      functions.scan_data(functions, state, segments[i]->count, strings[i], 0);
    });
    for (idx_t i = 0; i < segments.size(); i++) {
      values.emplace_back(FlatVector::GetData<INPUT_TYPE>(strings[i]),
                          segments[i]->count);
    }
  }

  ClientContext& context;
  std::vector<Vector> strings;
  absl::InlinedVector<std::span<const INPUT_TYPE>, 16> values;
};

template<bool DISCRETE, typename RESULT_TYPE>
using QuantileInterpolators =
  absl::InlinedVector<QuantileInterpolator<DISCRETE, RESULT_TYPE>, 4>;

template<typename INPUT_TYPE, bool DISCRETE, typename RESULT_TYPE,
         typename CONSUMER>
void SelectQuantiles(AggregateFinalizeData& finalize_data,
                     const LinkedList& list, CONSUMER&& consume) {
  auto& bind_data = downCast<QuantileBindData>(*finalize_data.input.bind_data);
  const auto count = list.total_capacity;
  if (QuantileLongList<INPUT_TYPE>::IsLong(list)) {
    QuantileInterpolators<DISCRETE, RESULT_TYPE> interps;
    interps.reserve(bind_data.quantiles.size());
    for (const auto& quantile : bind_data.quantiles) {
      interps.emplace_back(quantile, count);
    }
    const QuantileLongList<INPUT_TYPE> values(bind_data.context, list);
    const auto selected = values.Select(std::span(std::as_const(interps)));
    for (idx_t q = 0; q < interps.size(); q++) {
      consume(q, interps[q], &selected[2 * q]);
    }
    return;
  }
  auto* values =
    FlattenedQuantileValues<INPUT_TYPE>::Flatten(finalize_data, list).Data();
  idx_t begin = 0;
  const auto& order = bind_data.order;
  for (idx_t i = 0; i < order.size(); ++i) {
    const auto q = order[bind_data.desc ? order.size() - 1 - i : i];
    const QuantileInterpolator<DISCRETE, RESULT_TYPE> interp(
      bind_data.quantiles[q], count);
    SDB_ASSERT(interp.lower >= begin);
    consume(q, interp, SelectInPlace(values, begin, count, interp));
    begin = interp.lower;
  }
}

inline idx_t FrameWidth(std::span<const FrameBounds> frames) {
  idx_t width = 0;
  for (const auto& frame : frames) {
    width += frame.end - frame.start;
  }
  return width;
}

inline idx_t FrameDifference(std::span<const FrameBounds> lhs,
                             std::span<const FrameBounds> rhs) {
  D_ASSERT(lhs.size() == rhs.size());
  const auto distance = [](idx_t a, idx_t b) { return a < b ? b - a : a - b; };
  idx_t difference = 0;
  for (idx_t f = 0; f < lhs.size(); ++f) {
    difference +=
      distance(lhs[f].start, rhs[f].start) + distance(lhs[f].end, rhs[f].end);
  }
  return difference;
}

template<typename INPUT_TYPE>
struct QuantileWindowCosts {
  static constexpr bool kString = std::is_same_v<INPUT_TYPE, string_t>;
  static constexpr idx_t kEntryBytes = kString ? 24 : sizeof(INPUT_TYPE);
  static constexpr idx_t kWideFrame = (idx_t{1} << 17) / kEntryBytes;
  static constexpr idx_t kWidestFrame = (idx_t{1} << 21) / kEntryBytes;
  static constexpr idx_t kUpdate = kString ? 4 : 2;
  static constexpr idx_t kWideUpdate = kString ? 6 : 3;
  static constexpr idx_t kFill = kString ? 3 : 1;
  static constexpr idx_t kFillBase = 8;
  static constexpr idx_t kFrameSelect = 1;
  static constexpr idx_t kTreeSelect = kString ? 24 : 4;
  static constexpr idx_t kTreeBuild = 12;

  static bool Refills(std::span<const FrameBounds> prevs,
                      std::span<const FrameBounds> frames) {
    return prevs.empty() || FrameDifference(prevs, frames) * kUpdate >
                              FrameWidth(frames) * kFill + kFillBase;
  }
};

template<typename INPUT_TYPE>
class QuantileWindowTree {
 public:
  using Tree = QuantileSortTree<INPUT_TYPE>;
  using Costs = QuantileWindowCosts<INPUT_TYPE>;

  QuantileWindowTree(const idx_t count, const idx_t threads)
    : rows_per_task(std::max(
        count / threads,
        std::min<idx_t>(std::max<idx_t>(count, 1), STANDARD_VECTOR_SIZE))),
      sample_rows(std::min<idx_t>(count, threads * STANDARD_VECTOR_SIZE)) {}

  const Tree* ForBatch(const WindowPartitionInput& partition,
                       const std::span<const SubFrames> batch,
                       const idx_t selects, const SubFrames& prevs) {
    if (!IsCheaperThanUpdating(batch, selects, prevs)) {
      return nullptr;
    }
    auto& built = GetOrCreate(partition);
    built.Build(partition.context, partition.interrupt_state);
    return &built;
  }

 private:
  bool IsCheaperThanUpdating(const std::span<const SubFrames> batch,
                             const idx_t selects, const SubFrames& prevs) {
    const auto count = batch.size();
    auto updating = count * selects * Costs::kFrameSelect;
    auto previous = &prevs;
    for (idx_t i = 0; i < count; ++i) {
      const auto& frame = batch[i];
      const auto width = FrameWidth(frame);
      if (width > Costs::kWidestFrame) {
        return true;
      }
      if (Costs::Refills(*previous, frame)) {
        const auto fill = width * Costs::kFill + Costs::kFillBase;
        updating += i ? fill : fill * count / rows_per_task;
      } else {
        updating +=
          FrameDifference(*previous, frame) *
          (width > Costs::kWideFrame ? Costs::kWideUpdate : Costs::kUpdate);
      }
      previous = &frame;
    }
    const auto seen = rows.fetch_add(count, std::memory_order_relaxed) + count;
    const auto reading = count * selects * Costs::kTreeSelect;
    if (updating <= reading) {
      return false;
    }
    if (tree.load(std::memory_order_relaxed)) {
      return true;
    }
    const auto excess = updating - reading;
    return excesses.fetch_add(excess, std::memory_order_relaxed) + excess >=
           std::max(seen, sample_rows) * Costs::kTreeBuild;
  }

  Tree& GetOrCreate(const WindowPartitionInput& partition) {
    if (const auto existing = tree.load(std::memory_order_acquire)) {
      return *existing;
    }
    absl::MutexLock guard(lock);
    if (!owned) {
      owned = std::make_unique<Tree>(partition);
      tree.store(owned.get(), std::memory_order_release);
    }
    return *owned;
  }

  const idx_t rows_per_task;
  const idx_t sample_rows;
  absl::Mutex lock;
  std::unique_ptr<Tree> owned ABSL_GUARDED_BY(lock);
  std::atomic<Tree*> tree{nullptr};
  std::atomic<idx_t> rows{0};
  std::atomic<idx_t> excesses{0};
};

struct QuantileOperation {
  template<typename STATE>
  static void Initialize(STATE& state) {
    new (&state) STATE();
  }

  //! The type of the values buffered in the linked list - used by the shared
  //! list update/combine functions
  static LogicalType GetElementType(AggregateInputData& aggr_input_data) {
    return aggr_input_data.function.GetArguments()[0];
  }

  template<typename STATE>
  static void Destroy(STATE& state, AggregateInputData&) {
    state.~STATE();
  }

  template<typename STATE, typename INPUT_TYPE>
  static void WindowInit(AggregateInputData& aggr_input_data,
                         const WindowPartitionInput& partition,
                         data_ptr_t g_state) {
    D_ASSERT(partition.inputs);

    const auto threads =
      std::max<idx_t>(TaskScheduler::QueryThreads(partition.context.client), 1);
    auto& state = *reinterpret_cast<STATE*>(g_state);
    state.window_tree = std::make_unique<QuantileWindowTree<INPUT_TYPE>>(
      partition.count, threads);
  }
};

//! Creates a quantile aggregate that buffers the input values in a linked list,
//! sharing the "list" aggregate callbacks for update/combine - the operation
//! only provides the finalizer. Quantiles ignore NULL values, so they are
//! filtered out while appending. The quantile parameter is folded into the bind
//! data by the bind, but stays part of the expression tree - the update
//! callback is handed it along with the input and simply does not read it
template<typename STATE, typename RESULT_TYPE, typename OP>
AggregateFunction QuantileBufferingAggregate(const LogicalType& input_type,
                                             const LogicalType& result_type) {
  AggregateFunction fun(
    {}, result_type, AggregateFunction::StateSize<STATE>,
    AggregateFunction::StateInitialize<STATE, OP,
                                       AggregateDestructorType::LEGACY>,
    ListUpdateFunction<true>, ListCombineFunction<OP>,
    AggregateFunction::StateFinalize<STATE, RESULT_TYPE, OP>,
    FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, nullptr,
    AggregateFunction::StateDestroy<STATE, OP>);
  fun.GetSignature().AddParameter("x", input_type);
  fun.SetInitLocalStateFinalizeCallback(
    FlattenedQuantileValues<typename STATE::InputType>::Init);
  return fun;
}

template<typename T>
struct QuantileWindowLess {
  inline bool operator()(const T& lhs, const T& rhs) const {
    return LessThan::Operation(lhs, rhs);
  }
};

template<>
struct QuantileWindowLess<interval_t> {
  inline bool operator()(const interval_t& lhs, const interval_t& rhs) const {
    int64_t lhs_months, lhs_days, lhs_micros;
    int64_t rhs_months, rhs_days, rhs_micros;
    lhs.Normalize(lhs_months, lhs_days, lhs_micros);
    rhs.Normalize(rhs_months, rhs_days, rhs_micros);
    return std::tie(lhs_months, lhs_days, lhs_micros, lhs.months, lhs.days,
                    lhs.micros) < std::tie(rhs_months, rhs_days, rhs_micros,
                                           rhs.months, rhs.days, rhs.micros);
  }
};

template<typename T, typename Bits>
class QuantileWindowFloats {
 public:
  idx_t Size() const { return _keys.Size(); }

  void Clear() { _keys.Clear(); }

  void Insert(T value) { _keys.Insert(Encode(value)); }

  void Stage(T value) { _keys.Stage(Encode(value)); }

  void Load() { _keys.Load(); }

  void Erase(T value) { _keys.Erase(Encode(value)); }

  T Select(idx_t rank) const { return Decode(_keys.Select(rank)); }

  std::array<T, 2> SelectWithNext(idx_t rank) const {
    const auto [key, next] = _keys.SelectWithNext(rank);
    return {Decode(key), Decode(next)};
  }

 private:
  using Signed = std::make_signed_t<Bits>;

  static constexpr Signed Flip(Signed bits) {
    return bits ^ ((bits >> (sizeof(Bits) * 8 - 1)) &
                   std::numeric_limits<Signed>::max());
  }

  static constexpr Bits kLowest =
    Bits(Flip(std::bit_cast<Signed>(-std::numeric_limits<T>::infinity())));

  static Bits Encode(T value) {
    return Bits(Flip(std::bit_cast<Signed>(value))) - kLowest;
  }

  static T Decode(Bits key) {
    return std::bit_cast<T>(Flip(Signed(key + kLowest)));
  }

  irs::RankedMultiset<Bits, std::less<>> _keys;
};

class QuantileWindowStrings {
 public:
  idx_t Size() const { return _values.Size(); }

  void Clear() {
    _values.Clear();
    _free.fill(nullptr);
    _large.clear();
    _chunks.resize(std::min<idx_t>(_chunks.size(), 1));
    _next = _chunks.empty() ? nullptr : _chunks[0].get();
    _left = _chunks.empty() ? 0 : kChunkSize;
  }

  void Insert(const string_t& value) { _values.Insert(Own(value)); }

  void Stage(const string_t& value) { _values.Stage(Own(value)); }

  void Load() { _values.Load(); }

  void Erase(const string_t& value) {
    const auto erased = _values.Erase(Entry{Key(value), value}).value;
    if (erased.IsInlined()) {
      return;
    }
    auto& head = _free[std::bit_width(erased.GetSize() - 1)];
    auto data = const_cast<char*>(erased.GetData());
    memcpy(data, &head, sizeof(head));
    head = data;
  }

  string_t Select(idx_t rank) const { return _values.Select(rank).value; }

 private:
  struct Entry {
    uint64_t key;
    string_t value;
  };

  struct EntryLess {
    inline bool operator()(const Entry& lhs, const Entry& rhs) const {
      return lhs.key != rhs.key ? lhs.key < rhs.key
                                : LessThan::Operation(lhs.value, rhs.value);
    }
  };

  static constexpr idx_t kChunkSize = 64 * 1024;

  static uint64_t Key(const string_t& value) {
    uint64_t key = 0;
    memcpy(&key, value.GetData(),
           std::min<idx_t>(sizeof(key), value.GetSize()));
    return absl::big_endian::ToHost64(key);
  }

  Entry Own(const string_t& value) {
    if (value.IsInlined()) {
      return Entry{Key(value), value};
    }
    const auto size = value.GetSize();
    auto data = Allocate(size);
    memcpy(data, value.GetData(), size);
    return Entry{Key(value), string_t(data, UnsafeNumericCast<uint32_t>(size))};
  }

  char* Allocate(idx_t size) {
    auto& head = _free[std::bit_width(size - 1)];
    if (head) {
      auto data = head;
      memcpy(&head, data, sizeof(head));
      return data;
    }
    const auto bytes = std::bit_ceil(size);
    if (bytes > kChunkSize) {
      _large.push_back(std::make_unique_for_overwrite<char[]>(bytes));
      return _large.back().get();
    }
    if (_left < bytes) {
      _chunks.push_back(std::make_unique_for_overwrite<char[]>(kChunkSize));
      _next = _chunks.back().get();
      _left = kChunkSize;
    }
    auto data = _next;
    _next += bytes;
    _left -= bytes;
    return data;
  }

  irs::RankedMultiset<Entry, EntryLess> _values;
  std::array<char*, 65> _free{};
  std::vector<std::unique_ptr<char[]>> _chunks;
  std::vector<std::unique_ptr<char[]>> _large;
  char* _next = nullptr;
  idx_t _left = 0;
};

template<typename T>
struct QuantileWindowValuesOf {
  using Type =
    irs::RankedMultiset<T,
                        std::conditional_t<std::is_integral_v<T>, std::less<>,
                                           QuantileWindowLess<T>>>;
};

template<>
struct QuantileWindowValuesOf<float> {
  using Type = QuantileWindowFloats<float, uint32_t>;
};

template<>
struct QuantileWindowValuesOf<double> {
  using Type = QuantileWindowFloats<double, uint64_t>;
};

template<>
struct QuantileWindowValuesOf<string_t> {
  using Type = QuantileWindowStrings;
};

template<typename T>
using QuantileWindowValues = QuantileWindowValuesOf<T>::Type;

struct RankWithNext : std::array<idx_t, 2> {
  explicit RankWithNext(const idx_t rank) : array{rank, rank + 1} {}
};

template<typename INPUT_TYPE>
struct WindowQuantileState {
  using IncludedType = QuantileIncluded<INPUT_TYPE>;
  using CursorType = QuantileCursor<INPUT_TYPE>;

  SubFrames prevs;
  QuantileWindowValues<INPUT_TYPE> values;
  std::unique_ptr<CursorType> leaving;

  struct FrameUpdater {
    QuantileWindowValues<INPUT_TYPE>& values;
    CursorType& leaving;
    IncludedType& leaving_included;
    CursorType& entering;
    IncludedType& entering_included;

    void Neither(idx_t begin, idx_t end) {}

    inline void Left(idx_t begin, idx_t end) {
      for (; begin < end; ++begin) {
        if (leaving_included(begin)) {
          values.Erase(leaving[begin]);
        }
      }
    }

    inline void Right(idx_t begin, idx_t end) {
      for (; begin < end; ++begin) {
        if (entering_included(begin)) {
          values.Insert(entering[begin]);
        }
      }
    }

    void Both(idx_t begin, idx_t end) {}
  };

  void UpdateFrames(const WindowPartitionInput& partition, CursorType& data,
                    IncludedType& included, const SubFrames& frames) {
    if (QuantileWindowCosts<INPUT_TYPE>::Refills(prevs, frames)) {
      values.Clear();
      for (const auto& frame : frames) {
        for (auto i = frame.start; i < frame.end; ++i) {
          if (included(i)) {
            values.Stage(data[i]);
          }
        }
      }
      values.Load();
    } else {
      if (!leaving) {
        leaving = std::make_unique<CursorType>(partition);
      }
      IncludedType leaving_included(partition.filter_mask, *leaving);
      FrameUpdater updater{values, *leaving, leaving_included, data, included};
      AggregateExecutor::IntersectFrames(prevs, frames, updater);
    }
    prevs = frames;
  }

  template<size_t M>
  std::array<INPUT_TYPE, M> SelectValues(
    const std::array<idx_t, M>& ranks) const {
    std::array<INPUT_TYPE, M> selected;
    for (idx_t m = 0; m < M; ++m) {
      selected[m] = values.Select(ranks[m]);
    }
    return selected;
  }

  std::array<INPUT_TYPE, 2> SelectValues(const RankWithNext& ranks) const {
    return values.SelectWithNext(ranks[0]);
  }
};

template<typename CHILD_TYPE, typename SCALAR>
void WriteQuantileList(Vector& list, const idx_t lidx,
                       const QuantileBindData& bind_data, SCALAR&& scalar) {
  // Result is a constant LIST<CHILD_TYPE> with a fixed length
  auto ldata = FlatVector::GetDataMutable<list_entry_t>(list);
  auto& lentry = ldata[lidx];
  lentry.offset = ListVector::GetListSize(list);
  lentry.length = bind_data.quantiles.size();

  ListVector::Reserve(list, lentry.offset + lentry.length);
  ListVector::SetListSize(list, lentry.offset + lentry.length);
  auto& result = ListVector::GetChildMutable(list);
  auto rdata = FlatVector::GetDataMutable<CHILD_TYPE>(result);

  for (const auto q : bind_data.order) {
    rdata[lentry.offset + q] = scalar(q, result);
  }
}

//! Regular aggregation buffers the values in the linked list of the
//! ListAggState base, shared with the "list" aggregate callbacks
template<typename INPUT_TYPE>
struct QuantileState : ListAggState {
  using InputType = INPUT_TYPE;
  using CursorType = QuantileCursor<INPUT_TYPE>;

  // Window Quantile State (only used for window execution)
  std::unique_ptr<QuantileWindowTree<INPUT_TYPE>> window_tree;
  std::unique_ptr<WindowQuantileState<INPUT_TYPE>> window_state;
  std::unique_ptr<CursorType> window_cursor;

  WindowQuantileState<INPUT_TYPE>& GetOrCreateWindowState() {
    if (!window_state) {
      window_state = std::make_unique<WindowQuantileState<INPUT_TYPE>>();
    }
    return *window_state;
  }

  CursorType& GetOrCreateWindowCursor(const WindowPartitionInput& partition) {
    if (!window_cursor) {
      window_cursor = std::make_unique<CursorType>(partition);
    }
    return *window_cursor;
  }
};

template<typename INPUT_TYPE>
struct QuantileFrames {
  using State = QuantileState<INPUT_TYPE>;
  using Tree = QuantileSortTree<INPUT_TYPE>;

  QuantileFrames(const WindowPartitionInput& partition,
                 const const_data_ptr_t g_state, const data_ptr_t l_state,
                 const std::span<const SubFrames> batch, const idx_t selects)
    : partition(partition),
      batch(batch),
      data(
        reinterpret_cast<State*>(l_state)->GetOrCreateWindowCursor(partition)),
      included(partition.filter_mask, data),
      updated(reinterpret_cast<State*>(l_state)->GetOrCreateWindowState()),
      tree(reinterpret_cast<const State*>(g_state)->window_tree->ForBatch(
        partition, batch, selects, updated.prevs)) {}

  template<typename CONSUMER>
  IRS_FORCE_INLINE void ForEach(ValidityMask& validity, CONSUMER&& consume) {
    if (const auto* const sorted = tree) {
      typename Tree::Ranges ranges;
      ForEach(
        validity, consume,
        [&](const SubFrames& frames)
          IRS_FORCE_INLINE { return sorted->FrameRanges(frames, ranges); },
        [&](const SubFrames& frames, const auto& ranks) IRS_FORCE_INLINE {
          return sorted->SelectValues(data, ranges, frames.size(), ranks);
        });
    } else {
      ForEach(
        validity, consume,
        [&](const SubFrames& frames) IRS_FORCE_INLINE {
          updated.UpdateFrames(partition, data, included, frames);
          return updated.values.Size();
        },
        [&](const SubFrames&, const auto& ranks)
          IRS_FORCE_INLINE { return updated.SelectValues(ranks); });
    }
  }

  template<typename CONSUMER, typename COUNT, typename SELECT>
  IRS_FORCE_INLINE void ForEach(ValidityMask& validity, CONSUMER& consume,
                                const COUNT& count_values,
                                const SELECT& select_values) {
    const auto rows = batch;
    for (idx_t row = 0; row < rows.size(); ++row) {
      const auto& frames = rows[row];
      if (const idx_t count = count_values(frames)) {
        consume(row, count, [&](const auto& ranks) IRS_FORCE_INLINE {
          return select_values(frames, ranks);
        });
      } else {
        validity.Set(row, false);
      }
    }
  }

  const WindowPartitionInput& partition;
  const std::span<const SubFrames> batch;
  QuantileCursor<INPUT_TYPE>& data;
  QuantileIncluded<INPUT_TYPE> included;
  WindowQuantileState<INPUT_TYPE>& updated;
  const Tree* const tree;
};

template<typename INPUT_TYPE, typename TARGET_TYPE, bool DISCRETE,
         typename RESULT_TYPE, typename SELECT>
IRS_FORCE_INLINE TARGET_TYPE
SelectQuantile(const QuantileInterpolator<DISCRETE, RESULT_TYPE>& interp,
               const SELECT& select, Vector& result) {
  const auto extract = [&](const auto& values) IRS_FORCE_INLINE {
    return interp.template Extract<INPUT_TYPE, TARGET_TYPE>(values.data(),
                                                            result);
  };
  if constexpr (!DISCRETE) {
    if (interp.upper != interp.lower) {
      return extract(select(RankWithNext(interp.lower)));
    }
  }
  return extract(select(std::array{interp.lower}));
}

//===--------------------------------------------------------------------===//
// Quantile State Export
//===--------------------------------------------------------------------===//
inline Value QuantileParameterValue(const QuantileBindData& bind_data,
                                    const LogicalType& type) {
  std::vector<Value> parameters;
  parameters.reserve(bind_data.quantiles.size());
  for (const auto& quantile : bind_data.quantiles) {
    parameters.push_back(
      Value::DOUBLE(bind_data.desc ? -quantile.part : quantile.part));
  }
  if (type.id() == LogicalTypeId::LIST) {
    return Value::LIST(LogicalType::DOUBLE, std::move(parameters));
  }
  SDB_ASSERT(parameters.size() == 1);
  return std::move(parameters[0]);
}

template<typename STATE,
         typename STATE_FIELD = StateListType<StateInputType<0>>>
AggregateStateLayout QuantileStateLayout(AggregateLayoutInput& input) {
  auto& function = input.function;
  AggregateStateLayout layout;
  if (function.GetReturnType().IsAggregateState()) {
    // the function has been modified for state export (see
    // ExportAggregateFunction::SetStateExport) - its return type IS the state
    // type already
    layout.type = function.GetReturnType();
  } else {
    layout.type = LogicalType::LIST(function.GetArguments()[0]);
  }
  layout.total_state_size = AlignValue<idx_t>(sizeof(STATE));
  layout.field = BuildStateField<STATE_FIELD>();
  layout.field.reject_null_elements = true;
  AggregateStateField::PopulateListFunctions(layout.type, layout.field);
  if (function.GetArguments().size() == 2) {
    // the quantile parameter must be a constant at bind time (BindQuantile
    // folds it into the bind data) - record its value so that re-binding the
    // exported state can supply it median and mad have no parameter argument
    // (their binds create the quantile themselves) and skip this
    auto& bind_data = downCast<QuantileBindData>(*input.bind_data);
    layout.constant_parameters.emplace(
      1, QuantileParameterValue(bind_data, function.GetArguments()[1]));
  }
  return layout;
}

}  // namespace duckdb
