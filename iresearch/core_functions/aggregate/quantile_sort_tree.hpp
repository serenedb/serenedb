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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>
#include <stdlib.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/interpolate.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/core_functions/aggregate/quantile_helpers.hpp"
#include "iresearch/function/window/window_collection.hpp"
#include "iresearch/function/window/window_merge_sort_tree.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/system_compiler.hpp"
#include "iresearch/utils/wavelet_matrix.hpp"

namespace duckdb {

// Paged access
template<typename INPUT_TYPE>
struct QuantileCursor {
  explicit QuantileCursor(const WindowPartitionInput& partition)
    : inputs(*partition.inputs) {
    // the quantile parameter is folded into the bind data by the bind, but
    // stays part of the expression tree - only the leading input column is
    // paged in
    D_ASSERT(!partition.column_ids.empty());
    std::vector<column_t> input_ids{partition.column_ids[0]};
    inputs.InitializeScan(scan, input_ids);
    inputs.InitializeScanChunk(scan, page);

    D_ASSERT(!partition.all_valid.empty());
    cannot_have_null = partition.all_valid[0];
  }

  inline sel_t RowOffset(idx_t row_idx) const {
    D_ASSERT(RowIsVisible(row_idx));
    return UnsafeNumericCast<sel_t>(row_idx - scan.current_row_index);
  }

  inline bool RowIsVisible(idx_t row_idx) const {
    return (row_idx < scan.next_row_index && scan.current_row_index <= row_idx);
  }

  inline idx_t Seek(idx_t row_idx) {
    if (!RowIsVisible(row_idx)) {
      inputs.Seek(row_idx, scan, page);
      data = FlatVector::GetData<INPUT_TYPE>(page.data[0]);
      validity = &FlatVector::ValidityMutable(page.data[0]);
    }
    return RowOffset(row_idx);
  }

  inline const INPUT_TYPE& operator[](idx_t row_idx) {
    const auto offset = Seek(row_idx);
    return data[offset];
  }

  inline bool RowIsValid(idx_t row_idx) {
    const auto offset = Seek(row_idx);
    return validity->RowIsValid(offset);
  }

  inline bool CannotHaveNull() { return cannot_have_null; }

  //! Windowed paging
  const ColumnDataCollection& inputs;
  //! The state used for reading the collection on this thread
  ColumnDataScanState scan;
  //! The data chunk paged into into
  DataChunk page;
  //! The data pointer
  const INPUT_TYPE* data = nullptr;
  //! The validity mask
  const ValidityMask* validity = nullptr;
  //! Paged chunks do not track this but it is really necessary for performance
  bool cannot_have_null;
};

// Direct access
template<typename T>
struct QuantileDirect {
  using INPUT_TYPE = T;
  using RESULT_TYPE = T;

  inline const INPUT_TYPE& operator()(const INPUT_TYPE& x) const {
    return x;  // NOLINT
  }
};

// Accessed comparison
template<typename ACCESSOR>
struct QuantileCompare {
  using INPUT_TYPE = typename ACCESSOR::INPUT_TYPE;
  const ACCESSOR& accessor_l;
  const ACCESSOR& accessor_r;
  const bool desc;

  // Single cursor for linear operations
  explicit QuantileCompare(const ACCESSOR& accessor, bool desc_p)
    : accessor_l(accessor), accessor_r(accessor), desc(desc_p) {}

  // Independent cursors for sorting
  explicit QuantileCompare(const ACCESSOR& accessor_l,
                           const ACCESSOR& accessor_r, bool desc_p)
    : accessor_l(accessor_l), accessor_r(accessor_r), desc(desc_p) {}

  inline bool operator()(const INPUT_TYPE& lhs, const INPUT_TYPE& rhs) const {
    const auto lval = accessor_l(lhs);
    const auto rval = accessor_r(rhs);

    return desc ? LessThan::Operation(rval, lval)
                : LessThan::Operation(lval, rval);
  }
};

struct QuantileCast {
  template<typename INPUT_TYPE, typename TARGET_TYPE>
  static inline TARGET_TYPE Operation(const INPUT_TYPE& src, Vector& result) {
    return Cast::Operation<INPUT_TYPE, TARGET_TYPE>(src);
  }
};

template<>
interval_t QuantileCast::Operation(const dtime_t& src, Vector& result);
template<>
inline dtime_t QuantileCast::Operation(const dtime_tz_t& src, Vector&) {
  return dtime_t(src.utc_micros());
}
template<>
string_t QuantileCast::Operation(const string_t& src, Vector& result);

// Continuous interpolation
template<bool DISCRETE>
struct QuantileInterpolator {
  QuantileInterpolator(const QuantileValue& q, const idx_t n_p,
                       const bool desc_p)
    : desc(desc_p),
      RN((double)(n_p - 1) * q.dbl),
      FRN(ExactNumericCast<idx_t>(floor(RN))),
      CRN(ExactNumericCast<idx_t>(ceil(RN))),
      begin(0),
      end(n_p) {}

  template<typename INPUT_TYPE, typename TARGET_TYPE,
           typename ACCESSOR = QuantileDirect<INPUT_TYPE>>
  TARGET_TYPE Interpolate(INPUT_TYPE lidx, INPUT_TYPE hidx, Vector& result,
                          const ACCESSOR& accessor) const {
    using ACCESS_TYPE = typename ACCESSOR::RESULT_TYPE;
    if (lidx == hidx) {
      return QuantileCast::Operation<ACCESS_TYPE, TARGET_TYPE>(accessor(lidx),
                                                               result);
    } else {
      auto lo = QuantileCast::Operation<ACCESS_TYPE, TARGET_TYPE>(
        accessor(lidx), result);
      auto hi = QuantileCast::Operation<ACCESS_TYPE, TARGET_TYPE>(
        accessor(hidx), result);
      return InterpolateOperator::Operation<TARGET_TYPE>(lo, RN - FRN, hi);
    }
  }

  template<typename INPUT_TYPE, typename TARGET_TYPE,
           typename ACCESSOR = QuantileDirect<INPUT_TYPE>>
  TARGET_TYPE Operation(INPUT_TYPE* v_t, Vector& result,
                        const ACCESSOR& accessor = ACCESSOR()) const {
    using ACCESS_TYPE = typename ACCESSOR::RESULT_TYPE;
    QuantileCompare<ACCESSOR> comp(accessor, desc);
    if (CRN == FRN) {
      std::nth_element(v_t + begin, v_t + FRN, v_t + end, comp);
      return QuantileCast::Operation<ACCESS_TYPE, TARGET_TYPE>(
        accessor(v_t[FRN]), result);
    } else {
      std::nth_element(v_t + begin, v_t + FRN, v_t + end, comp);
      std::nth_element(v_t + FRN, v_t + CRN, v_t + end, comp);
      auto lo = QuantileCast::Operation<ACCESS_TYPE, TARGET_TYPE>(
        accessor(v_t[FRN]), result);
      auto hi = QuantileCast::Operation<ACCESS_TYPE, TARGET_TYPE>(
        accessor(v_t[CRN]), result);
      return InterpolateOperator::Operation<TARGET_TYPE>(lo, RN - FRN, hi);
    }
  }

  template<typename INPUT_TYPE, typename TARGET_TYPE>
  inline TARGET_TYPE Extract(const INPUT_TYPE* dest, Vector& result) const {
    if (CRN == FRN) {
      return QuantileCast::Operation<INPUT_TYPE, TARGET_TYPE>(dest[0], result);
    } else {
      auto lo =
        QuantileCast::Operation<INPUT_TYPE, TARGET_TYPE>(dest[0], result);
      auto hi =
        QuantileCast::Operation<INPUT_TYPE, TARGET_TYPE>(dest[1], result);
      return InterpolateOperator::Operation<TARGET_TYPE>(lo, RN - FRN, hi);
    }
  }

  const bool desc;
  const double RN;
  const idx_t FRN;
  const idx_t CRN;

  idx_t begin;
  idx_t end;
};

// Discrete "interpolation"
template<>
struct QuantileInterpolator<true> {
  static inline idx_t Index(const QuantileValue& q, const idx_t n) {
    const auto floored = [&]() -> idx_t {
      switch (q.val.type().id()) {
        case LogicalTypeId::DECIMAL: {
          // Integer arithmetic for accuracy
          const auto integral = q.integral;
          const auto scaling = q.scaling;
          const auto scaled_q =
            DecimalMultiplyOverflowCheck::Operation<hugeint_t, hugeint_t,
                                                    hugeint_t>(
              Hugeint::Convert(n), integral);
          const auto scaled_n =
            DecimalMultiplyOverflowCheck::Operation<hugeint_t, hugeint_t,
                                                    hugeint_t>(
              Hugeint::Convert(n), scaling);
          return Cast::Operation<hugeint_t, idx_t>((scaled_n - scaled_q) /
                                                   scaling);
        }
        default:
          const auto scaled_q = double(n) * q.dbl;
          return LossyNumericCast<idx_t>(floor(double(n) - scaled_q));
      }
    }();

    return std::max<idx_t>(1, n - floored) - 1;
  }

  QuantileInterpolator(const QuantileValue& q, const idx_t n_p, bool desc_p)
    : desc(desc_p), FRN(Index(q, n_p)), CRN(FRN), begin(0), end(n_p) {}

  template<typename INPUT_TYPE, typename TARGET_TYPE,
           typename ACCESSOR = QuantileDirect<INPUT_TYPE>>
  TARGET_TYPE Interpolate(INPUT_TYPE lidx, INPUT_TYPE hidx, Vector& result,
                          const ACCESSOR& accessor) const {
    using ACCESS_TYPE = typename ACCESSOR::RESULT_TYPE;
    return QuantileCast::Operation<ACCESS_TYPE, TARGET_TYPE>(accessor(lidx),
                                                             result);
  }

  template<typename INPUT_TYPE, typename ACCESSOR = QuantileDirect<INPUT_TYPE>>
  typename ACCESSOR::RESULT_TYPE InterpolateInternal(
    INPUT_TYPE* v_t, const ACCESSOR& accessor = ACCESSOR()) const {
    QuantileCompare<ACCESSOR> comp(accessor, desc);
    std::nth_element(v_t + begin, v_t + FRN, v_t + end, comp);
    return accessor(v_t[FRN]);
  }

  template<typename INPUT_TYPE, typename TARGET_TYPE,
           typename ACCESSOR = QuantileDirect<INPUT_TYPE>>
  TARGET_TYPE Operation(INPUT_TYPE* v_t, Vector& result,
                        const ACCESSOR& accessor = ACCESSOR()) const {
    using ACCESS_TYPE = typename ACCESSOR::RESULT_TYPE;
    return QuantileCast::Operation<ACCESS_TYPE, TARGET_TYPE>(
      InterpolateInternal(v_t, accessor), result);
  }

  template<typename INPUT_TYPE, typename TARGET_TYPE>
  TARGET_TYPE Extract(const INPUT_TYPE* dest, Vector& result) const {
    return QuantileCast::Operation<INPUT_TYPE, TARGET_TYPE>(dest[0], result);
  }

  const bool desc;
  const idx_t FRN;
  const idx_t CRN;

  idx_t begin;
  idx_t end;
};

template<typename INPUT_TYPE>
struct QuantileIncluded {
  using CURSOR_TYPE = QuantileCursor<INPUT_TYPE>;

  inline explicit QuantileIncluded(const ValidityMask& fmask_p,
                                   CURSOR_TYPE& dmask_p)
    : fmask(fmask_p), dmask(dmask_p) {}

  inline bool operator()(const idx_t& idx) {
    return fmask.RowIsValid(idx) && dmask.RowIsValid(idx);
  }

  inline bool CannotHaveNull() {
    return fmask.CannotHaveNull() && dmask.CannotHaveNull();
  }
  inline bool AllValid() { return CannotHaveNull(); }

  const ValidityMask& fmask;
  CURSOR_TYPE& dmask;
};

template<typename T>
class QuantileIndexTree : public WindowMergeSortTree {
 public:
  static constexpr bool kKeepsValues = !std::is_same_v<T, string_t>;
  static constexpr idx_t kMaxFrames = 3;
  using Range = irs::WaveletMatrix::Range;
  using Ranges = std::array<Range, kMaxFrames>;

  QuantileIndexTree(const WindowPartitionInput& partition,
                    const std::vector<BoundOrderByNode>& orders,
                    const std::vector<column_t>& sort_idx)
    : WindowMergeSortTree(partition.context.client, orders, sort_idx,
                          partition.count),
      rows(partition.count),
      inputs(*partition.inputs),
      input_ids{partition.column_ids[0]},
      filter_mask(partition.filter_mask),
      filtered(partition.filter_mask.CanHaveNull() || !partition.all_valid[0]) {
    if (filtered) {
      included = irs::RankBitVector(rows);
    }
    const auto threads =
      std::max<idx_t>(TaskScheduler::QueryThreads(partition.context.client), 1);
    const auto sinks =
      std::min(threads, std::max<idx_t>(inputs.ChunkCount() / kSinkChunks, 1));
    for (idx_t sink = 0; sink < sinks; ++sink) {
      slots.push_back(GetLocalState(partition.context));
    }
    absl::MutexLock guard(build_lock);
    task_count = slots.size();
  }

  std::unique_ptr<LocalSinkState> GetLocalState(
    ExecutionContext& context) final;

  bool Narrow() const { return scan_types.back() == LogicalType::INTEGER; }

  idx_t MeasurePayloadBlocks() final {
    const auto count = sorted->Count();
    if (Narrow()) {
      rows32 = std::make_unique_for_overwrite<uint32_t[]>(count);
    } else {
      rows64 = std::make_unique_for_overwrite<uint64_t[]>(count);
    }
    if constexpr (kKeepsValues) {
      values = std::make_unique_for_overwrite<T[]>(count);
    }
    return count;
  }

  idx_t RowAt(idx_t rank) const { return rows32 ? rows32[rank] : rows64[rank]; }

  void Finished() final {
    const auto count = sorted->Count();
    WindowMergeSortTree::Finished();
    if (count == rows) {
      included = {};
    }
    wavelet =
      irs::WaveletMatrix(count, count > 1 ? std::bit_width(count - 1) : 0);
    if (Narrow()) {
      Allocate(ranks32, scratch32, count);
    } else {
      Allocate(ranks64, scratch64, count);
    }
    chunk_zeros.resize((count + kBuildChunk - 1) / kBuildChunk);
  }

  void Build(ExecutionContext& context, InterruptState& interrupt) {
    while (!built.load(std::memory_order_acquire)) {
      BuildTask task;
      if (!ClaimBuildTask(context.client, task)) {
        continue;
      }
      switch (task.stage) {
        case BuildStage::SINK:
          Sink(context, interrupt, task.chunk);
          break;
        case BuildStage::SORT:
          downCast<WindowMergeSortTreeLocalState>(*slots[task.chunk])
            .Finalize(context, interrupt);
          break;
        default:
          if (Narrow()) {
            RunBuildTask(task, rows32, ranks32, scratch32);
          } else {
            RunBuildTask(task, rows64, ranks64, scratch64);
          }
          break;
      }
      CompleteBuildTask(task);
    }
  }

  idx_t FrameRanges(const SubFrames& frames, Ranges& ranges) const {
    D_ASSERT(frames.size() <= kMaxFrames);
    idx_t count = 0;
    for (idx_t f = 0; f < frames.size(); ++f) {
      const auto& frame = frames[f];
      if (included.Size()) {
        ranges[f] = {included.Rank1(frame.start), included.Rank1(frame.end)};
      } else {
        ranges[f] = {frame.start, frame.end};
      }
      count += ranges[f].end - ranges[f].begin;
    }
    return count;
  }

  const idx_t rows;
  irs::RankBitVector included;
  irs::WaveletMatrix wavelet;
  std::unique_ptr<T[]> values;
  std::unique_ptr<uint32_t[]> rows32;
  std::unique_ptr<uint64_t[]> rows64;

 private:
  static constexpr idx_t kBuildChunk = irs::RankBitVector::kLineBits * 256;
  static constexpr idx_t kSinkChunks = 16;

  enum class BuildStage : uint8_t {
    SINK,
    SORT,
    SCATTER,
    COUNT,
    PARTITION,
  };

  struct BuildTask {
    BuildStage stage;
    idx_t level;
    idx_t chunk;
  };

  template<typename E>
  void Allocate(std::unique_ptr<E[]>& ranks, std::unique_ptr<E[]>& scratch,
                const idx_t count) {
    ranks = std::make_unique_for_overwrite<E[]>(count);
    scratch = std::make_unique_for_overwrite<E[]>(count);
  }

  void Sink(ExecutionContext& context, InterruptState& interrupt,
            const idx_t task) {
    auto& slot = downCast<WindowMergeSortTreeLocalState>(*slots[task]);
    const auto chunks = inputs.ChunkCount();
    const auto begin = task * chunks / slots.size();
    const auto end = (task + 1) * chunks / slots.size();
    WindowCollectionChunkScanner scanner(inputs, input_ids, begin);
    SelectionVector filter_sel(STANDARD_VECTOR_SIZE);
    for (auto chunk = begin; chunk < end && scanner.Scan(); ++chunk) {
      auto& input = scanner.chunk;
      const auto row_idx = scanner.state.current_row_index;
      if (!filtered) {
        slot.Sink(context, input, row_idx, nullptr, 0, interrupt);
        continue;
      }
      const auto& validity = FlatVector::Validity(input.data[0]);
      idx_t selected = 0;
      for (sel_t i = 0; i < input.size(); ++i) {
        if (filter_mask.RowIsValid(row_idx + i) && validity.RowIsValid(i)) {
          filter_sel[selected++] = i;
          included.Set(row_idx + i);
        }
      }
      slot.Sink(context, input, row_idx, filter_sel, selected, interrupt);
    }
  }

  bool HasBuildTask() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(build_lock) {
    return built.load(std::memory_order_relaxed) || next_task < task_count;
  }

  bool ClaimBuildTask(ClientContext& client, BuildTask& task) {
    absl::MutexLock guard(build_lock);
    while (!build_lock.AwaitWithTimeout(
      absl::Condition(this, &QuantileIndexTree::HasBuildTask),
      absl::Milliseconds(10))) {
      client.InterruptCheck();
    }
    if (built.load(std::memory_order_relaxed)) {
      return false;
    }
    task = {stage, level, next_task++};
    return true;
  }

  template<typename E>
  void RunBuildTask(const BuildTask& task,
                    const std::unique_ptr<E[]>& sorted_rows,
                    std::unique_ptr<E[]>& ranks,
                    std::unique_ptr<E[]>& scratch) {
    const auto count = wavelet.Size();
    const auto begin = task.chunk * kBuildChunk;
    const auto end = std::min<idx_t>(begin + kBuildChunk, count);
    auto current = task.level % 2 ? scratch.get() : ranks.get();
    switch (task.stage) {
      case BuildStage::SCATTER:
        for (auto rank = begin; rank < end; ++rank) {
          const idx_t row = sorted_rows[rank];
          ranks[included.Size() ? included.Rank1(row) : row] =
            UnsafeNumericCast<E>(rank);
        }
        break;
      case BuildStage::COUNT:
        chunk_zeros[task.chunk] =
          wavelet.CountZeros(task.level, current, begin, end);
        break;
      case BuildStage::PARTITION:
        wavelet.Partition(task.level, current,
                          task.level % 2 ? ranks.get() : scratch.get(), begin,
                          end, chunk_zeros[task.chunk]);
        break;
      default:
        SDB_UNREACHABLE();
    }
  }

  void CompleteBuildTask(const BuildTask& task) {
    absl::MutexLock guard(build_lock);
    if (task.stage != stage ||
        (stage != BuildStage::SORT && ++tasks_done < task_count)) {
      return;
    }
    tasks_done = 0;
    next_task = 0;
    switch (stage) {
      case BuildStage::SINK:
        if (filtered) {
          included.Finish();
        }
        stage = BuildStage::SORT;
        return;
      case BuildStage::SORT:
        stage = BuildStage::SCATTER;
        task_count = chunk_zeros.size();
        break;
      case BuildStage::SCATTER:
        stage = BuildStage::COUNT;
        if constexpr (kKeepsValues) {
          rows32.reset();
          rows64.reset();
        }
        break;
      case BuildStage::COUNT: {
        idx_t zeros = 0;
        for (auto& chunk : chunk_zeros) {
          zeros += std::exchange(chunk, zeros);
        }
        wavelet.SetZeros(level, zeros);
        stage = BuildStage::PARTITION;
        return;
      }
      case BuildStage::PARTITION:
        stage = BuildStage::COUNT;
        ++level;
        break;
    }
    if (!task_count ||
        (stage == BuildStage::COUNT && level == wavelet.Levels())) {
      ranks32.reset();
      ranks64.reset();
      scratch32.reset();
      scratch64.reset();
      built.store(true, std::memory_order_release);
    }
  }

  const ColumnDataCollection& inputs;
  const std::vector<column_t> input_ids;
  const ValidityMask& filter_mask;
  const bool filtered;
  std::vector<std::unique_ptr<LocalSinkState>> slots;
  absl::Mutex build_lock;
  std::atomic<bool> built{false};
  BuildStage stage ABSL_GUARDED_BY(build_lock) = BuildStage::SINK;
  idx_t level ABSL_GUARDED_BY(build_lock) = 0;
  idx_t task_count ABSL_GUARDED_BY(build_lock) = 0;
  idx_t next_task ABSL_GUARDED_BY(build_lock) = 0;
  idx_t tasks_done ABSL_GUARDED_BY(build_lock) = 0;
  std::vector<idx_t> chunk_zeros;
  std::unique_ptr<uint32_t[]> ranks32;
  std::unique_ptr<uint64_t[]> ranks64;
  std::unique_ptr<uint32_t[]> scratch32;
  std::unique_ptr<uint64_t[]> scratch64;
};

template<typename T>
class QuantileIndexTreeLocalState : public WindowMergeSortTreeLocalState {
 public:
  QuantileIndexTreeLocalState(ExecutionContext& context,
                              QuantileIndexTree<T>& quantile_tree)
    : WindowMergeSortTreeLocalState(context, quantile_tree),
      quantile_tree(quantile_tree) {}

  void BuildLeaves() final {
    auto& collection = *window_tree.sorted;
    if (!collection.Count()) {
      return;
    }
    const auto [block_begin, block_end] = LeafBlocks();
    std::vector<column_t> scan_ids{0, window_tree.scan_cols.size() - 1};
    WindowCollectionChunkScanner scanner(collection, scan_ids, block_begin);
    auto& tree = quantile_tree;
    auto rank = scanner.Scanned();
    for (auto block = block_begin; block < block_end && scanner.Scan();
         ++block) {
      const auto count = scanner.chunk.size();
      if (tree.Narrow()) {
        absl::c_copy(
          std::span{FlatVector::GetData<int32_t>(scanner.chunk.data[1]), count},
          tree.rows32.get() + rank);
      } else {
        absl::c_copy(
          std::span{FlatVector::GetData<int64_t>(scanner.chunk.data[1]), count},
          tree.rows64.get() + rank);
      }
      if constexpr (QuantileIndexTree<T>::kKeepsValues) {
        absl::c_copy(
          std::span{FlatVector::GetData<T>(scanner.chunk.data[0]), count},
          tree.values.get() + rank);
      }
      rank += count;
    }
  }

  QuantileIndexTree<T>& quantile_tree;
};

template<typename T>
std::unique_ptr<LocalSinkState> QuantileIndexTree<T>::GetLocalState(
  ExecutionContext& context) {
  return std::make_unique<QuantileIndexTreeLocalState<T>>(context, *this);
}

template<typename INPUT_TYPE>
struct QuantileSortTree {
  std::unique_ptr<QuantileIndexTree<INPUT_TYPE>> index_tree;

  QuantileSortTree(AggregateInputData& aggr_input_data,
                   const WindowPartitionInput& partition) {
    // only the leading input column is sorted on - see QuantileCursor
    D_ASSERT(!partition.column_ids.empty());
    const auto& type = partition.inputs->Types()[partition.column_ids[0]];

    // Sort on the single argument
    auto& bind_data = downCast<QuantileBindData>(*aggr_input_data.bind_data);
    auto order_expr = std::make_unique<BoundConstantExpression>(Value(type));
    auto order_type =
      bind_data.desc ? OrderType::DESCENDING : OrderType::ASCENDING;
    BoundOrderModifier order_bys;
    order_bys.orders.emplace_back(BoundOrderByNode(
      order_type, OrderByNullType::NULLS_LAST, std::move(order_expr)));
    std::vector<column_t> sort_idx(1, 0);
    index_tree = std::make_unique<QuantileIndexTree<INPUT_TYPE>>(
      partition, order_bys.orders, sort_idx);
  }

  using Ranges = typename QuantileIndexTree<INPUT_TYPE>::Ranges;

  idx_t FrameRanges(const WindowPartitionInput& partition,
                    const SubFrames& frames, Ranges& ranges) const {
    index_tree->Build(partition.context, partition.interrupt_state);
    return index_tree->FrameRanges(frames, ranges);
  }

  idx_t FrameSize(const WindowPartitionInput& partition,
                  const SubFrames& frames) const {
    Ranges ranges;
    return FrameRanges(partition, frames, ranges);
  }

  template<size_t M>
  std::array<INPUT_TYPE, M> SelectValues(
    QuantileCursor<INPUT_TYPE>& data, const Ranges& ranges, idx_t count,
    const std::array<idx_t, M>& ranks) const {
    const auto positions = index_tree->wavelet.Select(ranges, count, ranks);
    std::array<INPUT_TYPE, M> values;
    for (idx_t m = 0; m < M; ++m) {
      if constexpr (QuantileIndexTree<INPUT_TYPE>::kKeepsValues) {
        values[m] = index_tree->values[positions[m]];
      } else {
        values[m] = data[index_tree->RowAt(positions[m])];
      }
    }
    return values;
  }

  template<typename RESULT_TYPE, bool DISCRETE>
  RESULT_TYPE WindowScalar(QuantileCursor<INPUT_TYPE>& data,
                           const SubFrames& frames, const idx_t n,
                           Vector& result, const QuantileValue& q) const {
    D_ASSERT(n > 0);
    QuantileInterpolator<DISCRETE> interp(q, n, false);
    Ranges ranges;
    index_tree->FrameRanges(frames, ranges);
    std::array<INPUT_TYPE, 2> dest;
    if (interp.CRN == interp.FRN) {
      dest[0] =
        SelectValues(data, ranges, frames.size(), std::array{interp.FRN})[0];
    } else {
      dest = SelectValues(data, ranges, frames.size(),
                          std::array{interp.FRN, interp.CRN});
    }
    return interp.template Extract<INPUT_TYPE, RESULT_TYPE>(dest.data(),
                                                            result);
  }
};

}  // namespace duckdb
