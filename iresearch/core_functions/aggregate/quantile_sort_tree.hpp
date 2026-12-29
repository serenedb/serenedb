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

#include <stdlib.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <memory>
#include <numeric>
#include <tuple>
#include <type_traits>

#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/interpolate.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/core_functions/aggregate/quantile_helpers.hpp"
#include "iresearch/function/window/window_collection.hpp"
#include "iresearch/function/window/window_counted_rows.hpp"
#include "iresearch/function/window/window_index_sort.hpp"
#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/utils/containers/free_memory.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/ordering/select.hpp"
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
  const ACCESSOR& accessor;
  const bool desc;

  QuantileCompare(const ACCESSOR& accessor, bool desc)
    : accessor(accessor), desc(desc) {}

  inline bool operator()(const INPUT_TYPE& lhs, const INPUT_TYPE& rhs) const {
    const auto lval = accessor(lhs);
    const auto rval = accessor(rhs);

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
  QuantileInterpolator(const QuantileValue& q, const idx_t n)
    : RN((double)(n - 1) * q.dbl),
      FRN(ExactNumericCast<idx_t>(floor(RN))),
      CRN(ExactNumericCast<idx_t>(ceil(RN))) {}

  template<typename INPUT_TYPE, typename TARGET_TYPE>
  TARGET_TYPE Extract(const INPUT_TYPE* dest, Vector& result) const {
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

  const double RN;
  const idx_t FRN;
  const idx_t CRN;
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

  QuantileInterpolator(const QuantileValue& q, const idx_t n)
    : FRN(Index(q, n)), CRN(FRN) {}

  template<typename INPUT_TYPE, typename TARGET_TYPE>
  TARGET_TYPE Extract(const INPUT_TYPE* dest, Vector& result) const {
    return QuantileCast::Operation<INPUT_TYPE, TARGET_TYPE>(dest[0], result);
  }

  const idx_t FRN;
  const idx_t CRN;
};

template<typename INTERPOLATOR, typename INPUT_TYPE,
         typename ACCESSOR = QuantileDirect<INPUT_TYPE>>
const INPUT_TYPE* SelectInPlace(INPUT_TYPE* values, const idx_t begin,
                                const idx_t count, const INTERPOLATOR& interp,
                                const bool desc,
                                const ACCESSOR& accessor = ACCESSOR()) {
  const QuantileCompare<ACCESSOR> comp(accessor, desc);
  irs::ordering::Select(values + begin, count - begin, interp.FRN - begin,
                        comp);
  if (interp.CRN != interp.FRN) {
    std::iter_swap(values + interp.CRN,
                   std::min_element(values + interp.CRN, values + count, comp));
  }
  return values + interp.FRN;
}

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
class QuantileSortTree final : public WindowIndexSort {
 public:
  static constexpr idx_t kMaxFrames = 3;
  using Range = irs::WaveletMatrix::Range;
  using Ranges = std::array<Range, kMaxFrames>;

  QuantileSortTree(const AggregateInputData& aggr_input_data,
                   const WindowPartitionInput& partition)
    : WindowIndexSort(partition.context.client,
                      Orders(aggr_input_data, partition), {0}, partition.count),
      inputs(*partition.inputs),
      input_ids{partition.column_ids[0]},
      filter_mask(partition.filter_mask),
      filtered(partition.filter_mask.CanHaveNull() || !partition.all_valid[0]),
      sink_tasks(std::min(
        threads, std::max<idx_t>(inputs.ChunkCount() / kSinkChunks, 1))),
      build_steps(LevelStep(std::bit_width(partition.count)) + 1) {
    if (filtered) {
      included = irs::RankBitVector(partition.count, allocator);
    }
  }

  void Build(ExecutionContext& context, InterruptState& interrupt) {
    if (built.load(std::memory_order_acquire)) {
      return;
    }
    build_steps.Run(SINK, sink_tasks,
                    [&](const idx_t task) { Sink(context, interrupt, task); });
    build_steps.Run(INCLUDE, 1, [&](idx_t) {
      if (filtered) {
        included.Finish();
      }
    });
    Finalize(context, interrupt);
    ResolveIndex([&]<typename E> {
      BuildWavelet(context.client, std::get<Ranks<E>>(ranks));
    });
  }

  idx_t FrameRanges(std::span<const FrameBounds> frames, Ranges& ranges) const {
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

  template<size_t M>
  std::array<T, M> SelectValues(QuantileCursor<T>& data, const Ranges& ranges,
                                const idx_t count,
                                const std::array<idx_t, M>& order) const {
    const auto positions = wavelet.Select(ranges, count, order);
    std::array<T, M> selected;
    for (idx_t m = 0; m < M; ++m) {
      if constexpr (kKeepsValues) {
        selected[m] = values[positions[m]];
      } else {
        selected[m] = data[RowAt(positions[m])];
      }
    }
    return selected;
  }

  template<typename RESULT_TYPE, bool DISCRETE>
  RESULT_TYPE WindowScalar(QuantileCursor<T>& data, const Ranges& ranges,
                           const idx_t count, const idx_t n, Vector& result,
                           const QuantileValue& q) const {
    D_ASSERT(n > 0);
    QuantileInterpolator<DISCRETE> interp(q, n);
    std::array<T, 2> dest;
    if (interp.CRN == interp.FRN) {
      dest[0] = SelectValues(data, ranges, count, std::array{interp.FRN})[0];
    } else {
      dest =
        SelectValues(data, ranges, count, std::array{interp.FRN, interp.CRN});
    }
    return interp.template Extract<T, RESULT_TYPE>(dest.data(), result);
  }

 private:
  static constexpr bool kKeepsValues = !std::is_same_v<T, string_t>;
  static constexpr idx_t kBuildChunk = irs::RankBitVector::kLineBits * 256;
  static constexpr idx_t kSinkChunks = 16;

  enum BuildStep : uint8_t {
    SINK,
    INCLUDE,
    SCATTER,
    LEVELS,
  };

  static idx_t LevelStep(const idx_t level) { return LEVELS + 2 * level; }

  template<typename E>
  struct Ranks {
    const E* AtLevel(const idx_t level) const {
      return (level % 2 ? Scratch() : ranks).data();
    }
    E* AfterLevel(const idx_t level) {
      return (level % 2 ? ranks : Scratch()).data();
    }

    auto& Scratch(this auto& self) {
      if constexpr (kKeepsValues) {
        return self.rows;
      } else {
        return self.scratch;
      }
    }

    irs::ScratchVector<E> rows;
    irs::ScratchVector<E> ranks;
    irs::ScratchVector<E> scratch;
  };

  static std::vector<BoundOrderByNode> Orders(
    const AggregateInputData& aggr_input_data,
    const WindowPartitionInput& partition) {
    // only the leading input column is sorted on - see QuantileCursor
    D_ASSERT(!partition.column_ids.empty());
    const auto& type = partition.inputs->Types()[partition.column_ids[0]];
    const auto& bind_data =
      downCast<QuantileBindData>(*aggr_input_data.bind_data);
    std::vector<BoundOrderByNode> orders;
    orders.emplace_back(
      bind_data.desc ? OrderType::DESCENDING : OrderType::ASCENDING,
      OrderByNullType::NULLS_LAST,
      std::make_unique<BoundConstantExpression>(Value(type)));
    return orders;
  }

  idx_t RowAt(const idx_t rank) const {
    return ResolveIndex([&]<typename E> -> idx_t {
      return std::get<Ranks<E>>(ranks).rows[rank];
    });
  }

  void Sink(ExecutionContext& context, InterruptState& interrupt,
            const idx_t task) {
    Local local(context, *this);
    const auto chunks = inputs.ChunkCount();
    const auto begin = task * chunks / sink_tasks;
    const auto end = (task + 1) * chunks / sink_tasks;
    WindowCollectionChunkScanner scanner(inputs, input_ids, begin);
    SelectionVector included_sel(STANDARD_VECTOR_SIZE);
    for (auto chunk = begin; chunk < end && scanner.Scan(); ++chunk) {
      context.client.InterruptCheck();
      auto& input = scanner.chunk;
      const auto row_idx = scanner.state.current_row_index;
      if (!filtered) {
        local.Sink(context, input, row_idx, nullptr, 0, interrupt);
        continue;
      }
      WindowCountedRows counted(input.size());
      counted.KeepValid(filter_mask, row_idx);
      counted.KeepValid(input.data[0]);
      counted.AddTo(included, row_idx);
      const auto selected = counted.Select(included_sel);
      local.Sink(context, input, row_idx, included_sel, selected, interrupt);
    }
  }

  void Allocate(const idx_t count) final {
    if (included.Size() == count) {
      included = {};
    }
    const auto levels = count > 1 ? std::bit_width(count - 1) : 0;
    wavelet = irs::WaveletMatrix(count, levels, allocator);
    for (idx_t level = 0; level < levels; ++level) {
      const auto half = idx_t(1) << (levels - 1 - level);
      wavelet.SetZeros(
        level, count / (2 * half) * half + std::min(count % (2 * half), half));
    }
    chunk_zeros.resize(irs::math::DivCeil64(count, kBuildChunk));
    ResolveIndex([&]<typename E> {
      auto& data = std::get<Ranks<E>>(ranks);
      data.rows = irs::ScratchVector<E>(count, allocator);
      data.ranks = irs::ScratchVector<E>(count, allocator);
      if constexpr (kKeepsValues) {
        values = irs::ScratchVector<T>(count, allocator);
      } else {
        data.scratch = irs::ScratchVector<E>(count, allocator);
      }
    });
  }

  void BuildBlocks(const Blocks& blocks) final {
    ResolveIndex([&]<typename E> {
      CopyColumn<E>(IndexColumn(), blocks,
                    std::get<Ranks<E>>(ranks).rows.data());
    });
    if constexpr (kKeepsValues) {
      CopyColumn<T>(0, blocks, values.data());
    }
  }

  template<typename E>
  void BuildWavelet(ClientContext& client, Ranks<E>& data) {
    const auto levels = wavelet.Levels();
    const auto run = [&](const idx_t step, auto&& build) {
      build_steps.Run(step, chunk_zeros.size(), [&](const idx_t chunk) {
        client.InterruptCheck();
        const auto begin = chunk * kBuildChunk;
        build(chunk, begin,
              std::min<idx_t>(begin + kBuildChunk, wavelet.Size()));
      });
    };
    run(SCATTER, [&](idx_t, const idx_t begin, const idx_t end) {
      irs::Resolve(included.Size() != 0, [&]<bool INCLUDED> {
        const auto rows = data.rows.data();
        const auto by_row = data.ranks.data();
        for (auto rank = begin; rank < end; ++rank) {
          const idx_t row = rows[rank];
          by_row[INCLUDED ? included.Rank1(row) : row] = static_cast<E>(rank);
        }
      });
    });
    for (idx_t level = 0; level < levels; ++level) {
      run(LevelStep(level),
          [&](const idx_t chunk, const idx_t begin, const idx_t end) {
            chunk_zeros[chunk] =
              wavelet.CountZeros(level, data.AtLevel(level), begin, end);
          });
      idx_t counted = 0;
      idx_t zeros_before = 0;
      run(LevelStep(level) + 1,
          [&](const idx_t chunk, const idx_t begin, const idx_t end) {
            zeros_before =
              std::accumulate(chunk_zeros.begin() + counted,
                              chunk_zeros.begin() + chunk, zeros_before);
            counted = chunk;
            wavelet.Partition(level, data.AtLevel(level),
                              data.AfterLevel(level), begin, end, zeros_before);
          });
    }
    build_steps.Run(LevelStep(levels), 1, [&](idx_t) {
      irs::containers::FreeMemory(data.ranks);
      irs::containers::FreeMemory(data.Scratch());
      built.store(true, std::memory_order_release);
    });
  }

  const ColumnDataCollection& inputs;
  const std::vector<column_t> input_ids;
  const ValidityMask& filter_mask;
  const bool filtered;
  const idx_t sink_tasks;
  SharedSteps build_steps;
  std::atomic<bool> built{false};
  irs::RankBitVector included;
  irs::WaveletMatrix wavelet;
  irs::TrackedVector<idx_t> chunk_zeros;
  irs::ScratchVector<T> values;
  std::tuple<Ranks<uint32_t>, Ranks<uint64_t>> ranks;
};

}  // namespace duckdb
