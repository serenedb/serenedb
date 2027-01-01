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

#include <absl/algorithm/container.h>

#include <array>
#include <span>
#include <type_traits>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/abs.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/function/aggregate/holistic/functions.hpp"
#include "server/function/aggregate/quantile_state.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {
namespace {

//===--------------------------------------------------------------------===//
// Median Absolute Deviation
//===--------------------------------------------------------------------===//
template<typename T, typename R, typename MEDIAN_TYPE>
struct MadAccessor {
  using INPUT_TYPE = T;
  using RESULT_TYPE = R;
  const MEDIAN_TYPE& median;
  explicit MadAccessor(const MEDIAN_TYPE& median_p) : median(median_p) {}

  inline RESULT_TYPE operator()(const INPUT_TYPE& input) const {
    const RESULT_TYPE delta = input - UnsafeNumericCast<RESULT_TYPE>(median);
    return TryAbsOperator::Operation<RESULT_TYPE, RESULT_TYPE>(delta);
  }
};

// hugeint_t - double => undefined
template<>
struct MadAccessor<hugeint_t, double, double> {
  using INPUT_TYPE = hugeint_t;
  using RESULT_TYPE = double;
  using MEDIAN_TYPE = double;
  const MEDIAN_TYPE& median;
  explicit MadAccessor(const MEDIAN_TYPE& median_p) : median(median_p) {}
  inline RESULT_TYPE operator()(const INPUT_TYPE& input) const {
    const auto delta = Hugeint::Cast<double>(input) - median;
    return TryAbsOperator::Operation<double, double>(delta);
  }
};

// date_t - timestamp_t => interval_t
template<>
struct MadAccessor<date_t, interval_t, timestamp_t> {
  using INPUT_TYPE = date_t;
  using RESULT_TYPE = interval_t;
  using MEDIAN_TYPE = timestamp_t;
  const MEDIAN_TYPE& median;
  explicit MadAccessor(const MEDIAN_TYPE& median_p) : median(median_p) {}
  inline RESULT_TYPE operator()(const INPUT_TYPE& input) const {
    const auto dt = Cast::Operation<date_t, timestamp_t>(input);
    const auto delta =
      SubtractOperator::Operation<timestamp_t, MEDIAN_TYPE, int64_t>(dt,
                                                                     median);
    return Interval::FromMicro(
      TryAbsOperator::Operation<int64_t, int64_t>(delta));
  }
};

// timestamp_t - timestamp_t => int64_t
template<>
struct MadAccessor<timestamp_t, interval_t, timestamp_t> {
  using INPUT_TYPE = timestamp_t;
  using RESULT_TYPE = interval_t;
  using MEDIAN_TYPE = timestamp_t;
  const MEDIAN_TYPE& median;
  explicit MadAccessor(const MEDIAN_TYPE& median_p) : median(median_p) {}
  inline RESULT_TYPE operator()(const INPUT_TYPE& input) const {
    const auto delta =
      SubtractOperator::Operation<timestamp_t, MEDIAN_TYPE, int64_t>(input,
                                                                     median);
    return Interval::FromMicro(
      TryAbsOperator::Operation<int64_t, int64_t>(delta));
  }
};

// dtime_t - dtime_t => int64_t
template<>
struct MadAccessor<dtime_t, interval_t, dtime_t> {
  using INPUT_TYPE = dtime_t;
  using RESULT_TYPE = interval_t;
  using MEDIAN_TYPE = dtime_t;
  const MEDIAN_TYPE& median;
  explicit MadAccessor(const MEDIAN_TYPE& median_p) : median(median_p) {}
  inline RESULT_TYPE operator()(const INPUT_TYPE& input) const {
    const auto delta = input - median;
    return Interval::FromMicro(
      TryAbsOperator::Operation<int64_t, int64_t>(delta));
  }
};

template<>
struct MadAccessor<dtime_tz_t, interval_t, dtime_t> {
  using INPUT_TYPE = dtime_tz_t;
  using RESULT_TYPE = interval_t;
  using MEDIAN_TYPE = dtime_t;
  const MEDIAN_TYPE& median;
  explicit MadAccessor(const MEDIAN_TYPE& median_p) : median(median_p) {}
  inline RESULT_TYPE operator()(const INPUT_TYPE& input) const {
    return Interval::FromMicro(TryAbsOperator::Operation<int64_t, int64_t>(
      input.utc_micros() - median.value));
  }
};

// Find the elements at zero-based ranks k and, when next is set, k + 1 in the
// union of two sorted ranges. Instead of combining and sorting the ranges,
// partition each range so that their two lower partitions together contain the
// first k + 1 elements of the union. The largest element in that combined
// partition is the element at rank k.
template<typename RESULT_TYPE, typename PAIR_OP, typename LEFT_OP>
void SelectUnionNth(idx_t left_count, idx_t right_count, idx_t k, bool next,
                    PAIR_OP&& pair, LEFT_OP&& left, RESULT_TYPE* dest,
                    int64_t& hint) {
  D_ASSERT(k + 1 == left_count);
  D_ASSERT(next == (left_count == right_count));

  // Lower bound: assume the right range contributes as many elements as it can,
  // leftovers are supplied by the left range.
  idx_t lo = k + 1 > right_count ? k + 1 - right_count : 0;
  // Upper bound: the left range cannot contribute more elements than it
  // contains.
  idx_t hi = std::min(k + 1, left_count);

  // The partition size for the left range is too small when the next unselected
  // value from the left range precedes the last selected value from the right
  // range, so that left value belongs in the combined lower partition.
  std::array<RESULT_TYPE, 2> smaller{};
  std::array<RESULT_TYPE, 2> larger{};
  auto smaller_at = DConstants::INVALID_INDEX;
  [[maybe_unused]] auto larger_at = DConstants::INVALID_INDEX;
  const auto too_small = [&](idx_t i) {
    D_ASSERT(i < left_count);
    const auto values = pair(i);
    if (LessThan::Operation(values[0], values[1])) {
      smaller = values;
      smaller_at = i;
      return true;
    }
    larger = values;
    larger_at = i;
    return false;
  };

  const auto even = int64_t(k + 1) / 2;
  auto probe = idx_t(std::min<int64_t>(
    std::max<int64_t>(even + hint, int64_t(lo)), int64_t(hi)));
  if (probe < hi && too_small(probe)) {
    lo = probe + 1;
    for (idx_t step = 1; lo < hi; step *= 2) {
      probe = std::min(lo + step, hi) - 1;
      if (!too_small(probe)) {
        hi = probe;
        break;
      }
      lo = probe + 1;
    }
  } else {
    hi = probe;
    for (idx_t step = 1; lo < hi; step *= 2) {
      probe = hi - std::min(step, hi - lo);
      if (too_small(probe)) {
        lo = probe + 1;
        break;
      }
      hi = probe;
    }
  }

  // Binary-search the number of elements contributed by the left range.
  while (lo < hi) {
    const idx_t i = lo + (hi - lo) / 2;
    if (too_small(i)) {
      lo = i + 1;
    } else {
      hi = i;
    }
  }
  hint = int64_t(lo) - even;

  const idx_t i = lo;
  const bool below = i > 0 && smaller_at == i - 1;
  D_ASSERT(i == left_count || larger_at == i);
  if (i == 0) {
    dest[0] = larger[1];
  } else {
    const auto l = below ? smaller[0] : left(i - 1);
    dest[0] =
      i == left_count || LessThan::Operation(larger[1], l) ? l : larger[1];
  }
  if (!next) {
    return;
  }
  D_ASSERT(i == 0 || below);
  if (i == left_count) {
    dest[1] = smaller[1];
  } else if (i == 0) {
    dest[1] = larger[0];
  } else {
    dest[1] =
      LessThan::Operation(smaller[1], larger[0]) ? smaller[1] : larger[0];
  }
}

template<typename MEDIAN_TYPE>
struct MedianAbsoluteDeviationOperation : QuantileOperation {
  static constexpr idx_t kMaxScannedDeviations = 32;
  static constexpr idx_t kDeviationSelects = 8;

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    const auto count = state.linked_list.total_capacity;
    if (count == 0) {
      finalize_data.ReturnNull();
      return;
    }
    using INPUT_TYPE = STATE::InputType;
    using MAD = MadAccessor<INPUT_TYPE, T, MEDIAN_TYPE>;
    D_ASSERT(finalize_data.input.bind_data);
    auto& bind_data =
      downCast<QuantileBindData>(*finalize_data.input.bind_data);
    D_ASSERT(bind_data.quantiles.size() == 1);
    const QuantileInterpolator<false> interp(bind_data.quantiles[0], count);
    const auto median = [&](const INPUT_TYPE* middle) {
      return interp.template Extract<INPUT_TYPE, MEDIAN_TYPE>(
        middle, finalize_data.result);
    };
    std::array<T, 2> middle;
    MEDIAN_TYPE med;
    if (QuantileLongList<INPUT_TYPE>::IsLong(state.linked_list)) {
      const QuantileLongList<INPUT_TYPE> values(bind_data.context,
                                                state.linked_list);
      const std::span interps(&interp, 1);
      med = median(values.Select(interps, false).data());
      absl::c_copy(values.Select(interps, false, MAD(med)), middle.begin());
    } else {
      auto* values = FlattenedQuantileValues<INPUT_TYPE>::Flatten(
                       finalize_data, state.linked_list)
                       .Data();
      med = median(SelectInPlace(values, 0, count, interp, false));
      const MAD mad(med);
      SelectInPlace(values, 0, count, interp, false, mad);
      middle = {mad(values[interp.FRN]), mad(values[interp.CRN])};
    }
    target = interp.template Extract<T, T>(middle.data(), finalize_data.result);
    CheckDeviation(med, target);
  }

  template<typename T>
  static void CheckDeviation(const MEDIAN_TYPE& median, const T& deviation) {
    if constexpr (std::is_same_v<MEDIAN_TYPE, timestamp_t>) {
      if (!median.IsFinite() && Interval::GetMicro(deviation) != 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
          ERR_MSG(
            "Cannot compute the deviation of finite values from infinity"));
      }
    }
  }

  template<typename STATE, typename INPUT_TYPE, typename RESULT_TYPE>
  static void Window(AggregateInputData& aggr_input_data,
                     const WindowPartitionInput& partition,
                     const_data_ptr_t g_state, data_ptr_t l_state,
                     const SubFrames* subframes_per_row, idx_t count,
                     Vector& result, idx_t row_idx) {
    using MAD = MadAccessor<INPUT_TYPE, RESULT_TYPE, MEDIAN_TYPE>;

    auto& state = *reinterpret_cast<STATE*>(l_state);
    auto gstate = reinterpret_cast<const STATE*>(g_state);

    auto& data = state.GetOrCreateWindowCursor(partition);
    const auto& fmask = partition.filter_mask;

    auto rdata = FlatVector::GetDataMutable<RESULT_TYPE>(result);
    auto& rmask = FlatVector::ValidityMutable(result);

    WindowIncludedRows<INPUT_TYPE> included{fmask, data};
    D_ASSERT(!partition.all_valid.empty());
    // Paged chunks do not track this but it is really necessary for performance
    const bool all_included = fmask.CannotHaveNull() && partition.all_valid[0];

    D_ASSERT(aggr_input_data.bind_data);
    auto& bind_data = downCast<QuantileBindData>(*aggr_input_data.bind_data);

    D_ASSERT(bind_data.quantiles.size() == 1);
    const auto& quantile = bind_data.quantiles[0];

    auto& window_state = state.GetOrCreateWindowState(aggr_input_data);
    D_ASSERT(gstate && gstate->window_tree);
    const auto tree = gstate->window_tree->ForBatch(
      aggr_input_data, partition, subframes_per_row, count, kDeviationSelects,
      window_state.prevs);
    irs::TrackedVector<RESULT_TYPE> deviations(
      aggr_input_data.allocator.GetAllocator());
    MEDIAN_TYPE med;
    int64_t hint = 0;
    typename QuantileSortTree<INPUT_TYPE>::Ranges ranges;

    for (idx_t ridx = 0; ridx < count; ++ridx) {
      const auto& frames = subframes_per_row[ridx];
      if (!tree) {
        window_state.UpdateFrames(partition, data, included, frames);
      }
      const auto n =
        tree ? tree->FrameRanges(frames, ranges) : window_state.values.Size();
      if (!n) {
        rmask.Set(ridx, false);
        continue;
      }

      med = tree ? tree->template WindowScalar<MEDIAN_TYPE, false>(
                     data, ranges, frames.size(), n, result, quantile)
                 : window_state.template WindowScalar<MEDIAN_TYPE, false>(
                     n, result, quantile, bind_data.desc);

      QuantileInterpolator<false> interp(quantile, n);
      MAD mad(med);

      if ((tree && n <= kMaxScannedDeviations) || !Value::IsFinite(med)) {
        deviations.clear();
        deviations.reserve(n);

        if (all_included) {
          for (const auto& frame : frames) {
            for (auto i = frame.start; i < frame.end; ++i) {
              deviations.push_back(mad(data[i]));
            }
          }
        } else {
          for (const auto& frame : frames) {
            for (auto i = frame.start; i < frame.end; ++i) {
              if (included(i)) {
                deviations.push_back(mad(data[i]));
              }
            }
          }
        }

        D_ASSERT(deviations.size() == n);
        rdata[ridx] = interp.template Extract<RESULT_TYPE, RESULT_TYPE>(
          SelectInPlace(deviations.data(), 0, n, interp, false), result);
        CheckDeviation(med, rdata[ridx]);
      } else {
        // The median lies between the two halves of the sorted frame values.
        // Absolute deviations decrease as values in the lower half approach the
        // median and increase as values in the upper half move away from the
        // median. Reading the lower half in reverse therefore produces two
        // non-decreasing deviation ranges without materializing or sorting
        // those ranges.
        const auto select = [&](auto ranks) {
          if (tree) {
            return tree->SelectValues(data, ranges, frames.size(), ranks);
          }
          std::array<INPUT_TYPE, std::tuple_size_v<decltype(ranks)>> values;
          for (idx_t r = 0; r < values.size(); ++r) {
            values[r] = window_state.values.Select(ranks[r]);
          }
          return values;
        };
        const auto left_count = (n + 1) / 2;
        const auto right_count = n - left_count;
        const auto k = interp.FRN;
        auto pair = [&](idx_t i) {
          const auto values =
            select(std::array{left_count - i - 1, left_count + k - i});
          return std::array{mad(values[0]), mad(values[1])};
        };
        auto left = [&](idx_t i) {
          return mad(select(std::array{left_count - i - 1})[0]);
        };

        std::array<RESULT_TYPE, 2> dest;
        SelectUnionNth<RESULT_TYPE>(left_count, right_count, k,
                                    interp.CRN != interp.FRN, pair, left,
                                    dest.data(), hint);
        rdata[ridx] = interp.template Extract<RESULT_TYPE, RESULT_TYPE>(
          dest.data(), result);
      }
    }
  }
};

std::unique_ptr<FunctionData> BindMAD(BindAggregateFunctionInput& input) {
  return std::make_unique<QuantileBindData>(input.GetClientContext(),
                                            Value::DECIMAL(int16_t(5), 2, 1));
}

template<typename INPUT_TYPE, typename MEDIAN_TYPE, typename TARGET_TYPE>
AggregateFunction GetTypedMedianAbsoluteDeviationAggregateFunction(
  const LogicalType& input_type, const LogicalType& target_type) {
  using STATE = QuantileState<INPUT_TYPE>;
  using OP = MedianAbsoluteDeviationOperation<MEDIAN_TYPE>;
  auto fun =
    QuantileBufferingAggregate<STATE, TARGET_TYPE, OP>(input_type, target_type);
  fun.SetBindCallback(BindMAD);
  fun.SetStructStateExport(QuantileStateLayout<STATE>);
  fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  fun.SetIsHolistic(true);
  fun.SetWindowBatchCallback(
    OP::template Window<STATE, INPUT_TYPE, TARGET_TYPE>);
  fun.SetWindowInitCallback(OP::template WindowInit<STATE, INPUT_TYPE>);
  return fun;
}

AggregateFunction GetMedianAbsoluteDeviationAggregateFunctionInternal(
  const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::FLOAT:
      return GetTypedMedianAbsoluteDeviationAggregateFunction<float, float,
                                                              float>(type,
                                                                     type);
    case LogicalTypeId::DOUBLE:
      return GetTypedMedianAbsoluteDeviationAggregateFunction<double, double,
                                                              double>(type,
                                                                      type);
    case LogicalTypeId::DECIMAL:
      return irs::ResolveOr<DecimalTypes>(
        type.InternalType(),
        [&]<typename T> {
          return GetTypedMedianAbsoluteDeviationAggregateFunction<T, T, T>(
            type, type);
        },
        [&] {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG(
              "Unimplemented Median Absolute Deviation DECIMAL aggregate"));
        });

    case LogicalTypeId::DATE:
      return GetTypedMedianAbsoluteDeviationAggregateFunction<
        date_t, timestamp_t, interval_t>(type, LogicalType::INTERVAL);
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
      return GetTypedMedianAbsoluteDeviationAggregateFunction<
        timestamp_t, timestamp_t, interval_t>(type, LogicalType::INTERVAL);
    case LogicalTypeId::TIME:
      return GetTypedMedianAbsoluteDeviationAggregateFunction<dtime_t, dtime_t,
                                                              interval_t>(
        type, LogicalType::INTERVAL);
    case LogicalTypeId::TIME_TZ:
      return GetTypedMedianAbsoluteDeviationAggregateFunction<
        dtime_tz_t, dtime_t, interval_t>(type, LogicalType::INTERVAL);

    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unimplemented Median Absolute Deviation aggregate"));
  }
}

AggregateFunction GetMedianAbsoluteDeviationAggregateFunction(
  const LogicalType& type) {
  auto result = GetMedianAbsoluteDeviationAggregateFunctionInternal(type);
  result.SetFallible();
  return result;
}

std::unique_ptr<FunctionData> BindMedianAbsoluteDeviationDecimal(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto impl =
    GetMedianAbsoluteDeviationAggregateFunction(arguments[0]->GetReturnType());
  function.ReplaceImplementation(impl);
  function.SetName("mad");
  function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  function.SetIsHolistic(true);
  return BindMAD(input);
}

}  // namespace

AggregateFunctionSet MadFun::GetFunctions() {
  AggregateFunctionSet mad("mad");
  AggregateFunction decimal_mad({}, LogicalTypeId::DECIMAL, nullptr, nullptr,
                                nullptr, nullptr, nullptr,
                                FunctionNullHandling::DEFAULT_NULL_HANDLING,
                                nullptr, BindMedianAbsoluteDeviationDecimal);
  decimal_mad.GetSignature().AddParameter("x", LogicalTypeId::DECIMAL);
  mad.AddFunction(decimal_mad);

  const std::vector<LogicalType> MAD_TYPES = {
    LogicalType::FLOAT,     LogicalType::DOUBLE, LogicalType::DATE,
    LogicalType::TIMESTAMP, LogicalType::TIME,   LogicalType::TIMESTAMP_TZ,
    LogicalType::TIME_TZ};
  for (const auto& type : MAD_TYPES) {
    mad.AddFunction(GetMedianAbsoluteDeviationAggregateFunction(type));
  }
  return mad;
}

}  // namespace duckdb
