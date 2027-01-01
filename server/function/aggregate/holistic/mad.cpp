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

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/abs.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/function/aggregate/holistic/functions.hpp"
#include "server/function/aggregate/quantile_state.hpp"
#include "server/function/scalar/operator/interpolate.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {
namespace {

//===--------------------------------------------------------------------===//
// Median Absolute Deviation
//===--------------------------------------------------------------------===//
constexpr uint64_t kInfiniteDeviation = std::numeric_limits<uint64_t>::max();

template<typename T>
IRS_FORCE_INLINE T DeviationFrom(const T median, const T value) {
  return AbsOperator::Operation<T, T>(static_cast<T>(value - median));
}

IRS_FORCE_INLINE uhugeint_t DeviationFrom(const hugeint_t median,
                                          const hugeint_t value) {
  return uhugeint_t::FromUint128(Distance(value, median));
}

IRS_FORCE_INLINE uint64_t DeviationFrom(const dtime_t median,
                                        const dtime_t value) {
  return Distance(value.value, median.value);
}

IRS_FORCE_INLINE uint64_t DeviationFrom(const dtime_t median,
                                        const dtime_tz_t value) {
  return Distance(value.utc_micros(), median.value);
}

IRS_FORCE_INLINE uint64_t DeviationFrom(const timestamp_t median,
                                        const timestamp_t value) {
  const bool finite = value.IsFinite() && median.IsFinite();
  return finite || value == median ? Distance(value.value, median.value)
                                   : kInfiniteDeviation;
}

IRS_FORCE_INLINE uint64_t DeviationFrom(const timestamp_t median,
                                        const date_t value) {
  constexpr int32_t kMostDays =
    std::numeric_limits<int64_t>::max() / Interval::MICROS_PER_DAY;
  const auto days = std::clamp(value.days, -kMostDays, kMostDays);
  if (days != value.days) [[unlikely]] {
    return DeviationFrom(median, value.days < 0 ? timestamp_t::ninfinity()
                                                : timestamp_t::infinity());
  }
  return DeviationFrom(median, timestamp_t(days * Interval::MICROS_PER_DAY));
}

template<typename T, typename MEDIAN_TYPE>
struct MadAccessor {
  using INPUT_TYPE = T;
  using RESULT_TYPE =
    decltype(DeviationFrom(std::declval<MEDIAN_TYPE>(), std::declval<T>()));

  IRS_FORCE_INLINE RESULT_TYPE operator()(const INPUT_TYPE& input) const {
    return DeviationFrom(median, input);
  }

  MEDIAN_TYPE median;
};

[[noreturn]] IRS_NO_INLINE void ThrowInfiniteMedian() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
    ERR_MSG("Cannot compute the deviation of finite values from infinity"));
}

template<typename T, typename MEDIAN_TYPE, typename DEVIATION>
IRS_FORCE_INLINE T ExtractDeviation(
  const QuantileInterpolator<false, T>& interp, const MEDIAN_TYPE median,
  const DEVIATION* middle, Vector& result) {
  if constexpr (!std::is_same_v<T, interval_t>) {
    return interp.template Extract<DEVIATION>(middle, result);
  } else {
    constexpr uint64_t kLongest = std::numeric_limits<int64_t>::max();
    const auto micros =
      interp.lower == interp.upper
        ? middle[0]
        : InterpolateBetween(middle[0], interp.rest, middle[1],
                             InterpolationRounding::NearestTieAwayFromZero);
    if constexpr (std::is_same_v<MEDIAN_TYPE, timestamp_t>) {
      if (micros > kLongest && !median.IsFinite()) [[unlikely]] {
        ThrowInfiniteMedian();
      }
    }
    return Interval::FromMicro(
      static_cast<int64_t>(std::min(micros, kLongest)));
  }
}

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
    using MAD = MadAccessor<INPUT_TYPE, MEDIAN_TYPE>;
    using Deviation = MAD::RESULT_TYPE;
    D_ASSERT(finalize_data.input.bind_data);
    auto& bind_data =
      downCast<QuantileBindData>(*finalize_data.input.bind_data);
    D_ASSERT(bind_data.quantiles.size() == 1);
    const QuantileInterpolator<false, T> interp(bind_data.quantiles[0], count);
    const auto median = [&](const INPUT_TYPE* middle) {
      return interp.template Extract<INPUT_TYPE, MEDIAN_TYPE>(
        middle, finalize_data.result);
    };
    std::array<Deviation, 2> middle;
    MAD mad;
    if (QuantileLongList<INPUT_TYPE>::IsLong(state.linked_list)) {
      const QuantileLongList<INPUT_TYPE> values(bind_data.context,
                                                state.linked_list);
      const std::span interps(&interp, 1);
      mad.median = median(values.Select(interps).data());
      absl::c_copy(values.Select(interps, mad), middle.begin());
    } else {
      auto* values = FlattenedQuantileValues<INPUT_TYPE>::Flatten(
                       finalize_data, state.linked_list)
                       .Data();
      mad.median = median(SelectInPlace(values, 0, count, interp));
      SelectInPlace(values, 0, count, interp, mad);
      middle = {mad(values[interp.lower]), mad(values[interp.upper])};
    }
    target =
      ExtractDeviation(interp, mad.median, middle.data(), finalize_data.result);
  }

  template<typename STATE, typename INPUT_TYPE, typename RESULT_TYPE>
  static void Window(AggregateInputData& aggr_input_data,
                     const WindowPartitionInput& partition,
                     const_data_ptr_t g_state, data_ptr_t l_state,
                     const SubFrames* subframes_per_row, idx_t count,
                     Vector& result, idx_t row_idx) {
    using MAD = MadAccessor<INPUT_TYPE, MEDIAN_TYPE>;
    using Deviation = MAD::RESULT_TYPE;

    const auto& quantile =
      downCast<QuantileBindData>(*aggr_input_data.bind_data).quantiles[0];
    auto* rdata = FlatVector::GetDataMutable<RESULT_TYPE>(result);
    QuantileFrames<INPUT_TYPE> frames(partition, g_state, l_state,
                                      {subframes_per_row, count},
                                      kDeviationSelects);
    D_ASSERT(!partition.all_valid.empty());
    // Paged chunks do not track this but it is really necessary for performance
    const bool all_included =
      partition.filter_mask.CannotHaveNull() && partition.all_valid[0];
    const idx_t most_scanned = frames.tree ? kMaxScannedDeviations : 0;
    std::vector<Deviation> deviations;
    int64_t hint = 0;
    idx_t interpolated = 1;
    QuantileInterpolator<false, RESULT_TYPE> interp(quantile, interpolated);

    const auto find_deviation = [&](const idx_t row, const idx_t n,
                                    const auto& select) IRS_FORCE_INLINE {
      if (n != interpolated) {
        interp = {quantile, n};
        interpolated = n;
      }
      const MAD mad{
        SelectQuantile<INPUT_TYPE, MEDIAN_TYPE>(interp, select, result)};

      if (n <= most_scanned || (std::is_floating_point_v<MEDIAN_TYPE> &&
                                !Value::IsFinite(mad.median))) {
        deviations.clear();
        deviations.reserve(n);

        auto& data = frames.data;
        if (all_included) {
          for (const auto& frame : subframes_per_row[row]) {
            for (auto i = frame.start; i < frame.end; ++i) {
              deviations.push_back(mad(data[i]));
            }
          }
        } else {
          for (const auto& frame : subframes_per_row[row]) {
            for (auto i = frame.start; i < frame.end; ++i) {
              if (frames.included(i)) {
                deviations.push_back(mad(data[i]));
              }
            }
          }
        }

        D_ASSERT(deviations.size() == n);
        rdata[row] = ExtractDeviation(
          interp, mad.median, SelectInPlace(deviations.data(), 0, n, interp),
          result);
      } else {
        // The median lies between the two halves of the sorted frame values.
        // Absolute deviations decrease as values in the lower half approach the
        // median and increase as values in the upper half move away from the
        // median. Reading the lower half in reverse therefore produces two
        // non-decreasing deviation ranges without materializing or sorting
        // those ranges.
        const auto left_count = (n + 1) / 2;
        const auto right_count = n - left_count;
        const auto k = interp.lower;
        auto pair = [&](idx_t i) {
          const auto values =
            select(std::array{left_count - i - 1, left_count + k - i});
          return std::array{mad(values[0]), mad(values[1])};
        };
        auto left = [&](idx_t i) {
          return mad(select(std::array{left_count - i - 1})[0]);
        };

        std::array<Deviation, 2> dest;
        SelectUnionNth<Deviation>(left_count, right_count, k,
                                  interp.upper != interp.lower, pair, left,
                                  dest.data(), hint);
        rdata[row] = ExtractDeviation(interp, mad.median, dest.data(), result);
      }
    };
    frames.ForEach(FlatVector::ValidityMutable(result), find_deviation);
  }
};

std::unique_ptr<FunctionData> BindMAD(BindAggregateFunctionInput& input) {
  return std::make_unique<QuantileBindData>(input.GetClientContext(),
                                            std::array{0.5});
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
