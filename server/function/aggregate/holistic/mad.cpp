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

template<typename MEDIAN_TYPE, typename RESULT_TYPE>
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

  template<typename STATE>
  static void Window(AggregateInputData& aggr_input_data,
                     const WindowPartitionInput& partition,
                     const_data_ptr_t g_state, data_ptr_t l_state,
                     const SubFrames* subframes_per_row, idx_t count,
                     Vector& result, idx_t row_idx) {
    using MAD =
      MadAccessor<typename STATE::InputType, RESULT_TYPE, MEDIAN_TYPE>;

    D_ASSERT(!partition.all_valid.empty());
    // Paged chunks do not track this but it is really necessary for performance
    const bool all_included =
      partition.filter_mask.CannotHaveNull() && partition.all_valid[0];

    D_ASSERT(aggr_input_data.bind_data);
    auto& bind_data = downCast<QuantileBindData>(*aggr_input_data.bind_data);

    D_ASSERT(bind_data.quantiles.size() == 1);
    const auto& quantile = bind_data.quantiles[0];

    auto rdata = FlatVector::GetDataMutable<RESULT_TYPE>(result);
    irs::TrackedVector<RESULT_TYPE> deviations(
      aggr_input_data.allocator.GetAllocator());
    int64_t hint = 0;

    ForEachQuantileFrame<STATE>(
      aggr_input_data, partition, g_state, l_state, subframes_per_row, count,
      kDeviationSelects, result, [&](const idx_t ridx, const auto& frame) {
        const auto n = frame.count;
        const auto med =
          frame.template Percentile<MEDIAN_TYPE, false>(quantile, result);

        const QuantileInterpolator<false> interp(quantile, n);
        const MAD mad(med);

        if ((frame.tree && n <= kMaxScannedDeviations) ||
            !Value::IsFinite(med)) {
          deviations.clear();
          deviations.reserve(n);

          if (all_included) {
            for (const auto& bounds : frame.bounds) {
              for (auto i = bounds.start; i < bounds.end; ++i) {
                deviations.push_back(mad(frame.data[i]));
              }
            }
          } else {
            for (const auto& bounds : frame.bounds) {
              for (auto i = bounds.start; i < bounds.end; ++i) {
                if (frame.included(i)) {
                  deviations.push_back(mad(frame.data[i]));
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
          // Absolute deviations decrease as values in the lower half approach
          // the median and increase as values in the upper half move away from
          // the median. Reading the lower half in reverse therefore produces
          // two non-decreasing deviation ranges without materializing or
          // sorting those ranges.
          const auto left_count = (n + 1) / 2;
          const auto right_count = n - left_count;
          const auto k = interp.FRN;
          auto pair = [&](idx_t i) {
            const auto values =
              frame.Select(std::array{left_count - i - 1, left_count + k - i});
            return std::array{mad(values[0]), mad(values[1])};
          };
          auto left = [&](idx_t i) {
            return mad(frame.Select(std::array{left_count - i - 1})[0]);
          };

          std::array<RESULT_TYPE, 2> dest;
          SelectUnionNth<RESULT_TYPE>(left_count, right_count, k,
                                      interp.CRN != interp.FRN, pair, left,
                                      dest.data(), hint);
          rdata[ridx] = interp.template Extract<RESULT_TYPE, RESULT_TYPE>(
            dest.data(), result);
        }
      });
  }
};

struct MadFunction {
  static AggregateFunction Get(const LogicalType& type) {
    auto fun = GetImplementation(type);
    fun.SetName("mad");
    fun.SetBindCallback(Bind);
    fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
    fun.SetIsHolistic(true);
    fun.SetFallible();
    return fun;
  }

  static AggregateFunction GetImplementation(const LogicalType& type) {
    if (type.id() == LogicalTypeId::DECIMAL && !type.HasParameters()) {
      return QuantileStub(type, type, FunctionParameterKind::STANDARD);
    }
    switch (type.id()) {
      case LogicalTypeId::FLOAT:
      case LogicalTypeId::DOUBLE:
      case LogicalTypeId::DECIMAL:
        return irs::Resolve<DecimalTypes::With<float, double>>(
          type.InternalType(),
          [&]<typename T> { return Make<T, T, T>(type, type); });
      case LogicalTypeId::DATE:
        return Make<date_t, timestamp_t, interval_t>(type,
                                                     LogicalType::INTERVAL);
      case LogicalTypeId::TIMESTAMP:
      case LogicalTypeId::TIMESTAMP_TZ:
        return Make<timestamp_t, timestamp_t, interval_t>(
          type, LogicalType::INTERVAL);
      case LogicalTypeId::TIME:
        return Make<dtime_t, dtime_t, interval_t>(type, LogicalType::INTERVAL);
      case LogicalTypeId::TIME_TZ:
        return Make<dtime_tz_t, dtime_t, interval_t>(type,
                                                     LogicalType::INTERVAL);
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Unimplemented Median Absolute Deviation aggregate"));
    }
  }

  template<typename INPUT_TYPE, typename MEDIAN_TYPE, typename TARGET_TYPE>
  static AggregateFunction Make(const LogicalType& input_type,
                                const LogicalType& target_type) {
    return QuantileBufferingAggregate<
      QuantileState<INPUT_TYPE>, TARGET_TYPE,
      MedianAbsoluteDeviationOperation<MEDIAN_TYPE, TARGET_TYPE>>(input_type,
                                                                  target_type);
  }

  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto& function = input.GetBoundFunction();
    if (function.GetArguments()[0].id() == LogicalTypeId::DECIMAL) {
      function.ReplaceImplementation(
        Get(input.GetArguments()[0]->GetReturnType()));
    }
    return QuantileBindData::BindMedian(input);
  }
};

}  // namespace

AggregateFunctionSet MadFun::GetFunctions() {
  AggregateFunctionSet mad("mad");
  for (const LogicalTypeId type :
       {LogicalTypeId::DECIMAL, LogicalTypeId::FLOAT, LogicalTypeId::DOUBLE,
        LogicalTypeId::DATE, LogicalTypeId::TIMESTAMP, LogicalTypeId::TIME,
        LogicalTypeId::TIMESTAMP_TZ, LogicalTypeId::TIME_TZ}) {
    mad.AddFunction(MadFunction::Get(type));
  }
  return mad;
}

}  // namespace duckdb
