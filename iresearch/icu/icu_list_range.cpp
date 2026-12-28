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

#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/core_functions/scalar/interval_range.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/icu/icu_datefunc.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

struct ICUListRange : public ICUDateFunc {
  template<bool INCLUSIVE_BOUND>
  class RangeInfoStruct {
   public:
    explicit RangeInfoStruct(DataChunk& args_p)
      : args(args_p),
        start_value_data(args.data[0].template Values<timestamp_tz_t>()),
        end_value_data(args.data[1].template Values<timestamp_tz_t>()),
        increment_value_data(args.data[2].template Values<interval_t>()) {}

    bool RowIsValid(idx_t row_idx) {
      if (!start_value_data[row_idx].IsValid()) {
        return false;
      }
      if (!end_value_data[row_idx].IsValid()) {
        return false;
      }
      if (!increment_value_data[row_idx].IsValid()) {
        return false;
      }
      return true;
    }

    timestamp_tz_t StartListValue(idx_t row_idx) {
      auto start_val = start_value_data[row_idx];
      return start_val.GetValue();
    }

    timestamp_tz_t EndListValue(idx_t row_idx) {
      auto end_val = end_value_data[row_idx];
      return end_val.GetValue();
    }

    interval_t ListIncrementValue(idx_t row_idx) {
      auto increment_val = increment_value_data[row_idx];
      return increment_val.GetValue();
    }

    void GetListValues(idx_t row_idx, timestamp_tz_t& start_value,
                       timestamp_tz_t& end_value, interval_t& increment_value) {
      start_value = StartListValue(row_idx);
      end_value = EndListValue(row_idx);
      increment_value = ListIncrementValue(row_idx);
    }

    uint64_t ListLength(idx_t row_idx, TZCalendar& calendar,
                        ExpressionState& state) {
      timestamp_tz_t start_value;
      timestamp_tz_t end_value;
      interval_t increment_value;
      GetListValues(row_idx, start_value, end_value, increment_value);
      return IntervalRangeLength(start_value, end_value, increment_value,
                                 INCLUSIVE_BOUND, state,
                                 [&](timestamp_tz_t value, interval_t step) {
                                   return Add(calendar, value, step);
                                 });
    }

    void Increment(timestamp_tz_t& input, interval_t increment,
                   TZCalendar& calendar) {
      input = Add(calendar, input, increment);
    }

   private:
    DataChunk& args;
    VectorIterator<timestamp_tz_t> start_value_data;
    VectorIterator<timestamp_tz_t> end_value_data;
    VectorIterator<interval_t> increment_value_data;
  };

  template<bool INCLUSIVE_BOUND>
  static void ICUListRangeFunction(DataChunk& args, ExpressionState& state,
                                   Vector& result) {
    D_ASSERT(result.GetType().id() == LogicalTypeId::LIST);
    D_ASSERT(args.ColumnCount() == 3);

    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& bind_info = downCast<BindData>(*func_expr.BindInfo());
    TZCalendar calendar(*bind_info.calendar, bind_info.cal_setting);

    RangeInfoStruct<INCLUSIVE_BOUND> info(args);
    idx_t args_size = args.size();
    auto list_writer =
      FlatVector::Writer<VectorListType<timestamp_tz_t>>(result, args_size);
    for (idx_t i = 0; i < args_size; i++) {
      if (!info.RowIsValid(i)) {
        list_writer.WriteNull();
        continue;
      }
      const auto length = info.ListLength(i, calendar, state);
      auto list = list_writer.WriteDynamicList();

      timestamp_tz_t range_value = info.StartListValue(i);
      interval_t increment = info.ListIncrementValue(i);
      for (idx_t range_idx = 0; range_idx < NumericCast<idx_t>(length);
           range_idx++) {
        if (range_idx > 0) {
          info.Increment(range_value, increment, calendar);
        }
        list.WriteElement().WriteValue(range_value);
        if ((range_idx + 1) % RANGE_CHECK_ELEMENTS == 0) {
          state.InterruptCheck();
        }
      }
    }
    result.Verify();
  }

  static void AddICUListRangeFunction(BuiltinFunctions& loader) {
    ScalarFunctionSet range("range");
    ScalarFunction range_fun({}, LogicalType::LIST(LogicalType::TIMESTAMP_TZ),
                             ICUListRangeFunction<false>, Bind);
    range_fun.GetSignature()
      .AddParameter("start", LogicalType::TIMESTAMP_TZ)
      .AddParameter("stop", LogicalType::TIMESTAMP_TZ)
      .AddParameter("step", LogicalType::INTERVAL);
    range.AddFunction(range_fun);
    // throws for infinite or mixed-sign intervals
    range.SetFallible();
    loader.AddFunction(range);

    // generate_series: similar to range, but inclusive instead of exclusive
    // bounds on the RHS
    ScalarFunctionSet generate_series("generate_series");
    ScalarFunction generate_series_fun(
      {}, LogicalType::LIST(LogicalType::TIMESTAMP_TZ),
      ICUListRangeFunction<true>, Bind);
    generate_series_fun.GetSignature()
      .AddParameter("start", LogicalType::TIMESTAMP_TZ)
      .AddParameter("stop", LogicalType::TIMESTAMP_TZ)
      .AddParameter("step", LogicalType::INTERVAL);
    generate_series.AddFunction(generate_series_fun);

    // throws for infinite or mixed-sign intervals
    generate_series.SetFallible();
    loader.AddFunction(generate_series);
  }
};

void RegisterICUListRangeFunctions(BuiltinFunctions& loader) {
  ICUListRange::AddICUListRangeFunction(loader);
}

}  // namespace duckdb
