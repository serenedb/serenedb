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

#include <algorithm>
#include <cmath>
#include <utility>

#include "absl/strings/str_format.h"
#include "iresearch/common/exception/conversion_exception.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/vector_operations/ternary_executor.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/common/vector_operations/variadic_executor.hpp"
#include "iresearch/core_functions/scalar/date_functions.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/numeric_stats.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shared.hpp"

namespace duckdb {
namespace {

void MakeDateFromEpoch(DataChunk& input, ExpressionState& state,
                       Vector& result) {
  D_ASSERT(input.ColumnCount() == 1);
  UnaryExecutor::Execute<int32_t, date_t>(
    input.data[0], result,
    [](int32_t days) { return std::max(date_t{days}, date_t::ninfinity()); });
}

void MakeDateWithinRange(DataChunk& input, ExpressionState&, Vector& result) {
  result.Reinterpret(input.data[0]);
}

std::unique_ptr<BaseStatistics> MakeDateFromEpochStatistics(
  ClientContext&, FunctionStatisticsInput& input) {
  const auto& days = input.child_stats[0];
  if (NumericStats::HasMin(days) &&
      NumericStats::GetMin<int32_t>(days) >= date_t::ninfinity().days) {
    input.expr.FunctionMutable().SetFunctionCallback(MakeDateWithinRange);
  }
  return nullptr;
}

struct MakeDateOperator {
  template<typename YYYY, typename MM, typename DD, typename RESULT_TYPE>
  static RESULT_TYPE Operation(YYYY yyyy, MM mm, DD dd) {
    return Date::FromDate(Cast::Operation<YYYY, int32_t>(yyyy),
                          Cast::Operation<MM, int32_t>(mm),
                          Cast::Operation<DD, int32_t>(dd));
  }
};

template<typename T>
void ExecuteMakeDate(DataChunk& input, ExpressionState& state, Vector& result) {
  D_ASSERT(input.ColumnCount() == 3);
  const auto& yyyy = input.data[0];
  const auto& mm = input.data[1];
  const auto& dd = input.data[2];

  TernaryExecutor::Execute<T, T, T, date_t>(
    yyyy, mm, dd, result, MakeDateOperator::Operation<T, T, T, date_t>);
}

template<typename T>
date_t FromDateCast(T year, T month, T day) {
  date_t result;
  if (!Date::TryFromDate(Cast::Operation<T, int32_t>(year),
                         Cast::Operation<T, int32_t>(month),
                         Cast::Operation<T, int32_t>(day), result)) {
    throw ConversionException("Date out of range: %d-%d-%d", year, month, day);
  }
  return result;
}

template<typename T>
void ExecuteStructMakeDate(DataChunk& input, ExpressionState& state,
                           Vector& result) {
  // this should be guaranteed by the binder
  D_ASSERT(input.ColumnCount() == 1);
  const auto& vec = input.data[0];
  const auto count = input.size();

  auto iter = vec.Values<VectorStructType<T, T, T>>();
  auto writer = FlatVector::Writer<date_t>(result, count);
  for (const auto entry : iter) {
    const auto y = entry.template GetChildValue<0>();
    const auto m = entry.template GetChildValue<1>();
    const auto d = entry.template GetChildValue<2>();
    if (!entry.IsValid() || !y.IsValid() || !m.IsValid() || !d.IsValid()) {
      writer.WriteNull();
      continue;
    }
    writer.WriteValue(FromDateCast<T>(y.GetValueUnsafe(), m.GetValueUnsafe(),
                                      d.GetValueUnsafe()));
  }
}

struct MakeTimeOperator {
  template<typename HH, typename MM, typename SS, typename RESULT_TYPE>
  static RESULT_TYPE Operation(HH hh, MM mm, SS ss) {
    auto hh_32 = Cast::Operation<HH, int32_t>(hh);
    auto mm_32 = Cast::Operation<MM, int32_t>(mm);
    // Have to check this separately because safe casting of DOUBLE => INT32 can
    // round.
    int32_t ss_32 = 0;
    if (ss < 0 || ss > Interval::SECS_PER_MINUTE) {
      ss_32 = Cast::Operation<SS, int32_t>(ss);
    } else {
      ss_32 = LossyNumericCast<int32_t>(ss);
    }
    auto micros = LossyNumericCast<int32_t>(
      std::round((ss - ss_32) * Interval::MICROS_PER_SEC));

    if (!Time::IsValidTime(hh_32, mm_32, ss_32, micros)) {
      throw ConversionException("Time out of range: %d:%d:%d.%d", hh_32, mm_32,
                                ss_32, micros);
    }
    return Time::FromTime(hh_32, mm_32, ss_32, micros);
  }
};

template<typename T>
void ExecuteMakeTime(DataChunk& input, ExpressionState& state, Vector& result) {
  D_ASSERT(input.ColumnCount() == 3);
  const auto& yyyy = input.data[0];
  const auto& mm = input.data[1];
  const auto& dd = input.data[2];

  TernaryExecutor::Execute<T, T, double, dtime_t>(
    yyyy, mm, dd, result, MakeTimeOperator::Operation<T, T, double, dtime_t>);
}

template<typename T>
[[noreturn]] IRS_NO_INLINE void ThrowDateOutOfRange(T year, T month, T day) {
  for (const auto field : {year, month, day}) {
    Cast::Operation<T, int32_t>(field);
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATETIME_FIELD_OVERFLOW),
    ERR_MSG(absl::StrFormat("date field value out of range: %d-%02d-%02d", year,
                            month, day)));
}

[[noreturn]] IRS_NO_INLINE void ThrowTimeOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_FIELD_OVERFLOW),
                  ERR_MSG("date/time field value out of range"));
}

[[noreturn]] IRS_NO_INLINE void ThrowTimestampOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                  ERR_MSG("timestamp out of range"));
}

struct MakeTimestampOperator {
  template<typename T>
  static timestamp_t Operation(T year, T month, T day, T hour, T minute,
                               double seconds) {
    date_t date;
    if (!std::in_range<int32_t>(year) || !std::in_range<int32_t>(month) ||
        !std::in_range<int32_t>(day) ||
        !Date::TryFromDate(static_cast<int32_t>(year),
                           static_cast<int32_t>(month),
                           static_cast<int32_t>(day), date)) {
      ThrowDateOutOfRange(year, month, day);
    }
    const auto micros = std::rint(seconds * Interval::MICROS_PER_SEC);
    if (hour < 0 || hour > 24 || minute < 0 || minute > 59 ||
        !(micros >= 0 && micros <= Interval::MICROS_PER_MINUTE)) {
      ThrowTimeOutOfRange();
    }
    const dtime_t time((hour * 60 + minute) * Interval::MICROS_PER_MINUTE +
                       static_cast<int64_t>(micros));
    if (time.value > Interval::MICROS_PER_DAY) {
      ThrowTimeOutOfRange();
    }
    timestamp_t result;
    if (!Timestamp::TryFromDatetime(date, time, result)) {
      ThrowTimestampOutOfRange();
    }
    return result;
  }

  template<typename T, typename RESULT_TYPE>
  static RESULT_TYPE Operation(T value) {
    const auto result = RESULT_TYPE(value);
    if (!result.IsFinite()) {
      throw ConversionException("Timestamp microseconds out of range: %ld",
                                value);
    }
    return RESULT_TYPE(value);
  }
};

template<typename T>
void ExecuteMakeTimestamp(DataChunk& input, ExpressionState& state,
                          Vector& result) {
  if (input.ColumnCount() == 1) {
    auto func = MakeTimestampOperator::Operation<T, timestamp_t>;
    UnaryExecutor::Execute<T, timestamp_t>(input.data[0], result, func);
    return;
  }

  D_ASSERT(input.ColumnCount() == 6);

  VariadicExecutor::Execute<timestamp_t, T, T, T, T, T, double>(
    input, result,
    [](T year, T month, T day, T hour, T minute, double seconds) {
      return MakeTimestampOperator::Operation(year, month, day, hour, minute,
                                              seconds);
    });
}

template<typename T>
void ExecuteMakeTimestampNs(DataChunk& input, ExpressionState& state,
                            Vector& result) {
  D_ASSERT(input.ColumnCount() == 1);

  auto func = MakeTimestampOperator::Operation<T, timestamp_ns_t>;
  UnaryExecutor::Execute<T, timestamp_ns_t>(input.data[0], result, func);
  return;
}

}  // namespace

ScalarFunctionSet MakeDateFun::GetFunctions() {
  ScalarFunctionSet make_date("make_date");
  ScalarFunction epoch_fun({}, LogicalType::DATE, MakeDateFromEpoch);
  epoch_fun.GetSignature().AddParameter("days", LogicalType::INTEGER);
  epoch_fun.SetStatisticsCallback(MakeDateFromEpochStatistics);
  make_date.AddFunction(epoch_fun);
  ScalarFunction ymd_fun({}, LogicalType::DATE, ExecuteMakeDate<int64_t>);
  ymd_fun.GetSignature()
    .AddParameter("year", LogicalType::BIGINT)
    .AddParameter("month", LogicalType::BIGINT)
    .AddParameter("day", LogicalType::BIGINT);
  make_date.AddFunction(ymd_fun);

  child_list_t<LogicalType> make_date_children{{"year", LogicalType::BIGINT},
                                               {"month", LogicalType::BIGINT},
                                               {"day", LogicalType::BIGINT}};
  ScalarFunction struct_fun({}, LogicalType::DATE,
                            ExecuteStructMakeDate<int64_t>);
  struct_fun.GetSignature().AddParameter(
    "date-struct", LogicalType::STRUCT(make_date_children));
  make_date.AddFunction(struct_fun);
  make_date.ApplyToFunctions([](ScalarFunction& func) {
    func.SetFallible();
    func.SetUnaryArgProperties(ArgProperties().StrictlyIncreasing());
  });
  return make_date;
}

ScalarFunction MakeTimeFun::GetFunction() {
  ScalarFunction function({}, LogicalType::TIME, ExecuteMakeTime<int64_t>);
  function.GetSignature()
    .AddParameter("hour", LogicalType::BIGINT)
    .AddParameter("minute", LogicalType::BIGINT)
    .AddParameter("seconds", LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

ScalarFunctionSet MakeTimestampFun::GetFunctions() {
  ScalarFunctionSet operator_set("make_timestamp");
  const auto add = [&](const LogicalType& type, scalar_function_t function) {
    ScalarFunction full_fun({}, LogicalType::TIMESTAMP, std::move(function));
    full_fun.GetSignature()
      .AddParameter("year", type)
      .AddParameter("month", type)
      .AddParameter("day", type)
      .AddParameter("hour", type)
      .AddParameter("minute", type)
      .AddParameter("seconds", LogicalType::DOUBLE);
    operator_set.AddFunction(std::move(full_fun));
  };
  add(LogicalType::INTEGER, ExecuteMakeTimestamp<int32_t>);
  add(LogicalType::BIGINT, ExecuteMakeTimestamp<int64_t>);
  ScalarFunction micros_fun({}, LogicalType::TIMESTAMP,
                            ExecuteMakeTimestamp<int64_t>);
  micros_fun.GetSignature().AddParameter("micros", LogicalType::BIGINT);
  operator_set.AddFunction(micros_fun);

  operator_set.ApplyToFunctions([](ScalarFunction& func) {
    func.SetFallible();
    func.SetUnaryArgProperties(ArgProperties().StrictlyIncreasing());
  });
  return operator_set;
}

ScalarFunctionSet MakeTimestampNsFun::GetFunctions() {
  ScalarFunctionSet operator_set("make_timestamp_ns");
  ScalarFunction nanos_fun({}, LogicalType::TIMESTAMP_NS,
                           ExecuteMakeTimestampNs<int64_t>);
  nanos_fun.GetSignature().AddParameter("nanos", LogicalType::BIGINT);
  operator_set.AddFunction(nanos_fun);
  // throws if the microseconds are out of range for a timestamp
  operator_set.SetFallible();
  operator_set.SetUnaryArgProperties(ArgProperties().StrictlyIncreasing());
  return operator_set;
}

}  // namespace duckdb
