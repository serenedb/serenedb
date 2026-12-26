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

#include "iresearch/function/to_interval.hpp"

#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/core_functions/scalar/date_functions.hpp"

namespace duckdb {

template<>
bool TryMultiplyOperator::Operation(double left, int64_t right,
                                    int64_t& result) {
  return TryCast::Operation<double, int64_t>(left * double(right), result);
}

namespace {

struct ToMillenniaOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    const auto iinput = Cast::Operation<TA, int32_t>(input);
    interval_t result;
    result.days = 0;
    result.micros = 0;
    if (!TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(
          iinput, Interval::MONTHS_PER_MILLENIUM, result.months)) {
      throw OutOfRangeException("Interval value %s millennia out of range",
                                NumericHelper::ToString(input));
    }
    return result;
  }
};

struct ToCenturiesOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    const auto iinput = Cast::Operation<TA, int32_t>(input);
    interval_t result;
    result.days = 0;
    result.micros = 0;
    if (!TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(
          iinput, Interval::MONTHS_PER_CENTURY, result.months)) {
      throw OutOfRangeException("Interval value %s centuries out of range",
                                NumericHelper::ToString(input));
    }
    return result;
  }
};

struct ToDecadesOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    const auto iinput = Cast::Operation<TA, int32_t>(input);
    interval_t result;
    result.days = 0;
    result.micros = 0;
    if (!TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(
          iinput, Interval::MONTHS_PER_DECADE, result.months)) {
      throw OutOfRangeException("Interval value %s decades out of range",
                                NumericHelper::ToString(input));
    }
    return result;
  }
};

struct ToYearsOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    const auto iinput = Cast::Operation<TA, int32_t>(input);
    interval_t result;
    result.days = 0;
    result.micros = 0;
    if (!TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(
          iinput, Interval::MONTHS_PER_YEAR, result.months)) {
      throw OutOfRangeException("Interval value %d years out of range", input);
    }
    return result;
  }
};

struct ToQuartersOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    const auto iinput = Cast::Operation<TA, int32_t>(input);
    interval_t result;
    if (!TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(
          iinput, Interval::MONTHS_PER_QUARTER, result.months)) {
      throw OutOfRangeException("Interval value %d quarters out of range",
                                input);
    }
    result.days = 0;
    result.micros = 0;
    return result;
  }
};

struct ToMonthsOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    result.months = Cast::Operation<TA, int32_t>(input);
    ;
    result.days = 0;
    result.micros = 0;
    return result;
  }
};

struct ToWeeksOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    const auto iinput = Cast::Operation<TA, int32_t>(input);
    interval_t result;
    result.months = 0;
    if (!TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(
          iinput, Interval::DAYS_PER_WEEK, result.days)) {
      throw OutOfRangeException("Interval value %d weeks out of range", input);
    }
    result.micros = 0;
    return result;
  }
};

struct ToDaysOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    result.months = 0;
    result.days = Cast::Operation<TA, int32_t>(input);
    result.micros = 0;
    return result;
  }
};

struct ToHoursOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    result.months = 0;
    result.days = 0;
    if (!TryMultiplyOperator::Operation<TA, int64_t, int64_t>(
          input, Interval::MICROS_PER_HOUR, result.micros)) {
      throw OutOfRangeException("Interval value %s hours out of range",
                                NumericHelper::ToString(input));
    }
    return result;
  }
};

struct ToMinutesOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    result.months = 0;
    result.days = 0;
    if (!TryMultiplyOperator::Operation<TA, int64_t, int64_t>(
          input, Interval::MICROS_PER_MINUTE, result.micros)) {
      throw OutOfRangeException("Interval value %s minutes out of range",
                                NumericHelper::ToString(input));
    }
    return result;
  }
};

struct ToMilliSecondsOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    result.months = 0;
    result.days = 0;
    if (!TryMultiplyOperator::Operation<TA, int64_t, int64_t>(
          input, Interval::MICROS_PER_MSEC, result.micros)) {
      throw OutOfRangeException("Interval value %s milliseconds out of range",
                                NumericHelper::ToString(input));
    }
    return result;
  }
};

struct ToMicroSecondsOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    result.months = 0;
    result.days = 0;
    result.micros = input;
    return result;
  }
};

template<typename OP>
ScalarFunctionSet GetIntegerIntervalFunctions() {
  ScalarFunctionSet function_set;
  ScalarFunction int32_fun(
    {}, LogicalType::INTERVAL,
    ScalarFunction::UnaryFunction<int32_t, interval_t, OP>);
  int32_fun.GetSignature().AddParameter("integer", LogicalType::INTEGER);
  function_set.AddFunction(int32_fun);
  ScalarFunction int64_fun(
    {}, LogicalType::INTERVAL,
    ScalarFunction::UnaryFunction<int64_t, interval_t, OP>);
  int64_fun.GetSignature().AddParameter("integer", LogicalType::BIGINT);
  function_set.AddFunction(int64_fun);
  function_set.SetFallible();
  return function_set;
}

}  // namespace

ScalarFunctionSet ToMillenniaFun::GetFunctions() {
  return GetIntegerIntervalFunctions<ToMillenniaOperator>();
}

ScalarFunctionSet ToCenturiesFun::GetFunctions() {
  return GetIntegerIntervalFunctions<ToCenturiesOperator>();
}

ScalarFunctionSet ToDecadesFun::GetFunctions() {
  return GetIntegerIntervalFunctions<ToDecadesOperator>();
}

ScalarFunctionSet ToYearsFun::GetFunctions() {
  return GetIntegerIntervalFunctions<ToYearsOperator>();
}

ScalarFunctionSet ToQuartersFun::GetFunctions() {
  return GetIntegerIntervalFunctions<ToQuartersOperator>();
}

ScalarFunctionSet ToMonthsFun::GetFunctions() {
  return GetIntegerIntervalFunctions<ToMonthsOperator>();
}

ScalarFunctionSet ToWeeksFun::GetFunctions() {
  return GetIntegerIntervalFunctions<ToWeeksOperator>();
}

ScalarFunctionSet ToDaysFun::GetFunctions() {
  return GetIntegerIntervalFunctions<ToDaysOperator>();
}

ScalarFunction ToHoursFun::GetFunction() {
  ScalarFunction function(
    {}, LogicalType::INTERVAL,
    ScalarFunction::UnaryFunction<int64_t, interval_t, ToHoursOperator>);
  function.GetSignature().AddParameter("integer", LogicalType::BIGINT);
  function.SetFallible();
  return function;
}

ScalarFunction ToMinutesFun::GetFunction() {
  ScalarFunction function(
    {}, LogicalType::INTERVAL,
    ScalarFunction::UnaryFunction<int64_t, interval_t, ToMinutesOperator>);
  function.GetSignature().AddParameter("integer", LogicalType::BIGINT);
  function.SetFallible();
  return function;
}

ScalarFunction ToSecondsFun::GetFunction() {
  ScalarFunction function(
    {}, LogicalType::INTERVAL,
    ScalarFunction::UnaryFunction<double, interval_t, ToSecondsOperator>);
  function.GetSignature().AddParameter("double", LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

ScalarFunction ToMillisecondsFun::GetFunction() {
  ScalarFunction function(
    {}, LogicalType::INTERVAL,
    ScalarFunction::UnaryFunction<double, interval_t, ToMilliSecondsOperator>);
  function.GetSignature().AddParameter("double", LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

ScalarFunction ToMicrosecondsFun::GetFunction() {
  ScalarFunction function(
    {}, LogicalType::INTERVAL,
    ScalarFunction::UnaryFunction<int64_t, interval_t, ToMicroSecondsOperator>);
  function.GetSignature().AddParameter("integer", LogicalType::BIGINT);
  function.SetFallible();
  return function;
}

}  // namespace duckdb
