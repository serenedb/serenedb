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

#include "server/function/scalar/date/to_interval.hpp"

#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/function/scalar/date/functions.hpp"

namespace duckdb {

template<>
bool TryMultiplyOperator::Operation(double left, int64_t right,
                                    int64_t& result) {
  return TryCast::Operation<double, int64_t>(left * double(right), result);
}

namespace {

template<typename TA>
bool TryScale(TA input, int32_t factor, int32_t& result) {
  int32_t value;
  return TryCast::Operation<TA, int32_t>(input, value) &&
         TryMultiplyOperator::Operation<int32_t, int32_t, int32_t>(
           value, factor, result);
}

struct ToMillenniaOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    result.days = 0;
    result.micros = 0;
    if (!TryScale(input, Interval::MONTHS_PER_MILLENIUM, result.months)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
        ERR_MSG("Interval value ", input, " millennia out of range"));
    }
    return result;
  }
};

struct ToCenturiesOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    result.days = 0;
    result.micros = 0;
    if (!TryScale(input, Interval::MONTHS_PER_CENTURY, result.months)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
        ERR_MSG("Interval value ", input, " centuries out of range"));
    }
    return result;
  }
};

struct ToDecadesOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    result.days = 0;
    result.micros = 0;
    if (!TryScale(input, Interval::MONTHS_PER_DECADE, result.months)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
        ERR_MSG("Interval value ", input, " decades out of range"));
    }
    return result;
  }
};

struct ToYearsOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    result.days = 0;
    result.micros = 0;
    if (!TryScale(input, Interval::MONTHS_PER_YEAR, result.months)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Interval value ", input, " years out of range"));
    }
    return result;
  }
};

struct ToQuartersOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    if (!TryScale(input, Interval::MONTHS_PER_QUARTER, result.months)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
        ERR_MSG("Interval value ", input, " quarters out of range"));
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
    if (!TryCast::Operation<TA, int32_t>(input, result.months)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
        ERR_MSG("Interval value ", input, " months out of range"));
    }
    result.days = 0;
    result.micros = 0;
    return result;
  }
};

struct ToWeeksOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    interval_t result;
    result.months = 0;
    if (!TryScale(input, Interval::DAYS_PER_WEEK, result.days)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Interval value ", input, " weeks out of range"));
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
    if (!TryCast::Operation<TA, int32_t>(input, result.days)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Interval value ", input, " days out of range"));
    }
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Interval value ", input, " hours out of range"));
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
        ERR_MSG("Interval value ", input, " minutes out of range"));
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Interval value ", NumericHelper::ToString(input),
                              " milliseconds out of range"));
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
