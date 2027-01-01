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

#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/fixed_string.hpp"
#include "server/function/scalar/date/functions.hpp"
#include "server/function/set.hpp"

namespace duckdb {

template<>
bool TryMultiplyOperator::Operation(double left, int64_t right,
                                    int64_t& result) {
  return TryCast::Operation<double, int64_t>(left * double(right), result);
}

namespace {

template<auto FIELD, int64_t FACTOR, irs::utils::detail::FixedString UNIT>
struct ToInterval {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
    TR result{0, 0, 0};
    if (!Multiply(input, result.*FIELD)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Interval value ", NumericHelper::ToString(input),
                              " ", std::string_view{UNIT}, " out of range"));
    }
    return result;
  }

 private:
  template<typename TA>
  static bool Multiply(TA input, int32_t& result) {
    int32_t value;
    return TryCast::Operation<TA, int32_t>(input, value) &&
           TryMultiplyOperator::Operation(value, static_cast<int32_t>(FACTOR),
                                          result);
  }

  template<typename TA>
  static bool Multiply(TA input, int64_t& result) {
    return TryMultiplyOperator::Operation(input, FACTOR, result);
  }
};

template<typename T, typename OP>
ScalarFunction IntervalFrom(std::string_view parameter, LogicalType type) {
  ScalarFunction function({}, LogicalType::INTERVAL,
                          ScalarFunction::UnaryFunction<T, interval_t, OP>);
  function.GetSignature().AddParameter(parameter, std::move(type));
  function.SetFallible();
  return function;
}

template<auto FIELD, int64_t FACTOR, irs::utils::detail::FixedString UNIT>
ScalarFunctionSet IntervalFromIntegers() {
  using Operator = ToInterval<FIELD, FACTOR, UNIT>;
  ScalarFunctionSet set;
  set.AddFunction(
    IntervalFrom<int32_t, Operator>("integer", LogicalType::INTEGER));
  set.AddFunction(
    IntervalFrom<int64_t, Operator>("integer", LogicalType::BIGINT));
  return set;
}

}  // namespace

ScalarFunctionSet ToMillenniaFun::GetFunctions() {
  return IntervalFromIntegers<&interval_t::months,
                              Interval::MONTHS_PER_MILLENIUM, "millennia">();
}

ScalarFunctionSet ToCenturiesFun::GetFunctions() {
  return IntervalFromIntegers<&interval_t::months, Interval::MONTHS_PER_CENTURY,
                              "centuries">();
}

ScalarFunctionSet ToDecadesFun::GetFunctions() {
  return IntervalFromIntegers<&interval_t::months, Interval::MONTHS_PER_DECADE,
                              "decades">();
}

ScalarFunctionSet ToYearsFun::GetFunctions() {
  return IntervalFromIntegers<&interval_t::months, Interval::MONTHS_PER_YEAR,
                              "years">();
}

ScalarFunctionSet ToQuartersFun::GetFunctions() {
  return IntervalFromIntegers<&interval_t::months, Interval::MONTHS_PER_QUARTER,
                              "quarters">();
}

ScalarFunctionSet ToMonthsFun::GetFunctions() {
  return IntervalFromIntegers<&interval_t::months, 1, "months">();
}

ScalarFunctionSet ToWeeksFun::GetFunctions() {
  return IntervalFromIntegers<&interval_t::days, Interval::DAYS_PER_WEEK,
                              "weeks">();
}

ScalarFunctionSet ToDaysFun::GetFunctions() {
  return IntervalFromIntegers<&interval_t::days, 1, "days">();
}

ScalarFunction ToHoursFun::GetFunction() {
  return IntervalFrom<int64_t, ToInterval<&interval_t::micros,
                                          Interval::MICROS_PER_HOUR, "hours">>(
    "integer", LogicalType::BIGINT);
}

ScalarFunction ToMinutesFun::GetFunction() {
  return IntervalFrom<
    int64_t,
    ToInterval<&interval_t::micros, Interval::MICROS_PER_MINUTE, "minutes">>(
    "integer", LogicalType::BIGINT);
}

ScalarFunction ToSecondsFun::GetFunction() {
  return IntervalFrom<double, ToInterval<&interval_t::micros,
                                         Interval::MICROS_PER_SEC, "seconds">>(
    "double", LogicalType::DOUBLE);
}

ScalarFunction ToMillisecondsFun::GetFunction() {
  return IntervalFrom<
    double,
    ToInterval<&interval_t::micros, Interval::MICROS_PER_MSEC, "milliseconds">>(
    "double", LogicalType::DOUBLE);
}

ScalarFunction ToMicrosecondsFun::GetFunction() {
  return IntervalFrom<int64_t,
                      ToInterval<&interval_t::micros, 1, "microseconds">>(
    "integer", LogicalType::BIGINT);
}

}  // namespace duckdb
