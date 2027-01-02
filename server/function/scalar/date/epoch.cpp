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

#include <bit>
#include <cmath>

#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/date/functions.hpp"

namespace duckdb {
namespace {

struct EpochSecOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE sec) {
    int64_t result;
    if (!TryCast::Operation(sec * Interval::MICROS_PER_SEC, result)) {
      if (std::isinf(sec)) {
        return sec > 0 ? timestamp_t::infinity() : timestamp_t::ninfinity();
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
        ERR_MSG("Epoch seconds out of range for TIMESTAMP WITH TIME ZONE"));
    }
    return timestamp_t(result);
  }
};

void EpochSecFunction(DataChunk& input, ExpressionState& state,
                      Vector& result) {
  D_ASSERT(input.ColumnCount() == 1);

  UnaryExecutor::Execute<double, timestamp_t, EpochSecOperator>(input.data[0],
                                                                result);
}

struct NormalizedIntervalOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input) {
    return input.Normalize();
  }
};

void NormalizedIntervalFunction(DataChunk& input, ExpressionState& state,
                                Vector& result) {
  D_ASSERT(input.ColumnCount() == 1);

  UnaryExecutor::Execute<interval_t, interval_t, NormalizedIntervalOperator>(
    input.data[0], result);
}

struct TimeTZSortKeyOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input) {
    return input.sort_key();
  }
};

void TimeTZSortKeyFunction(DataChunk& input, ExpressionState& state,
                           Vector& result) {
  D_ASSERT(input.ColumnCount() == 1);

  UnaryExecutor::Execute<dtime_tz_t, uint64_t, TimeTZSortKeyOperator>(
    input.data[0], result);
}

}  // namespace

ScalarFunction ToTimestampFun::GetFunction() {
  // to_timestamp is an alias from Postgres that converts the time in seconds to
  // a timestamp
  ScalarFunction func({}, LogicalType::TIMESTAMP_TZ, EpochSecFunction);
  func.GetSignature().AddParameter("sec", LogicalType::DOUBLE);
  // throws if the epoch seconds are out of range for a timestamp
  func.SetFallible();
  func.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return func;
}

ScalarFunction IntervalPartsFun::GetFunction() {
  const auto parts = [](DataChunk& input, ExpressionState&, Vector& result) {
    UnaryExecutor::Execute<interval_t, hugeint_t>(
      input.data[0], result, [](interval_t value) {
        return hugeint_t(
          (int64_t{value.months} << 32) | static_cast<uint32_t>(value.days),
          std::bit_cast<uint64_t>(value.micros));
      });
  };
  ScalarFunction function({}, LogicalType::HUGEINT, parts);
  function.GetSignature().AddParameter("interval", LogicalType::INTERVAL);
  return function;
}

ScalarFunction NormalizedIntervalFun::GetFunction() {
  ScalarFunction function({}, LogicalType::INTERVAL,
                          NormalizedIntervalFunction);
  function.GetSignature().AddParameter("interval", LogicalType::INTERVAL);
  function.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return function;
}

ScalarFunction TimeTZSortKeyFun::GetFunction() {
  ScalarFunction func({}, LogicalType::UBIGINT, TimeTZSortKeyFunction);
  func.GetSignature().AddParameter("time_tz", LogicalType::TIME_TZ);
  return func;
}

}  // namespace duckdb
