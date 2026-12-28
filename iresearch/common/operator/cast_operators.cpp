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

#include "iresearch/common/operator/cast_operators.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <cctype>
#include <cstdlib>
#include <limits>

#include "fmt/compile.h"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/hugeint.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/operator/coarsen_timestamp.hpp"
#include "iresearch/common/operator/decimal_cast_operators.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/operator/numeric_cast.hpp"
#include "iresearch/common/operator/string_cast.hpp"
#include "iresearch/common/operator/subtract.hpp"
#include "iresearch/common/serializer/binary_deserializer.hpp"
#include "iresearch/common/serializer/memory_stream.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/text_parse.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/bit.hpp"
#include "iresearch/common/types/blob.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/geometry.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/planner/expression.hpp"

namespace duckdb {

ConversionException TryCast::UnimplementedErrorMessage(
  PhysicalType source, PhysicalType target,
  optional_ptr<CastParameters> parameters) {
  QueryLocation query_location;
  if (parameters) {
    query_location = parameters->query_location;
    if (parameters->cast_source && parameters->cast_target) {
      auto& source_expr = *parameters->cast_source;
      auto& target_expr = *parameters->cast_target;
      return ConversionException(
        query_location, UnimplementedCastMessage(source_expr.GetReturnType(),
                                                 target_expr.GetReturnType()));
    }
  }
  return ConversionException(
    query_location, "Unimplemented type for cast (%s -> %s)", source, target);
}

std::string TryCast::UnimplementedCastMessage(const LogicalType& source,
                                              const LogicalType& target) {
  return absl::StrCat("Unimplemented type for cast (", source.ToString(),
                      " -> ", target.ToString(), ")");
}

//===--------------------------------------------------------------------===//
// Cast String -> Numeric
//===--------------------------------------------------------------------===//

template<typename T>
static bool TryParseNumber(string_t input, T& result, bool strict,
                           char separator) {
  return TextParse::WithDuckDBForm(strict, [&](auto form) {
    return TextParse::Number<decltype(form)>(input.GetData(), input.GetSize(),
                                             TextParse::Limit(input), separator,
                                             result)
      .Ok();
  });
}

template<>
bool TryCast::Operation(string_t input, bool& result, bool strict) {
  auto input_data = reinterpret_cast<const char*>(input.GetData());
  auto input_size = input.GetSize();
  return TryCastStringBool(input_data, input_size, result, strict);
}
template<>
bool TryCast::Operation(string_t input, int8_t& result, bool strict) {
  return TryParseNumber(input, result, strict, '.');
}
template<>
bool TryCast::Operation(string_t input, int16_t& result, bool strict) {
  return TryParseNumber(input, result, strict, '.');
}
template<>
bool TryCast::Operation(string_t input, int32_t& result, bool strict) {
  return TryParseNumber(input, result, strict, '.');
}
template<>
bool TryCast::Operation(string_t input, int64_t& result, bool strict) {
  return TryParseNumber(input, result, strict, '.');
}

template<>
bool TryCast::Operation(string_t input, uint8_t& result, bool strict) {
  return TryParseNumber(input, result, strict, '.');
}
template<>
bool TryCast::Operation(string_t input, uint16_t& result, bool strict) {
  return TryParseNumber(input, result, strict, '.');
}
template<>
bool TryCast::Operation(string_t input, uint32_t& result, bool strict) {
  return TryParseNumber(input, result, strict, '.');
}
template<>
bool TryCast::Operation(string_t input, uint64_t& result, bool strict) {
  return TryParseNumber(input, result, strict, '.');
}

template<>
bool TryCast::Operation(string_t input, float& result, bool strict) {
  return TryParseNumber(input, result, strict, '.');
}

template<>
bool TryCast::Operation(string_t input, double& result, bool strict) {
  return TryParseNumber(input, result, strict, '.');
}

template<>
bool TryCastErrorMessageCommaSeparated::Operation(string_t input, float& result,
                                                  CastParameters& parameters) {
  if (!TryParseNumber(input, result, parameters.strict, ',')) {
    HandleCastError::AssignError(
      absl::StrCat("Could not cast string to float: \"", input.AsView(), "\""),
      parameters);
    return false;
  }
  return true;
}

template<>
bool TryCastErrorMessageCommaSeparated::Operation(string_t input,
                                                  double& result,
                                                  CastParameters& parameters) {
  if (!TryParseNumber(input, result, parameters.strict, ',')) {
    HandleCastError::AssignError(
      absl::StrCat("Could not cast string to double: \"", input.AsView(), "\""),
      parameters);
    return false;
  }
  return true;
}

//===--------------------------------------------------------------------===//
// Cast From Date
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(date_t input, date_t& result, bool strict) {
  result = input;
  return true;
}

template<>
bool TryCast::Operation(date_t input, timestamp_t& result, bool strict) {
  if (input == date_t::infinity()) {
    result = timestamp_t::infinity();
    return true;
  } else if (input == date_t::ninfinity()) {
    result = timestamp_t::ninfinity();
    return true;
  }
  return Timestamp::TryFromDatetime(input, Time::FromTime(0, 0, 0), result);
}

//===--------------------------------------------------------------------===//
// Cast From Time
//===--------------------------------------------------------------------===//
template<typename SRC, typename DST>
static bool TryCastTimeBase(const SRC& input, DST& result, bool strict = true) {
  if (SRC::PRECISION == DST::PRECISION || !input.IsFinite()) {
    result.value = input.value;
    return true;
  } else if (SRC::PRECISION < DST::PRECISION) {
    const int64_t scaling = DST::PRECISION / SRC::PRECISION;
    return TryMultiplyOperator::Operation(input.value, scaling, result.value);
  } else {
    // Round away from the epoch.
    // Scale first so we don't overflow.
    const int64_t power_of_ten = SRC::PRECISION / DST::PRECISION;
    const int64_t scaling = power_of_ten / 2;
    result.value =
      input.value / scaling;  // NOLINT: power_of_ten >= 10 so scaling >= 5
    if (result.value < 0) {
      --result.value;
    } else {
      ++result.value;
    }
    result.value /= 2;
    return true;
  }
}

template<typename SRC, typename DST>
static DST CastTimeBase(const SRC& input) {
  DST result;
  if (!TryCastTimeBase(input, result)) {
    throw ConversionException("Could not convert time to higher precision.");
  }
  return result;
}

template<>
bool TryCast::Operation(dtime_t input, dtime_t& result, bool strict) {
  return TryCastTimeBase<dtime_t, dtime_t>(input, result, strict);
}

template<>
bool TryCast::Operation(dtime_ns_t input, dtime_ns_t& result, bool strict) {
  return TryCastTimeBase<dtime_ns_t, dtime_ns_t>(input, result, strict);
}

template<>
bool TryCast::Operation(dtime_ns_t input, dtime_t& result, bool strict) {
  return TryCastTimeBase<dtime_ns_t, dtime_t>(input, result, strict);
}

template<>
bool TryCast::Operation(dtime_t input, dtime_ns_t& result, bool strict) {
  return TryCastTimeBase<dtime_t, dtime_ns_t>(input, result, strict);
}

template<>
bool TryCast::Operation(dtime_t input, dtime_tz_t& result, bool strict) {
  result = dtime_tz_t(input, 0);
  return true;
}

//===--------------------------------------------------------------------===//
// Cast From Time With Time Zone (Offset)
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(dtime_tz_t input, dtime_tz_t& result, bool strict) {
  result = input;
  return true;
}

template<>
bool TryCast::Operation(dtime_tz_t input, dtime_t& result, bool strict) {
  result = input.time();
  return true;
}

//===--------------------------------------------------------------------===//
// Cast From Timestamps
//===--------------------------------------------------------------------===//
template<typename SRC, typename DST>
static bool TryCastTimestampBase(const SRC& input, DST& result,
                                 bool strict = true) {
  if constexpr (SRC::PRECISION > DST::PRECISION) {
    return CoarsenTimestamp::Operation(input, result);
  }
  if (SRC::PRECISION == DST::PRECISION || !input.IsFinite()) {
    result.value = input.value;
    return true;
  }
  const int64_t scaling = DST::PRECISION / SRC::PRECISION;
  return TryMultiplyOperator::Operation(input.value, scaling, result.value);
}

template<typename SRC, typename DST>
static DST CastTimestampOperation(const SRC& input,
                                  std::string_view error_message) {
  DST result;
  if (!TryCast::Operation(input, result)) {
    throw ConversionException(std::string(error_message));
  }
  return result;
}

template<typename SRC, typename DST>
static DST CastTimestampPrecisionOperation(const SRC& input) {
  return CastTimestampOperation<SRC, DST>(
    input, DST::PRECISION < SRC::PRECISION
             ? CoarsenTimestamp::kOutOfRange
             : "Could not convert Timestamp to higher precision.");
}

template<typename SRC>
static date_t CastTimestampDateOperation(const SRC& input) {
  return CastTimestampOperation<SRC, date_t>(
    input, "Could not convert Timestamp to DATE.");
}

template<typename SRC>
static dtime_t CastTimestampTimeOperation(const SRC& input) {
  return Timestamp::GetTime(
    CastTimestampPrecisionOperation<SRC, timestamp_t>(input));
}

static dtime_ns_t CastTimestampNsTimeNsOperation(timestamp_ns_t input) {
  dtime_ns_t result;
  if (TryCast::Operation(input, result)) {
    return result;
  }
  return Timestamp::GetTimeNs(input);
}

template<>
bool TryCast::Operation(timestamp_t input, date_t& result, bool strict) {
  result = Timestamp::GetDate(input);
  return true;
}

template<>
bool TryCast::Operation(timestamp_t input, dtime_t& result, bool strict) {
  if (!input.IsFinite()) {
    return false;
  }
  result = Timestamp::GetTime(input);
  return true;
}

template<>
bool TryCast::Operation(timestamp_t input, dtime_tz_t& result, bool strict) {
  if (!input.IsFinite()) {
    return false;
  }
  result = dtime_tz_t(Timestamp::GetTime(input), 0);
  return true;
}

template<>
bool TryCast::Operation(timestamp_t input, timestamp_t& result, bool strict) {
  return TryCastTimestampBase<timestamp_t, timestamp_t>(input, result, strict);
}

template<>
bool TryCast::Operation(timestamp_sec_t input, date_t& result, bool strict) {
  timestamp_t us;
  if (!TryCast::Operation<timestamp_sec_t, timestamp_t>(input, us, strict)) {
    return false;
  }
  result = Timestamp::GetDate(us);
  return true;
}

template<>
bool TryCast::Operation(timestamp_sec_t input, dtime_t& result, bool strict) {
  if (!input.IsFinite()) {
    return false;
  }
  timestamp_t us;
  if (!TryCast::Operation<timestamp_sec_t, timestamp_t>(input, us, strict)) {
    return false;
  }
  result = Timestamp::GetTime(us);
  return true;
}

template<>
bool TryCast::Operation(timestamp_sec_t input, timestamp_sec_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_sec_t, timestamp_sec_t>(input, result,
                                                                strict);
}

template<>
bool TryCast::Operation(timestamp_t input, timestamp_sec_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_t, timestamp_sec_t>(input, result,
                                                            strict);
}

template<>
bool TryCast::Operation(timestamp_ms_t input, date_t& result, bool strict) {
  timestamp_t us;
  if (!TryCast::Operation<timestamp_ms_t, timestamp_t>(input, us, strict)) {
    return false;
  }
  result = Timestamp::GetDate(us);
  return true;
}

template<>
bool TryCast::Operation(timestamp_ms_t input, dtime_t& result, bool strict) {
  if (!input.IsFinite()) {
    return false;
  }
  timestamp_t us;
  if (!TryCast::Operation<timestamp_ms_t, timestamp_t>(input, us, strict)) {
    return false;
  }
  result = Timestamp::GetTime(us);
  return true;
}

template<>
bool TryCast::Operation(timestamp_ms_t input, timestamp_ms_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_ms_t, timestamp_ms_t>(input, result,
                                                              strict);
}

template<>
bool TryCast::Operation(timestamp_t input, timestamp_ms_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_t, timestamp_ms_t>(input, result,
                                                           strict);
}

template<>
bool TryCast::Operation(timestamp_ns_t input, date_t& result, bool strict) {
  timestamp_t us;
  if (!TryCast::Operation<timestamp_ns_t, timestamp_t>(input, us, strict)) {
    return false;
  }
  result = Timestamp::GetDate(us);
  return true;
}

template<>
bool TryCast::Operation(timestamp_ns_t input, dtime_t& result, bool strict) {
  if (!input.IsFinite()) {
    return false;
  }
  timestamp_t us;
  if (!TryCast::Operation<timestamp_ns_t, timestamp_t>(input, us, strict)) {
    return false;
  }
  result = Timestamp::GetTime(us);
  return true;
}

template<>
bool TryCast::Operation(timestamp_ns_t input, dtime_ns_t& result, bool strict) {
  if (!input.IsFinite()) {
    return false;
  }
  result = Timestamp::GetTimeNs(input);
  return true;
}

template<>
bool TryCast::Operation(timestamp_ns_t input, timestamp_ns_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_ns_t, timestamp_ns_t>(input, result,
                                                              strict);
}

template<>
bool TryCast::Operation(timestamp_t input, timestamp_ns_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_t, timestamp_ns_t>(input, result,
                                                           strict);
}

template<>
bool TryCast::Operation(timestamp_tz_t input, timestamp_tz_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_tz_t, timestamp_tz_t>(input, result,
                                                              strict);
}

template<>
bool TryCast::Operation(timestamp_tz_t input, dtime_tz_t& result, bool strict) {
  if (!input.IsFinite()) {
    return false;
  }
  result = dtime_tz_t(Timestamp::GetTime(timestamp_t(input)), 0);
  return true;
}

template<>
bool TryCast::Operation(timestamp_tz_t input, timestamp_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_tz_t, timestamp_t>(input, result,
                                                           strict);
}

template<>
bool TryCast::Operation(timestamp_tz_t input, timestamp_sec_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_tz_t, timestamp_sec_t>(input, result,
                                                               strict);
}

template<>
bool TryCast::Operation(timestamp_tz_t input, timestamp_ms_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_tz_t, timestamp_ms_t>(input, result,
                                                              strict);
}

template<>
bool TryCast::Operation(timestamp_tz_t input, timestamp_ns_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_tz_t, timestamp_ns_t>(input, result,
                                                              strict);
}

template<>
bool TryCast::Operation(timestamp_tz_ns_t input, timestamp_tz_ns_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_tz_ns_t, timestamp_tz_ns_t>(
    input, result, strict);
}

template<>
bool TryCast::Operation(timestamp_tz_ns_t input, dtime_tz_t& result,
                        bool strict) {
  if (!input.IsFinite()) {
    return false;
  }
  dtime_t time;
  if (!TryCast::Operation(timestamp_ns_t(input), time, strict)) {
    return false;
  }
  result = dtime_tz_t(time, 0);
  return true;
}

template<>
bool TryCast::Operation(timestamp_tz_ns_t input, timestamp_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_tz_ns_t, timestamp_t>(input, result,
                                                              strict);
}

template<>
bool TryCast::Operation(timestamp_ns_t input, timestamp_tz_ns_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_ns_t, timestamp_tz_ns_t>(input, result,
                                                                 strict);
}

template<>
bool TryCast::Operation(timestamp_tz_ns_t input, timestamp_ns_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_tz_ns_t, timestamp_ns_t>(input, result,
                                                                 strict);
}

template<>
bool TryCast::Operation(timestamp_tz_ns_t input, timestamp_ms_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_tz_ns_t, timestamp_ms_t>(input, result,
                                                                 strict);
}

template<>
bool TryCast::Operation(timestamp_tz_ns_t input, timestamp_sec_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_tz_ns_t, timestamp_sec_t>(input, result,
                                                                  strict);
}

template<>
bool TryCast::Operation(timestamp_t input, timestamp_tz_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_t, timestamp_tz_t>(input, result,
                                                           strict);
}

//===--------------------------------------------------------------------===//
// Cast from Interval
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(interval_t input, interval_t& result, bool strict) {
  result = input;
  return true;
}

//===--------------------------------------------------------------------===//
// Non-Standard Timestamps
//===--------------------------------------------------------------------===//
template<>
duckdb::string_t CastFromTimestampNS::Operation(duckdb::timestamp_ns_t input,
                                                StringHeap& heap) {
  return StringCast::Operation<timestamp_ns_t>(input, heap);
}
template<>
duckdb::string_t CastFromTimestampMS::Operation(duckdb::timestamp_ms_t input,
                                                StringHeap& heap) {
  return StringCast::Operation<timestamp_t>(
    Cast::Operation<timestamp_ms_t, timestamp_t>(input), heap);
}
template<>
duckdb::string_t CastFromTimestampSec::Operation(duckdb::timestamp_sec_t input,
                                                 StringHeap& heap) {
  return StringCast::Operation<timestamp_t>(
    Cast::Operation<timestamp_sec_t, timestamp_t>(input), heap);
}

template<>
timestamp_ms_t Cast::Operation(timestamp_t input) {
  return CastTimestampPrecisionOperation<timestamp_t, timestamp_ms_t>(input);
}

template<>
timestamp_ns_t Cast::Operation(timestamp_t input) {
  return CastTimestampPrecisionOperation<timestamp_t, timestamp_ns_t>(input);
}

template<>
timestamp_sec_t Cast::Operation(timestamp_t input) {
  return CastTimestampPrecisionOperation<timestamp_t, timestamp_sec_t>(input);
}

template<>
dtime_t Cast::Operation(timestamp_t input) {
  return Timestamp::GetTime(input);
}

template<>
dtime_tz_t Cast::Operation(timestamp_t input) {
  return dtime_tz_t(Timestamp::GetTime(input), 0);
}

template<>
dtime_tz_t Cast::Operation(timestamp_tz_t input) {
  return dtime_tz_t(Timestamp::GetTime(timestamp_t(input)), 0);
}

template<>
dtime_tz_t Cast::Operation(timestamp_tz_ns_t input) {
  return dtime_tz_t(CastTimestampTimeOperation(timestamp_ns_t(input)), 0);
}

template<>
timestamp_t Cast::Operation(timestamp_ms_t input) {
  return CastTimestampPrecisionOperation<timestamp_ms_t, timestamp_t>(input);
}

template<>
date_t Cast::Operation(timestamp_ms_t input) {
  return CastTimestampDateOperation(input);
}

template<>
dtime_t Cast::Operation(timestamp_ms_t input) {
  return CastTimestampTimeOperation(input);
}

template<>
timestamp_ns_t Cast::Operation(timestamp_ms_t input) {
  return CastTimestampPrecisionOperation<timestamp_ms_t, timestamp_ns_t>(input);
}

template<>
bool TryCast::Operation(timestamp_ms_t input, timestamp_sec_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_ms_t, timestamp_sec_t>(input, result,
                                                               strict);
}

template<>
bool TryCast::Operation(timestamp_ms_t input, timestamp_ns_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_ms_t, timestamp_ns_t>(input, result,
                                                              strict);
}

template<>
bool TryCast::Operation(timestamp_ns_t input, timestamp_ms_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_ns_t, timestamp_ms_t>(input, result,
                                                              strict);
}

template<>
bool TryCast::Operation(timestamp_ns_t input, timestamp_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_ns_t, timestamp_t>(input, result,
                                                           strict);
}

template<>
bool TryCast::Operation(timestamp_ms_t input, timestamp_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_ms_t, timestamp_t>(input, result,
                                                           strict);
}

template<>
bool TryCast::Operation(timestamp_sec_t input, timestamp_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_sec_t, timestamp_t>(input, result,
                                                            strict);
}

template<>
bool TryCast::Operation(timestamp_sec_t input, timestamp_ms_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_sec_t, timestamp_ms_t>(input, result,
                                                               strict);
}

template<>
bool TryCast::Operation(timestamp_sec_t input, timestamp_ns_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_sec_t, timestamp_ns_t>(input, result,
                                                               strict);
}

template<>
timestamp_t Cast::Operation(timestamp_ns_t input) {
  return CastTimestampPrecisionOperation<timestamp_ns_t, timestamp_t>(input);
}

template<>
timestamp_t Cast::Operation(timestamp_sec_t input) {
  return CastTimestampPrecisionOperation<timestamp_sec_t, timestamp_t>(input);
}

template<>
date_t Cast::Operation(timestamp_ns_t input) {
  return CastTimestampDateOperation(input);
}

template<>
dtime_t Cast::Operation(timestamp_ns_t input) {
  return CastTimestampTimeOperation(input);
}

template<>
dtime_ns_t Cast::Operation(timestamp_ns_t input) {
  return CastTimestampNsTimeNsOperation(input);
}

template<>
timestamp_ms_t Cast::Operation(timestamp_sec_t input) {
  return CastTimestampPrecisionOperation<timestamp_sec_t, timestamp_ms_t>(
    input);
}

template<>
timestamp_ns_t Cast::Operation(timestamp_sec_t input) {
  return CastTimestampPrecisionOperation<timestamp_sec_t, timestamp_ns_t>(
    input);
}

template<>
date_t Cast::Operation(timestamp_sec_t input) {
  return CastTimestampDateOperation(input);
}

template<>
dtime_t Cast::Operation(timestamp_sec_t input) {
  return CastTimestampTimeOperation(input);
}

//===--------------------------------------------------------------------===//
// Cast To Timestamp
//===--------------------------------------------------------------------===//
template<typename T>
static bool TryParseTimestamp(string_t input, T& result, bool strict) {
  const auto failure = TextParse::WithDuckDBForm(strict, [&](auto form) {
                         return TextParse::Timestamp<decltype(form)>(
                           input.GetData(), input.GetSize(), result);
                       }).failure;
  return failure == TextFailure::NONE || failure == TextFailure::OFFSET;
}

template<>
bool TryCast::Operation(string_t input, timestamp_ms_t& result, bool strict) {
  return TryParseTimestamp(input, result, strict);
}

template<>
bool TryCast::Operation(string_t input, timestamp_sec_t& result, bool strict) {
  return TryParseTimestamp(input, result, strict);
}

template<>
bool TryCast::Operation(date_t input, timestamp_ns_t& result, bool strict) {
  timestamp_t us;
  if (!TryCast::Operation<date_t, timestamp_t>(input, us, strict)) {
    return false;
  }
  return TryCastTimestampBase<timestamp_t, timestamp_ns_t>(us, result, strict);
}

template<>
bool TryCast::Operation(date_t input, timestamp_ms_t& result, bool strict) {
  timestamp_t us;
  if (!TryCast::Operation<date_t, timestamp_t>(input, us, strict)) {
    return false;
  }
  return TryCastTimestampBase<timestamp_t, timestamp_ms_t>(us, result, strict);
}

template<>
bool TryCast::Operation(date_t input, timestamp_sec_t& result, bool strict) {
  timestamp_t us;
  if (!TryCast::Operation<date_t, timestamp_t>(input, us, strict)) {
    return false;
  }
  return TryCastTimestampBase<timestamp_t, timestamp_sec_t>(us, result, strict);
}

//===--------------------------------------------------------------------===//
// Cast From Blob
//===--------------------------------------------------------------------===//
template<>
string_t CastFromBlob::Operation(string_t input, StringHeap& heap) {
  idx_t result_size = Blob::GetStringSize(input);

  string_t result = heap.EmptyString(result_size);
  Blob::ToString(input, result.GetDataWriteable());
  result.Finalize();

  return result;
}

template<>
string_t CastFromBlobToBit::Operation(string_t input, StringHeap& heap) {
  string_t result = heap.EmptyString(idx_t{input.GetSize()} + 1);
  Bit::BlobToBit(input, result);
  result.Finalize();

  return result;
}

//===--------------------------------------------------------------------===//
// Cast From Bit
//===--------------------------------------------------------------------===//
template<>
string_t CastFromBitToString::Operation(string_t input, StringHeap& heap) {
  idx_t result_size = Bit::BitLength(input);
  string_t result = heap.EmptyString(result_size);
  Bit::ToString(input, result.GetDataWriteable());
  result.Finalize();

  return result;
}

//===--------------------------------------------------------------------===//
// Cast From Pointer
//===--------------------------------------------------------------------===//
template<>
string_t CastFromPointer::Operation(uintptr_t input, StringHeap& heap) {
  char buffer[2 + 2 * sizeof(uintptr_t)];
  const auto result =
    fmt::format_to_n(buffer, sizeof(buffer), FMT_COMPILE("0x{:x}"), input);
  return heap.AddString(buffer, result.size);
}

//===--------------------------------------------------------------------===//
// Cast To Pointer
//===--------------------------------------------------------------------===//
template<>
uintptr_t CastToPointer::Operation(string_t input) {
  auto data = input.GetData();
  auto size = input.GetSize();
  if (size < 3 || data[0] != '0' || (data[1] != 'x' && data[1] != 'X')) {
    throw ConversionException("Could not convert string '%s' to a pointer",
                              input.AsView());
  }
  uint64_t address = 0;
  for (idx_t i = 2; i < size; i++) {
    if (!absl::ascii_isxdigit(data[i]) ||
        address > (std::numeric_limits<uint64_t>::max() >> 4)) {
      throw ConversionException("Could not convert string '%s' to a pointer",
                                input.AsView());
    }
    address = (address << 4) | StringUtil::GetHexValue(data[i]);
  }
  return NumericCast<uintptr_t>(address);
}

//===--------------------------------------------------------------------===//
// Cast From Pointer
//===--------------------------------------------------------------------===//
template<>
string_t CastFromType::Operation(string_t input, StringHeap& heap) {
  MemoryStream stream(data_ptr_cast(input.GetDataWriteable()), input.GetSize());
  BinaryDeserializer deserializer(stream);
  try {
    auto type = LogicalType::Deserialize(deserializer);
    return heap.AddString(type.ToString());
  } catch (std::exception& ex) {
    // TODO: Format better error here?
    return heap.AddString(ex.what());
  }
}

//===--------------------------------------------------------------------===//
// Cast To Blob
//===--------------------------------------------------------------------===//
template<>
bool TryCastToBlob::Operation(string_t input, string_t& result,
                              Vector& result_vector,
                              CastParameters& parameters) {
  const idx_t capacity = input.GetSize();
  result = StringVector::EmptyString(result_vector, capacity);
  idx_t result_size;
  if (!Blob::TryToBlob(input, data_ptr_cast(result.GetDataWriteable()),
                       result_size, parameters)) {
    return false;
  }
  result.SetSizeAndFinalize(UnsafeNumericCast<uint32_t>(result_size), capacity);
  return true;
}

//===--------------------------------------------------------------------===//
// Cast To Bit
//===--------------------------------------------------------------------===//
template<>
bool TryCastToBit::Operation(string_t input, string_t& result,
                             Vector& result_vector,
                             CastParameters& parameters) {
  idx_t result_size;
  if (!Bit::TryGetBitStringSize(input, result_size, parameters.error_message)) {
    return false;
  }

  result = StringVector::EmptyString(result_vector, result_size);
  if (!Bit::ToBit(input, result, parameters.error_message)) {
    return false;
  }
  result.Finalize();
  return true;
}

template<>
bool CastFromBitToNumeric::Operation(string_t input, bool& result,
                                     CastParameters& parameters) {
  uint8_t value;
  bool success = CastFromBitToNumeric::Operation(input, value, parameters);
  result = (value > 0);
  return (success);
}

template<>
bool CastFromBitToNumeric::Operation(string_t input, hugeint_t& result,
                                     CastParameters& parameters) {
  if (input.GetSize() - 1 > sizeof(hugeint_t)) {
    HandleCastError::AssignError(
      absl::StrCat("Bitstring doesn't fit inside of ",
                   magic_enum::enum_name(GetTypeId<hugeint_t>())),
      parameters);
    return false;
  }
  Bit::BitToNumeric(input, result);
  return (true);
}

template<>
bool CastFromBitToNumeric::Operation(string_t input, uhugeint_t& result,
                                     CastParameters& parameters) {
  if (input.GetSize() - 1 > sizeof(uhugeint_t)) {
    HandleCastError::AssignError(
      absl::StrCat("Bitstring doesn't fit inside of ",
                   magic_enum::enum_name(GetTypeId<uhugeint_t>())),
      parameters);
    return false;
  }
  Bit::BitToNumeric(input, result);
  return (true);
}

//===--------------------------------------------------------------------===//
// Cast From UUID
//===--------------------------------------------------------------------===//
template<>
string_t CastFromUUID::Operation(hugeint_t input, StringHeap& heap) {
  string_t result = heap.EmptyString(36);
  UUID::ToString(input, result.GetDataWriteable());
  result.Finalize();
  return result;
}

//===--------------------------------------------------------------------===//
// Cast From UUID To Blob
//===--------------------------------------------------------------------===//
template<>
string_t CastFromUUIDToBlob::Operation(hugeint_t input, StringHeap& heap) {
  // UUID is 16 bytes (128 bits)
  string_t result = heap.EmptyString(16);
  auto data = result.GetDataWriteable();

  // Use the utility function from BaseUUID
  BaseUUID::ToBlob(input, data_ptr_cast(data));

  result.Finalize();
  return result;
}

//===--------------------------------------------------------------------===//
// Cast To UUID
//===--------------------------------------------------------------------===//
template<>
bool TryCastToUUID::Operation(string_t input, hugeint_t& result,
                              Vector& result_vector,
                              CastParameters& parameters) {
  return UUID::FromString(std::string_view(input.GetData(), input.GetSize()),
                          result, parameters.strict);
}

//===--------------------------------------------------------------------===//
// Cast Blob To UUID
//===--------------------------------------------------------------------===//
template<>
bool TryCastBlobToUUID::Operation(string_t input, hugeint_t& result,
                                  Vector& result_vector,
                                  CastParameters& parameters) {
  // BLOB must be exactly 16 bytes for UUID
  if (input.GetSize() != 16) {
    HandleCastError::AssignError(
      absl::StrCat(
        "invalid input length for type uuid: expected 16 bytes, got ",
        input.GetSize()),
      parameters);
    return false;
  }

  auto data = const_data_ptr_cast(input.GetData());

  // Use the utility function from BaseUUID
  result = BaseUUID::FromBlob(data);

  return true;
}

//===--------------------------------------------------------------------===//
// Cast From UUID To UHUGEINT
//===--------------------------------------------------------------------===//
template<>
uhugeint_t CastFromUUIDToUHugeint::Operation(hugeint_t input) {
  return BaseUUID::ToUHugeint(input);
}

//===--------------------------------------------------------------------===//
// Cast From UHUGEINT To UUID
//===--------------------------------------------------------------------===//
template<>
hugeint_t CastFromUHugeintToUUID::Operation(uhugeint_t input) {
  return BaseUUID::FromUHugeint(input);
}

//===--------------------------------------------------------------------===//
// Cast To Geometry
//===--------------------------------------------------------------------===//
template<>
bool TryCastToGeometry::Operation(string_t input, string_t& result,
                                  Vector& result_vector,
                                  CastParameters& parameters) {
  auto& heap = StringVector::GetStringHeap(result_vector);
  if (!parameters.error_message) {
    // Pass the query location of the cast source if available.
    return Geometry::FromString(input, result, heap, parameters.strict,
                                parameters.cast_source
                                  ? parameters.cast_source->GetQueryLocation()
                                  : QueryLocation());
  }
  // the caller collects errors (e.g. TRY_CAST) - report malformed WKT as a cast
  // error
  std::string error_message;
  if (Geometry::TryFromString(input, result, heap, error_message)) {
    return true;
  }
  HandleCastError::AssignError(error_message, parameters);
  return false;
}

//===--------------------------------------------------------------------===//
// Cast To Date
//===--------------------------------------------------------------------===//
static TextParsed TryConvertDateCast(string_t input, date_t& result,
                                     bool strict) {
  return TextParse::WithDuckDBForm(strict, [&](auto form) {
    return TextParse::Date<decltype(form)>(input.GetData(), input.GetSize(),
                                           result);
  });
}

template<>
bool TryCastErrorMessage::Operation(string_t input, date_t& result,
                                    CastParameters& parameters) {
  switch (TryConvertDateCast(input, result, parameters.strict).failure) {
    case TextFailure::NONE:
      return true;
    case TextFailure::RANGE:
    case TextFailure::MONTH:
      HandleCastError::AssignError(Date::RangeError(input), parameters);
      return false;
    default:
      HandleCastError::AssignError(Date::FormatError(input), parameters);
      return false;
  }
}

template<>
bool TryCast::Operation(string_t input, date_t& result, bool strict) {
  return TryConvertDateCast(input, result, strict).Ok();
}

template<>
date_t Cast::Operation(string_t input) {
  date_t result;
  switch (TryConvertDateCast(input, result, false).failure) {
    case TextFailure::NONE:
      return result;
    case TextFailure::RANGE:
    case TextFailure::MONTH:
      throw ConversionException(Date::RangeError(input));
    default:
      throw ConversionException(Date::FormatError(input));
  }
}

//===--------------------------------------------------------------------===//
// Cast To Time
//===--------------------------------------------------------------------===//
template<>
bool TryCastErrorMessage::Operation(string_t input, dtime_t& result,
                                    CastParameters& parameters) {
  if (!TryCast::Operation<string_t, dtime_t>(input, result,
                                             parameters.strict)) {
    HandleCastError::AssignError(Time::ConversionError(input), parameters);
    return false;
  }
  return true;
}

template<>
bool TryCast::Operation(string_t input, dtime_t& result, bool strict) {
  return TextParse::WithDuckDBForm(strict, [&](auto form) {
    return TextParse::Time<decltype(form)>(input.GetData(), input.GetSize(),
                                           result)
      .Ok();
  });
}

template<>
dtime_t Cast::Operation(string_t input) {
  return Time::FromCString(input.GetData(), input.GetSize());
}

//===--------------------------------------------------------------------===//
// Cast To Time (ns)
//===--------------------------------------------------------------------===//
template<>
bool TryCastErrorMessage::Operation(string_t input, dtime_ns_t& result,
                                    CastParameters& parameters) {
  if (!TryCast::Operation<string_t, dtime_ns_t>(input, result,
                                                parameters.strict)) {
    HandleCastError::AssignError(Time::ConversionError(input), parameters);
    return false;
  }
  return true;
}

template<>
bool TryCast::Operation(string_t input, dtime_ns_t& result, bool strict) {
  return TextParse::WithDuckDBForm(strict, [&](auto form) {
    return TextParse::Time<decltype(form)>(input.GetData(), input.GetSize(),
                                           result)
      .Ok();
  });
}

template<>
dtime_ns_t Cast::Operation(string_t input) {
  dtime_ns_t result;
  if (!TryCast::Operation(input, result, false)) {
    throw ConversionException(Time::ConversionError(input));
  }
  return result;
}

//===--------------------------------------------------------------------===//
// Cast To TimeTZ
//===--------------------------------------------------------------------===//
template<>
bool TryCastErrorMessage::Operation(string_t input, dtime_tz_t& result,
                                    CastParameters& parameters) {
  if (!TryCast::Operation<string_t, dtime_tz_t>(input, result,
                                                parameters.strict)) {
    HandleCastError::AssignError(Time::ConversionError(input), parameters);
    return false;
  }
  return true;
}

template<>
bool TryCast::Operation(string_t input, dtime_tz_t& result, bool strict) {
  idx_t pos;
  bool has_offset;
  return Time::TryConvertTimeTZ(input.GetData(), input.GetSize(), pos, result,
                                has_offset, strict);
}

template<>
dtime_tz_t Cast::Operation(string_t input) {
  dtime_tz_t result;
  if (!TryCast::Operation(input, result, false)) {
    throw ConversionException(Time::ConversionError(input));
  }
  return result;
}

//===--------------------------------------------------------------------===//
// Cast To Timestamp
//===--------------------------------------------------------------------===//
static TextParsed TryConvertTimestampCast(string_t input, timestamp_t& result,
                                          bool strict) {
  return TextParse::WithDuckDBForm(strict, [&](auto form) {
    return TextParse::Timestamp<decltype(form)>(input.GetData(),
                                                input.GetSize(), result);
  });
}

template<>
bool TryCastErrorMessage::Operation(string_t input, timestamp_t& result,
                                    CastParameters& parameters) {
  switch (TryConvertTimestampCast(input, result, parameters.strict).failure) {
    case TextFailure::NONE:
    case TextFailure::OFFSET:
      return true;
    case TextFailure::RANGE:
    case TextFailure::MONTH:
      HandleCastError::AssignError(Timestamp::RangeError(input), parameters);
      return false;
    default:
      HandleCastError::AssignError(Timestamp::FormatError(input), parameters);
      return false;
  }
}

template<>
bool TryCastErrorMessage::Operation(string_t input, timestamp_tz_t& result,
                                    CastParameters& parameters) {
  timestamp_t us;
  switch (Timestamp::TryConvertTimestamp(input.GetData(), input.GetSize(), us,
                                         true, nullptr, parameters.strict)) {
    case TimestampCastResult::SUCCESS:
    case TimestampCastResult::STRICT_UTC:
      return TryCastTimestampBase<timestamp_t, timestamp_tz_t>(us, result,
                                                               true);
      ;
    case TimestampCastResult::ERROR_INCORRECT_FORMAT:
      HandleCastError::AssignError(Timestamp::FormatError(input), parameters);
      break;
    case TimestampCastResult::ERROR_NON_UTC_TIMEZONE:
      HandleCastError::AssignError(Timestamp::UnsupportedTimezoneError(input),
                                   parameters);
      break;
    case TimestampCastResult::ERROR_RANGE:
      HandleCastError::AssignError(Timestamp::RangeError(input), parameters);
      break;
  }
  return false;
}

template<>
bool TryCastErrorMessage::Operation(string_t input, timestamp_tz_ns_t& result,
                                    CastParameters& parameters) {
  timestamp_ns_t ns;
  switch (Timestamp::TryConvertTimestamp(input.GetData(), input.GetSize(), ns,
                                         true, parameters.strict)) {
    case TimestampCastResult::SUCCESS:
    case TimestampCastResult::STRICT_UTC:
      return TryCastTimestampBase<timestamp_ns_t, timestamp_tz_ns_t>(ns, result,
                                                                     true);
    case TimestampCastResult::ERROR_INCORRECT_FORMAT:
      HandleCastError::AssignError(Timestamp::FormatError(input), parameters);
      break;
    case TimestampCastResult::ERROR_NON_UTC_TIMEZONE:
      HandleCastError::AssignError(Timestamp::UnsupportedTimezoneError(input),
                                   parameters);
      break;
    case TimestampCastResult::ERROR_RANGE:
      HandleCastError::AssignError(Timestamp::RangeError(input), parameters);
      break;
  }
  return false;
}

static bool TimestampParsed(TimestampCastResult result) {
  return result == TimestampCastResult::SUCCESS ||
         result == TimestampCastResult::STRICT_UTC;
}

template<>
bool TryCast::Operation(string_t input, timestamp_t& result, bool strict) {
  const auto failure = TryConvertTimestampCast(input, result, strict).failure;
  return failure == TextFailure::NONE || failure == TextFailure::OFFSET;
}

template<>
bool TryCast::Operation(string_t input, timestamp_ns_t& result, bool strict) {
  return TryParseTimestamp(input, result, strict);
}

template<>
bool TryCast::Operation(string_t input, timestamp_tz_t& result, bool strict) {
  timestamp_t us;
  return TimestampParsed(Timestamp::TryConvertTimestamp(
           input.GetData(), input.GetSize(), us, true, nullptr, strict)) &&
         TryCastTimestampBase<timestamp_t, timestamp_tz_t>(us, result, strict);
}

template<>
bool TryCast::Operation(string_t input, timestamp_tz_ns_t& result,
                        bool strict) {
  timestamp_ns_t ns;
  return TimestampParsed(Timestamp::TryConvertTimestamp(
           input.GetData(), input.GetSize(), ns, true, strict)) &&
         TryCastTimestampBase<timestamp_ns_t, timestamp_tz_ns_t>(ns, result,
                                                                 strict);
}

template<>
timestamp_t Cast::Operation(string_t input) {
  return Timestamp::FromCString(input.GetData(), input.GetSize(), false);
}

template<>
timestamp_tz_t Cast::Operation(string_t input) {
  const auto us =
    Timestamp::FromCString(input.GetData(), input.GetSize(), true);
  return CastTimestampPrecisionOperation<timestamp_t, timestamp_tz_t>(us);
}

template<>
timestamp_tz_ns_t Cast::Operation(string_t input) {
  int32_t nanos;
  const auto us =
    Timestamp::FromCString(input.GetData(), input.GetSize(), false, &nanos);
  timestamp_ns_t ns;
  if (!Timestamp::TryFromTimestampNanos(us, nanos, ns)) {
    throw ConversionException(Timestamp::RangeError(input));
  }
  return CastTimestampPrecisionOperation<timestamp_ns_t, timestamp_tz_ns_t>(ns);
}

template<>
timestamp_ns_t Cast::Operation(string_t input) {
  int32_t nanos;
  const auto ts =
    Timestamp::FromCString(input.GetData(), input.GetSize(), false, &nanos);
  timestamp_ns_t result;
  if (!Timestamp::TryFromTimestampNanos(ts, nanos, result)) {
    throw ConversionException(Timestamp::RangeError(input));
  }
  return result;
}

//===--------------------------------------------------------------------===//
// Cast From Interval
//===--------------------------------------------------------------------===//
template<>
bool TryCastErrorMessage::Operation(string_t input, interval_t& result,
                                    CastParameters& parameters) {
  return Interval::FromCString(input.GetData(), input.GetSize(), result,
                               parameters.error_message, parameters.strict);
}

//===--------------------------------------------------------------------===//
// Cast to hugeint / uhugeint
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(string_t input, hugeint_t& result, bool strict) {
  return TryParseNumber(input, result, strict, '.');
}

template<>
bool TryCast::Operation(string_t input, uhugeint_t& result, bool strict) {
  return TryParseNumber(input, result, strict, '.');
}

//===--------------------------------------------------------------------===//
// Decimal String Cast
//===--------------------------------------------------------------------===//

template<typename T>
static bool TryParseDecimal(string_t input, T& result,
                            CastParameters& parameters, uint8_t width,
                            uint8_t scale, char separator) {
  if (TextParse::Decimals(&input, 1, separator, width, scale, &result)) {
    return true;
  }
  HandleCastError::AssignStringToDecimalError(input, width, scale, separator,
                                              parameters);
  return false;
}

template<>
bool TryCastToDecimal::Operation(string_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale) {
  return TryParseDecimal(input, result, parameters, width, scale, '.');
}

template<>
bool TryCastToDecimal::Operation(string_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale) {
  return TryParseDecimal(input, result, parameters, width, scale, '.');
}

template<>
bool TryCastToDecimal::Operation(string_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale) {
  return TryParseDecimal(input, result, parameters, width, scale, '.');
}

template<>
bool TryCastToDecimal::Operation(string_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale) {
  return TryParseDecimal(input, result, parameters, width, scale, '.');
}

template<typename DST>
bool TryCastToDecimal::Batch(const string_t* input, idx_t count, DST* result,
                             uint8_t width, uint8_t scale) {
  return TextParse::Decimals(input, count, '.', width, scale, result);
}

template bool TryCastToDecimal::Batch(const string_t*, idx_t, int16_t*, uint8_t,
                                      uint8_t);
template bool TryCastToDecimal::Batch(const string_t*, idx_t, int32_t*, uint8_t,
                                      uint8_t);
template bool TryCastToDecimal::Batch(const string_t*, idx_t, int64_t*, uint8_t,
                                      uint8_t);
template bool TryCastToDecimal::Batch(const string_t*, idx_t, hugeint_t*,
                                      uint8_t, uint8_t);

template<>
bool TryCastToDecimalCommaSeparated::Operation(string_t input, int16_t& result,
                                               CastParameters& parameters,
                                               uint8_t width, uint8_t scale) {
  return TryParseDecimal(input, result, parameters, width, scale, ',');
}

template<>
bool TryCastToDecimalCommaSeparated::Operation(string_t input, int32_t& result,
                                               CastParameters& parameters,
                                               uint8_t width, uint8_t scale) {
  return TryParseDecimal(input, result, parameters, width, scale, ',');
}

template<>
bool TryCastToDecimalCommaSeparated::Operation(string_t input, int64_t& result,
                                               CastParameters& parameters,
                                               uint8_t width, uint8_t scale) {
  return TryParseDecimal(input, result, parameters, width, scale, ',');
}

template<>
bool TryCastToDecimalCommaSeparated::Operation(string_t input,
                                               hugeint_t& result,
                                               CastParameters& parameters,
                                               uint8_t width, uint8_t scale) {
  return TryParseDecimal(input, result, parameters, width, scale, ',');
}

template<>
string_t StringCastFromDecimal::Operation(int16_t input, uint8_t width,
                                          uint8_t scale, StringHeap& heap) {
  return DecimalToString::Format<int16_t>(input, width, scale, heap);
}

template<>
string_t StringCastFromDecimal::Operation(int32_t input, uint8_t width,
                                          uint8_t scale, StringHeap& heap) {
  return DecimalToString::Format<int32_t>(input, width, scale, heap);
}

template<>
string_t StringCastFromDecimal::Operation(int64_t input, uint8_t width,
                                          uint8_t scale, StringHeap& heap) {
  return DecimalToString::Format<int64_t>(input, width, scale, heap);
}

template<>
string_t StringCastFromDecimal::Operation(hugeint_t input, uint8_t width,
                                          uint8_t scale, StringHeap& heap) {
  return DecimalToString::Format<hugeint_t>(input, width, scale, heap);
}

template<>
bool TryCast::Operation(dtime_ns_t input, dtime_tz_t& result, bool strict) {
  dtime_t micros;
  return TryCast::Operation(input, micros, strict) &&
         TryCast::Operation(micros, result, strict);
}

template<>
bool TryCast::Operation(dtime_t input, interval_t& result, bool strict) {
  result.months = 0;
  result.days = 0;
  result.micros = input.value;
  return true;
}

template<>
bool TryCast::Operation(dtime_tz_t input, dtime_ns_t& result, bool strict) {
  return TryCast::Operation(input.time(), result, strict);
}

template<>
bool TryCast::Operation(interval_t input, dtime_t& result, bool strict) {
  // The fractional-day portion; months/days are ignored and negatives wrap
  // forward (PG semantics: '-2 hours' becomes '22:00:00').
  auto micros = input.micros % Interval::MICROS_PER_DAY;
  if (micros < 0) {
    micros += Interval::MICROS_PER_DAY;
  }
  result = dtime_t(micros);
  return true;
}

template<>
bool TryCast::Operation(timestamp_ms_t input, dtime_ns_t& result, bool strict) {
  dtime_t micros;
  if (!TryCast::Operation(input, micros, strict)) {
    return false;
  }
  return TryCast::Operation(micros, result, strict);
}

template<>
bool TryCast::Operation(timestamp_ms_t input, dtime_tz_t& result, bool strict) {
  timestamp_t micros;
  return TryCast::Operation(input, micros, strict) &&
         TryCast::Operation(micros, result, strict);
}

template<>
bool TryCast::Operation(timestamp_ns_t input, dtime_tz_t& result, bool strict) {
  timestamp_t micros;
  return TryCast::Operation(input, micros, strict) &&
         TryCast::Operation(micros, result, strict);
}

template<>
bool TryCast::Operation(timestamp_ns_t input, timestamp_sec_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_ns_t, timestamp_sec_t>(input, result,
                                                               strict);
}

template<>
bool TryCast::Operation(timestamp_sec_t input, dtime_ns_t& result,
                        bool strict) {
  dtime_t micros;
  if (!TryCast::Operation(input, micros, strict)) {
    return false;
  }
  return TryCast::Operation(micros, result, strict);
}

template<>
bool TryCast::Operation(timestamp_sec_t input, dtime_tz_t& result,
                        bool strict) {
  timestamp_t micros;
  return TryCast::Operation(input, micros, strict) &&
         TryCast::Operation(micros, result, strict);
}

template<>
bool TryCast::Operation(timestamp_t input, dtime_ns_t& result, bool strict) {
  if (!input.IsFinite()) {
    return false;
  }
  return TryCast::Operation(Cast::Operation<timestamp_t, dtime_t>(input),
                            result, strict);
}

template<>
bool TryCast::Operation(timestamp_tz_t input, timestamp_tz_ns_t& result,
                        bool strict) {
  return TryCastTimestampBase<timestamp_tz_t, timestamp_tz_ns_t>(input, result,
                                                                 strict);
}

}  // namespace duckdb
