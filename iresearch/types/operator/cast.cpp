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

#include "iresearch/types/operator/cast.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>

#include <cctype>
#include <cstdlib>
#include <limits>

#include "fmt/compile.h"
#include "iresearch/types/bit.hpp"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/coarsen_timestamp.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/operator/numeric_cast.hpp"
#include "iresearch/types/operator/string_cast.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

void TryCast::ThrowUnimplemented(PhysicalType source, PhysicalType target) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_CANNOT_COERCE),
    ERR_MSG("Unimplemented type for cast (", magic_enum::enum_name(source),
            " -> ", magic_enum::enum_name(target), ")"));
}

std::string TryCast::UnimplementedCastMessage(const LogicalType& source,
                                              const LogicalType& target) {
  return absl::StrCat("Unimplemented type for cast (", source.ToString(),
                      " -> ", target.ToString(), ")");
}

//===--------------------------------------------------------------------===//
// Text to numbers
//===--------------------------------------------------------------------===//
template<typename T>
bool TextToNumber(string_t input, T& result, bool strict) {
  return TextParse::WithDuckDBForm(strict, [&](auto form) {
    return TextParse::Number<decltype(form)>(input.GetData(), input.GetSize(),
                                             TextParse::Limit(input), '.',
                                             result)
      .Ok();
  });
}

template bool TextToNumber(string_t, int8_t&, bool);
template bool TextToNumber(string_t, int16_t&, bool);
template bool TextToNumber(string_t, int32_t&, bool);
template bool TextToNumber(string_t, int64_t&, bool);
template bool TextToNumber(string_t, hugeint_t&, bool);
template bool TextToNumber(string_t, uint8_t&, bool);
template bool TextToNumber(string_t, uint16_t&, bool);
template bool TextToNumber(string_t, uint32_t&, bool);
template bool TextToNumber(string_t, uint64_t&, bool);
template bool TextToNumber(string_t, uhugeint_t&, bool);
template bool TextToNumber(string_t, float&, bool);
template bool TextToNumber(string_t, double&, bool);

//===--------------------------------------------------------------------===//
// Text to dates and times
//===--------------------------------------------------------------------===//
template<typename T>
IRS_FORCE_INLINE static TextFailure ReadTemporal(string_t input, T& result,
                                                 bool strict) {
  const auto failure =
    TextParse::Temporal(input.GetData(), input.GetSize(), strict, result)
      .failure;
  return failure == TextFailure::OFFSET &&
             !TemporalCast::IS_TIMESTAMP_WITH_ZONE<T>
           ? TextFailure::NONE
           : failure;
}

template<typename T>
IRS_NO_INLINE static bool TemporalTextFails(TextFailure failure, string_t input,
                                            CastParameters& parameters) {
  if constexpr (TemporalCast::IS_TIMESTAMP<T> &&
                !std::is_same_v<T, timestamp_t> &&
                !std::is_same_v<T, timestamp_tz_t>) {
    timestamp_t micros;
    if (failure == TextFailure::RANGE &&
        TextToTemporal<timestamp_t>::Try(input, micros, false)) {
      HandleCastError::AssignError(CoarsenTimestamp::kOutOfRange, parameters,
                                   ERRCODE_DATETIME_VALUE_OUT_OF_RANGE);
      return false;
    }
  }
  if constexpr (TemporalCast::IS_TIME<T>) {
    HandleCastError::AssignStringToTimeError(input, parameters);
  } else {
    using KIND = std::conditional_t<std::is_same_v<T, date_t>, Date, Timestamp>;
    const auto text = input.AsView();
    if (failure == TextFailure::RANGE || failure == TextFailure::MONTH) {
      HandleCastError::AssignError(KIND::RangeError(text), parameters,
                                   ERRCODE_DATETIME_FIELD_OVERFLOW);
    } else {
      HandleCastError::AssignError(
        failure == TextFailure::OFFSET && TemporalCast::IS_TIMESTAMP<T>
          ? Timestamp::UnsupportedTimezoneError(text)
          : KIND::FormatError(text),
        parameters, ERRCODE_INVALID_DATETIME_FORMAT);
    }
  }
  return false;
}

template<typename T>
bool TextToTemporal<T>::Try(string_t input, T& result, bool strict) {
  return ReadTemporal(input, result, strict) == TextFailure::NONE;
}

template<typename T>
bool TextToTemporal<T>::Try(string_t input, T& result,
                            CastParameters& parameters) {
  const auto failure = ReadTemporal(input, result, parameters.strict);
  return failure == TextFailure::NONE ||
         TemporalTextFails<T>(failure, input, parameters);
}

template<typename T>
T TextToTemporal<T>::Get(string_t input) {
  T result;
  CastParameters parameters;
  Try(input, result, parameters);
  return result;
}

template struct TextToTemporal<date_t>;
template struct TextToTemporal<dtime_t>;
template struct TextToTemporal<dtime_ns_t>;
template struct TextToTemporal<dtime_tz_t>;
template struct TextToTemporal<timestamp_t>;
template struct TextToTemporal<timestamp_tz_t>;
template struct TextToTemporal<timestamp_ns_t>;
template struct TextToTemporal<timestamp_tz_ns_t>;
template struct TextToTemporal<timestamp_ms_t>;
template struct TextToTemporal<timestamp_sec_t>;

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

}  // namespace duckdb
