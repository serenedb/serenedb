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

#pragma once

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/types/bit.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/null_value.hpp"
#include "iresearch/types/operator/convert_to_string.hpp"
#include "iresearch/types/operator/numeric_cast.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct CastParameters;
struct ValidityMask;
class Vector;

struct TryCast {
  [[noreturn, gnu::noinline]] static void ThrowUnimplemented(
    PhysicalType source, PhysicalType target);
  static std::string UnimplementedCastMessage(const LogicalType& source,
                                              const LogicalType& target);

  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, bool strict = false) {
    if constexpr (TypeIsNumber<SRC>() && TypeIsNumber<DST>()) {
      return NumericTryCast::Operation(input, result);
    } else {
      ThrowUnimplemented(GetTypeId<SRC>(), GetTypeId<DST>());
    }
  }
};

struct TryCastErrorMessage {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result,
                        CastParameters& parameters) = delete;
};

inline std::string CastStringExceptionText(std::string_view input,
                                           std::string_view target) {
  return absl::StrCat("Could not convert string '", input, "' to ", target);
}

template<typename SRC, typename DST>
static std::string CastExceptionText(SRC input) {
  if (std::is_same<SRC, string_t>()) {
    return CastStringExceptionText(ConvertToString::Operation<SRC>(input),
                                   magic_enum::enum_name(GetTypeId<DST>()));
  }
  if constexpr (std::is_same_v<SRC, bignum_t> && std::is_same_v<DST, double>) {
    return absl::StrCat("Could not convert bignum '",
                        ConvertToString::Operation(input), "' to Double");
  } else if constexpr (std::is_same_v<SRC, bignum_t>) {
    return absl::StrCat("BIGNUM value ", ConvertToString::Operation(input),
                        " is out of range for type ",
                        magic_enum::enum_name(GetTypeId<DST>()));
  }
  if (TypeIsNumber<SRC>() && TypeIsNumber<DST>()) {
    return absl::StrCat("Type ", magic_enum::enum_name(GetTypeId<SRC>()),
                        " with value ", ConvertToString::Operation<SRC>(input),
                        " can't be cast because the value is out of range for "
                        "the destination type ",
                        magic_enum::enum_name(GetTypeId<DST>()));
  }
  return absl::StrCat("Type ", magic_enum::enum_name(GetTypeId<SRC>()),
                      " with value ", ConvertToString::Operation<SRC>(input),
                      " can't be cast to the destination type ",
                      magic_enum::enum_name(GetTypeId<DST>()));
}

template<typename SRC>
static std::string CastExceptionText(SRC input,
                                     const LogicalType& target_type) {
  if constexpr (std::is_same<SRC, string_t>::value) {
    return CastStringExceptionText(ConvertToString::Operation<SRC>(input),
                                   target_type.ToString());
  }
  return absl::StrCat("Type ", magic_enum::enum_name(GetTypeId<SRC>()),
                      " with value ", ConvertToString::Operation<SRC>(input),
                      " can't be cast to the destination type ",
                      target_type.ToString());
}

template<typename SRC>
static std::string CastExceptionText(SRC input, const LogicalType& source_type,
                                     const LogicalType& target_type) {
  return absl::StrCat("Type ", source_type.ToString(), " with value ",
                      ConvertToString::Operation<SRC>(input),
                      " can't be cast to the destination type ",
                      target_type.ToString());
}

template<typename SRC, typename DST>
inline constexpr int kCastErrcode = [] {
  constexpr bool kDatetime = !TypeIsNumber<DST>() &&
                             !std::is_same_v<DST, string_t> &&
                             !std::is_same_v<DST, bignum_t>;
  if constexpr (std::is_same_v<SRC, string_t>) {
    return kDatetime ? ERRCODE_INVALID_DATETIME_FORMAT
                     : ERRCODE_INVALID_TEXT_REPRESENTATION;
  } else {
    return kDatetime ? ERRCODE_DATETIME_VALUE_OUT_OF_RANGE
                     : ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE;
  }
}();

struct Cast {
  template<typename SRC, typename DST>
  static inline DST Operation(SRC input) {
    DST result;
    if (!TryCast::Operation(input, result)) {
      ThrowFailed<SRC, DST>(input);
    }
    return result;
  }

  template<typename SRC, typename DST>
  [[noreturn, gnu::noinline]] static void ThrowFailed(SRC input) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(CastExceptionText<SRC, DST>(input)));
  }
};

struct HandleCastError {
  static void AssignError(std::string_view error_message,
                          CastParameters& parameters, int errcode);
  static void AssignError(std::string_view error_message,
                          std::string* error_message_ptr, int errcode,
                          optional_ptr<const Identifier> source_name = nullptr,
                          QueryLocation error_location = QueryLocation());
  static void AssignStringToDecimalError(string_t input, uint8_t width,
                                         uint8_t scale, char decimal_separator,
                                         CastParameters& parameters);
  static void AssignStringToTimeError(string_t input,
                                      CastParameters& parameters);
};

//===--------------------------------------------------------------------===//
// String -> Numeric Casts
//===--------------------------------------------------------------------===//
static inline bool TryCastStringBool(const char* input_data, idx_t input_size,
                                     bool& result, bool strict) {
  std::string_view value(input_data, input_size);
  if (!strict) {
    value = absl::StripAsciiWhitespace(value);
  }
  if (value.empty()) {
    return false;
  }
  std::string_view word;
  bool strict_letter = false;
  switch (absl::ascii_tolower(static_cast<unsigned char>(value[0]))) {
    case 't':
      result = true;
      word = "true";
      strict_letter = true;
      break;
    case 'f':
      result = false;
      word = "false";
      strict_letter = true;
      break;
    case 'y':
      result = true;
      word = "yes";
      break;
    case 'n':
      result = false;
      word = "no";
      break;
    case 'o':
      if (strict || value.size() < 2) {
        return false;
      }
      result = absl::ascii_tolower(static_cast<unsigned char>(value[1])) == 'n';
      word = result ? "on" : "off";
      break;
    case '0':
    case '1':
      result = value[0] == '1';
      return !strict && value.size() == 1;
    default:
      return false;
  }
  if (strict && value.size() != word.size() &&
      !(strict_letter && value.size() == 1)) {
    return false;
  }
  return value.size() <= word.size() &&
         absl::EqualsIgnoreCase(value, word.substr(0, value.size()));
}

template<>
bool TryCast::Operation(string_t input, bool& result, bool strict);
template<>
bool TryCast::Operation(string_t input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, float& result, bool strict);
template<>
bool TryCast::Operation(string_t input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Date Casts
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(date_t input, date_t& result, bool strict);
template<>
bool TryCast::Operation(date_t input, timestamp_t& result, bool strict);

//===--------------------------------------------------------------------===//
// Time Casts
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(dtime_t input, dtime_t& result, bool strict);
template<>
bool TryCast::Operation(dtime_t input, dtime_tz_t& result, bool strict);

//===--------------------------------------------------------------------===//
// Time (ns) Casts
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(dtime_t input, dtime_ns_t& result, bool strict);
template<>
bool TryCast::Operation(dtime_ns_t input, dtime_ns_t& result, bool strict);
template<>
bool TryCast::Operation(dtime_ns_t input, dtime_t& result, bool strict);

//===--------------------------------------------------------------------===//
// Time With Time Zone Casts (Offset)
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(dtime_tz_t input, dtime_t& result, bool strict);
template<>
bool TryCast::Operation(dtime_tz_t input, dtime_tz_t& result, bool strict);

//===--------------------------------------------------------------------===//
// Timestamp Casts
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(timestamp_t input, date_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_t input, dtime_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_t input, dtime_tz_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_t input, timestamp_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_sec_t input, date_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_sec_t input, dtime_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_sec_t input, timestamp_sec_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_t input, timestamp_sec_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_ms_t input, date_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_ms_t input, dtime_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_ms_t input, timestamp_ms_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_t input, timestamp_ms_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_ns_t input, date_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_ns_t input, dtime_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_ns_t input, dtime_ns_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_ns_t input, timestamp_ns_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_t input, timestamp_ns_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_tz_t input, timestamp_tz_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_tz_t input, dtime_tz_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_tz_t input, timestamp_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_tz_t input, timestamp_sec_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_tz_t input, timestamp_ms_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_tz_t input, timestamp_tz_ns_t& result,
                        bool strict);
template<>
bool TryCast::Operation(dtime_ns_t input, dtime_tz_t& result, bool strict);
template<>
bool TryCast::Operation(dtime_t input, interval_t& result, bool strict);
template<>
bool TryCast::Operation(dtime_tz_t input, dtime_ns_t& result, bool strict);
template<>
bool TryCast::Operation(interval_t input, dtime_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_ms_t input, dtime_ns_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_ms_t input, dtime_tz_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_ns_t input, dtime_tz_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_ns_t input, timestamp_sec_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_sec_t input, dtime_ns_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_sec_t input, dtime_tz_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_t input, dtime_ns_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_tz_t input, timestamp_ns_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_t input, timestamp_tz_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_tz_ns_t input, timestamp_tz_ns_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_tz_ns_t input, dtime_tz_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_tz_ns_t input, timestamp_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_ns_t input, timestamp_tz_ns_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_tz_ns_t input, timestamp_ns_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_tz_ns_t input, timestamp_ms_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_tz_ns_t input, timestamp_sec_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_ms_t input, timestamp_sec_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_ms_t input, timestamp_ns_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_ns_t input, timestamp_ms_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_ns_t input, timestamp_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_ms_t input, timestamp_t& result, bool strict);
template<>
bool TryCast::Operation(timestamp_sec_t input, timestamp_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_sec_t input, timestamp_ms_t& result,
                        bool strict);
template<>
bool TryCast::Operation(timestamp_sec_t input, timestamp_ns_t& result,
                        bool strict);

//===--------------------------------------------------------------------===//
// Interval Casts
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(interval_t input, interval_t& result, bool strict);

//===--------------------------------------------------------------------===//
// String -> Date Casts
//===--------------------------------------------------------------------===//
template<>
bool TryCastErrorMessage::Operation(string_t input, date_t& result,
                                    CastParameters& parameters);
template<>
bool TryCast::Operation(string_t input, date_t& result, bool strict);
template<>
date_t Cast::Operation(string_t input);
//===--------------------------------------------------------------------===//
// String -> Time Casts
//===--------------------------------------------------------------------===//
template<>
bool TryCastErrorMessage::Operation(string_t input, dtime_t& result,
                                    CastParameters& parameters);
template<>
bool TryCast::Operation(string_t input, dtime_t& result, bool strict);
template<>
dtime_t Cast::Operation(string_t input);
//===--------------------------------------------------------------------===//
// String -> Time_NS Casts
//===--------------------------------------------------------------------===//
template<>
bool TryCastErrorMessage::Operation(string_t input, dtime_ns_t& result,
                                    CastParameters& parameters);
template<>
bool TryCast::Operation(string_t input, dtime_ns_t& result, bool strict);
template<>
dtime_ns_t Cast::Operation(string_t input);
//===--------------------------------------------------------------------===//
// String -> TimeTZ Casts
//===--------------------------------------------------------------------===//
template<>
bool TryCastErrorMessage::Operation(string_t input, dtime_tz_t& result,
                                    CastParameters& parameters);
template<>
bool TryCast::Operation(string_t input, dtime_tz_t& result, bool strict);
template<>
dtime_tz_t Cast::Operation(string_t input);
//===--------------------------------------------------------------------===//
// String -> Timestamp Casts
//===--------------------------------------------------------------------===//
template<>
bool TryCastErrorMessage::Operation(string_t input, timestamp_t& result,
                                    CastParameters& parameters);
template<>
bool TryCastErrorMessage::Operation(string_t input, timestamp_tz_t& result,
                                    CastParameters& parameters);
template<>
bool TryCastErrorMessage::Operation(string_t input, timestamp_tz_ns_t& result,
                                    CastParameters& parameters);
template<>
bool TryCast::Operation(string_t input, timestamp_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, timestamp_tz_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, timestamp_tz_ns_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, timestamp_ns_t& result, bool strict);
template<>
timestamp_t Cast::Operation(string_t input);
template<>
timestamp_tz_t Cast::Operation(string_t input);
template<>
timestamp_tz_ns_t Cast::Operation(string_t input);
template<>
timestamp_ns_t Cast::Operation(string_t input);
//===--------------------------------------------------------------------===//
// String -> Interval Casts
//===--------------------------------------------------------------------===//
template<>
bool TryCastErrorMessage::Operation(string_t input, interval_t& result,
                                    CastParameters& parameters);

//===--------------------------------------------------------------------===//
// string -> Non-Standard Timestamps
//===--------------------------------------------------------------------===//

template<>
bool TryCast::Operation(string_t input, timestamp_ns_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, timestamp_ms_t& result, bool strict);
template<>
bool TryCast::Operation(string_t input, timestamp_sec_t& result, bool strict);

template<>
bool TryCast::Operation(date_t input, timestamp_ns_t& result, bool strict);
template<>
bool TryCast::Operation(date_t input, timestamp_ms_t& result, bool strict);
template<>
bool TryCast::Operation(date_t input, timestamp_sec_t& result, bool strict);

//===--------------------------------------------------------------------===//
// string -> Non-Standard Time types
//===--------------------------------------------------------------------===//
struct TryCastToTimeNS {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, bool strict = false) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported type for try cast to time (ns)"));
  }
};

template<>
bool TryCastToTimeNS::Operation(string_t input, dtime_ns_t& result,
                                bool strict);

//===--------------------------------------------------------------------===//
// Non-Standard Time -> string/time types
//===--------------------------------------------------------------------===//

struct CastFromTimeNS {
  template<typename SRC>
  static inline string_t Operation(SRC input, Vector& result) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cast to string could not be performed!"));
  }
};

template<>
duckdb::string_t CastFromTimeNS::Operation(duckdb::dtime_ns_t input,
                                           Vector& result);

//===--------------------------------------------------------------------===//
// Non-Standard Timestamps -> string/timestamp types
//===--------------------------------------------------------------------===//

struct CastFromTimestampNS {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cast to string could not be performed!"));
  }
};

struct CastFromTimestampMS {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cast to string could not be performed!"));
  }
};

struct CastFromTimestampSec {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cast to string could not be performed!"));
  }
};

template<>
duckdb::timestamp_sec_t Cast::Operation(duckdb::timestamp_t input);
template<>
duckdb::timestamp_ms_t Cast::Operation(duckdb::timestamp_t input);
template<>
duckdb::timestamp_ns_t Cast::Operation(duckdb::timestamp_t input);
template<>
duckdb::dtime_t Cast::Operation(duckdb::timestamp_t input);
template<>
duckdb::dtime_tz_t Cast::Operation(duckdb::timestamp_t input);
template<>
duckdb::dtime_tz_t Cast::Operation(duckdb::timestamp_tz_t input);
template<>
duckdb::dtime_tz_t Cast::Operation(duckdb::timestamp_tz_ns_t input);
template<>
duckdb::date_t Cast::Operation(duckdb::timestamp_ms_t input);
template<>
duckdb::dtime_t Cast::Operation(duckdb::timestamp_ms_t input);
template<>
duckdb::timestamp_t Cast::Operation(duckdb::timestamp_ms_t input);
template<>
duckdb::timestamp_ns_t Cast::Operation(duckdb::timestamp_ms_t input);
template<>
duckdb::date_t Cast::Operation(duckdb::timestamp_ns_t input);
template<>
duckdb::dtime_t Cast::Operation(duckdb::timestamp_ns_t input);
template<>
duckdb::dtime_ns_t Cast::Operation(duckdb::timestamp_ns_t input);
template<>
duckdb::timestamp_t Cast::Operation(duckdb::timestamp_ns_t input);
template<>
duckdb::date_t Cast::Operation(duckdb::timestamp_sec_t input);
template<>
duckdb::dtime_t Cast::Operation(duckdb::timestamp_sec_t input);
template<>
duckdb::timestamp_ms_t Cast::Operation(duckdb::timestamp_sec_t input);
template<>
duckdb::timestamp_t Cast::Operation(duckdb::timestamp_sec_t input);
template<>
duckdb::timestamp_ns_t Cast::Operation(duckdb::timestamp_sec_t input);

template<>
duckdb::string_t CastFromTimestampNS::Operation(duckdb::timestamp_ns_t input,
                                                StringHeap& heap);
template<>
duckdb::string_t CastFromTimestampMS::Operation(duckdb::timestamp_ms_t input,
                                                StringHeap& heap);
template<>
duckdb::string_t CastFromTimestampSec::Operation(duckdb::timestamp_sec_t input,
                                                 StringHeap& heap);

//===--------------------------------------------------------------------===//
// Blobs
//===--------------------------------------------------------------------===//
struct CastFromBlob {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cast from blob could not be performed!"));
  }
};
template<>
duckdb::string_t CastFromBlob::Operation(duckdb::string_t input,
                                         StringHeap& heap);

struct CastFromBlobToBit {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cast from blob could not be performed!"));
  }
};
template<>
string_t CastFromBlobToBit::Operation(string_t input, StringHeap& heap);

struct TryCastToBlob {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, Vector& result_vector,
                               CastParameters& parameters) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported type for try cast to blob"));
  }
};
template<>
bool TryCastToBlob::Operation(string_t input, string_t& result,
                              Vector& result_vector,
                              CastParameters& parameters);

//===--------------------------------------------------------------------===//
// Bits
//===--------------------------------------------------------------------===//
struct CastFromBitToString {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cast from bit could not be performed!"));
  }
};
template<>
duckdb::string_t CastFromBitToString::Operation(duckdb::string_t input,
                                                StringHeap& heap);

struct CastFromBitToNumeric {
  template<typename SRC = string_t, typename DST>
  static inline bool Operation(SRC input, DST& result,
                               CastParameters& parameters) {
    // TODO: Allow conversion if the significant bytes of the bitstring can be
    // cast to the target type Currently only allows bitstring -> numeric if the
    // full bitstring fits inside the numeric type
    if (input.GetSize() - 1 > sizeof(DST)) {
      HandleCastError::AssignError(
        absl::StrCat("Bitstring doesn't fit inside of ",
                     magic_enum::enum_name(GetTypeId<DST>())),
        parameters, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE);
      return false;
    }
    Bit::BitToNumeric(input, result);
    return (true);
  }
};
template<>
bool CastFromBitToNumeric::Operation(string_t input, bool& result,
                                     CastParameters& parameters);
template<>
bool CastFromBitToNumeric::Operation(string_t input, hugeint_t& result,
                                     CastParameters& parameters);
template<>
bool CastFromBitToNumeric::Operation(string_t input, uhugeint_t& result,
                                     CastParameters& parameters);

struct CastFromBitToBlob {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    string_t result = heap.EmptyString(input.GetSize() - 1);
    Bit::BitToBlob(input, result);
    result.Finalize();
    return result;
  }
};

struct TryCastToBit {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, Vector& result_vector,
                               CastParameters& parameters) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported type for try cast to bit"));
  }
};

template<>
bool TryCastToBit::Operation(string_t input, string_t& result,
                             Vector& result_vector, CastParameters& parameters);

//===--------------------------------------------------------------------===//
// UUID
//===--------------------------------------------------------------------===//
struct CastFromUUID {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cast from uuid could not be performed!"));
  }
};
template<>
duckdb::string_t CastFromUUID::Operation(duckdb::hugeint_t input,
                                         StringHeap& heap);

struct TryCastToUUID {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, Vector& result_vector,
                               CastParameters& parameters) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported type for try cast to uuid"));
  }
};

template<>
bool TryCastToUUID::Operation(string_t input, hugeint_t& result,
                              Vector& result_vector,
                              CastParameters& parameters);

struct CastFromUUIDToBlob {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cast from uuid to blob could not be performed!"));
  }
};
template<>
duckdb::string_t CastFromUUIDToBlob::Operation(duckdb::hugeint_t input,
                                               StringHeap& heap);

struct TryCastBlobToUUID {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, Vector& result_vector,
                               CastParameters& parameters) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported type for try cast blob to uuid"));
  }
};
template<>
bool TryCastBlobToUUID::Operation(string_t input, hugeint_t& result,
                                  Vector& result_vector,
                                  CastParameters& parameters);

struct CastFromUUIDToUHugeint {
  template<typename SRC, typename DST>
  static inline DST Operation(SRC input) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Cast from uuid to uhugeint could not be performed!"));
  }
};
template<>
duckdb::uhugeint_t CastFromUUIDToUHugeint::Operation(duckdb::hugeint_t input);

struct CastFromUHugeintToUUID {
  template<typename SRC, typename DST>
  static inline DST Operation(SRC input) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Cast from uhugeint to uuid could not be performed!"));
  }
};
template<>
duckdb::hugeint_t CastFromUHugeintToUUID::Operation(duckdb::uhugeint_t input);

//===--------------------------------------------------------------------===//
// GEOMETRY
//===--------------------------------------------------------------------===//
struct TryCastToGeometry {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, Vector& result_vector,
                               CastParameters& parameters) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported type for try cast to geometry"));
  }
};

template<>
bool TryCastToGeometry::Operation(string_t input, string_t& result,
                                  Vector& result_vector,
                                  CastParameters& parameters);

//===--------------------------------------------------------------------===//
// Pointers
//===--------------------------------------------------------------------===//
struct CastFromPointer {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cast from pointer could not be performed!"));
  }
};
template<>
duckdb::string_t CastFromPointer::Operation(uintptr_t input, StringHeap& heap);

//! Parses the text produced by CastFromPointer; not registered as a SQL cast
struct CastToPointer {
  template<typename SRC, typename DST>
  static inline DST Operation(SRC input) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cast to pointer could not be performed!"));
  }
};
template<>
uintptr_t CastToPointer::Operation(string_t input);

//===--------------------------------------------------------------------===//
// Types
//===--------------------------------------------------------------------===//
struct CastFromType {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cast from pointer could not be performed!"));
  }
};
template<>
duckdb::string_t CastFromType::Operation(string_t input, StringHeap& heap);

}  // namespace duckdb
