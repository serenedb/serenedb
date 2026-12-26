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

#pragma once

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/common/assert.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/exception/conversion_exception.hpp"
#include "iresearch/common/hugeint.hpp"
#include "iresearch/common/operator/convert_to_string.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/bit.hpp"
#include "iresearch/common/types/null_value.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"

namespace duckdb {

struct CastParameters;
struct ValidityMask;
class Vector;

struct TryCast {
  static ConversionException UnimplementedErrorMessage(
    PhysicalType source, PhysicalType target,
    optional_ptr<CastParameters> parameters);
  static std::string UnimplementedCastMessage(const LogicalType& source,
                                              const LogicalType& target);

  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, bool strict = false) {
    throw UnimplementedErrorMessage(GetTypeId<SRC>(), GetTypeId<DST>(),
                                    nullptr);
  }
};

struct TryCastErrorMessage {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result,
                               CastParameters& parameters) {
    throw TryCast::UnimplementedErrorMessage(GetTypeId<SRC>(), GetTypeId<DST>(),
                                             parameters);
  }
};

struct TryCastErrorMessageCommaSeparated {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result,
                               CastParameters& parameters) {
    throw TryCast::UnimplementedErrorMessage(GetTypeId<SRC>(), GetTypeId<DST>(),
                                             parameters);
  }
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

struct Cast {
  template<typename SRC, typename DST>
  static inline DST Operation(SRC input) {
    DST result;
    if (!TryCast::Operation(input, result)) {
      throw InvalidInputException(CastExceptionText<SRC, DST>(input));
    }
    return result;
  }
};

struct HandleCastError {
  static constexpr std::string_view NUMERIC_VALUE_OUT_OF_RANGE =
    "NUMERIC_VALUE_OUT_OF_RANGE";
  static constexpr std::string_view FEATURE_NOT_SUPPORTED =
    "FEATURE_NOT_SUPPORTED";
  static constexpr std::string_view CANNOT_COERCE = "CANNOT_COERCE";
  static constexpr std::string_view INVALID_DATETIME_FORMAT =
    "INVALID_DATETIME_FORMAT";
  static constexpr std::string_view DATETIME_FIELD_OVERFLOW =
    "DATETIME_FIELD_OVERFLOW";

  //! Tells a number that doesn't fit from a text that isn't a number
  static std::string_view NumberSubtype(string_t input);
  template<typename SRC, typename DST>
  static std::string_view Subtype(SRC input) {
    if (std::is_same_v<SRC, string_t> && std::is_same_v<DST, interval_t>) {
      return INVALID_DATETIME_FORMAT;
    }
    if (std::is_same_v<DST, bool> || !TypeIsNumber<DST>()) {
      return {};
    }
    if constexpr (std::is_same_v<SRC, string_t>) {
      return NumberSubtype(input);
    } else {
      return TypeIsNumber<SRC>() ? NUMERIC_VALUE_OUT_OF_RANGE
                                 : std::string_view();
    }
  }

  static void AssignError(std::string_view error_message,
                          CastParameters& parameters,
                          std::string_view error_subtype = std::string_view());
  static void AssignError(std::string_view error_message,
                          std::string* error_message_ptr,
                          optional_ptr<const Expression> cast_source = nullptr,
                          QueryLocation error_location = QueryLocation(),
                          std::string_view error_subtype = std::string_view());
  static void AssignStringToDecimalError(string_t input, uint8_t width,
                                         uint8_t scale, char decimal_separator,
                                         CastParameters& parameters);
};

//===--------------------------------------------------------------------===//
// Cast bool -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(bool input, bool& result, bool strict);
template<>
bool TryCast::Operation(bool input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(bool input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(bool input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(bool input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(bool input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(bool input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(bool input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(bool input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(bool input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(bool input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(bool input, float& result, bool strict);
template<>
bool TryCast::Operation(bool input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Cast int8_t -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(int8_t input, bool& result, bool strict);
template<>
bool TryCast::Operation(int8_t input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(int8_t input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(int8_t input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(int8_t input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(int8_t input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(int8_t input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(int8_t input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(int8_t input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(int8_t input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(int8_t input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(int8_t input, float& result, bool strict);
template<>
bool TryCast::Operation(int8_t input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Cast int16_t -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(int16_t input, bool& result, bool strict);
template<>
bool TryCast::Operation(int16_t input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(int16_t input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(int16_t input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(int16_t input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(int16_t input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(int16_t input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(int16_t input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(int16_t input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(int16_t input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(int16_t input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(int16_t input, float& result, bool strict);
template<>
bool TryCast::Operation(int16_t input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Cast int32_t -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(int32_t input, bool& result, bool strict);
template<>
bool TryCast::Operation(int32_t input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(int32_t input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(int32_t input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(int32_t input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(int32_t input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(int32_t input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(int32_t input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(int32_t input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(int32_t input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(int32_t input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(int32_t input, float& result, bool strict);
template<>
bool TryCast::Operation(int32_t input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Cast int64_t -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(int64_t input, bool& result, bool strict);
template<>
bool TryCast::Operation(int64_t input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(int64_t input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(int64_t input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(int64_t input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(int64_t input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(int64_t input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(int64_t input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(int64_t input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(int64_t input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(int64_t input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(int64_t input, float& result, bool strict);
template<>
bool TryCast::Operation(int64_t input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Cast hugeint_t -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(hugeint_t input, bool& result, bool strict);
template<>
bool TryCast::Operation(hugeint_t input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(hugeint_t input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(hugeint_t input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(hugeint_t input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(hugeint_t input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(hugeint_t input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(hugeint_t input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(hugeint_t input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(hugeint_t input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(hugeint_t input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(hugeint_t input, float& result, bool strict);
template<>
bool TryCast::Operation(hugeint_t input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Cast uhugeint_t -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(uhugeint_t input, bool& result, bool strict);
template<>
bool TryCast::Operation(uhugeint_t input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(uhugeint_t input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(uhugeint_t input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(uhugeint_t input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(uhugeint_t input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(uhugeint_t input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(uhugeint_t input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(uhugeint_t input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(uhugeint_t input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(uhugeint_t input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(uhugeint_t input, float& result, bool strict);
template<>
bool TryCast::Operation(uhugeint_t input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Cast uint8_t -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(uint8_t input, bool& result, bool strict);
template<>
bool TryCast::Operation(uint8_t input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(uint8_t input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(uint8_t input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(uint8_t input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(uint8_t input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(uint8_t input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(uint8_t input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(uint8_t input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(uint8_t input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(uint8_t input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(uint8_t input, float& result, bool strict);
template<>
bool TryCast::Operation(uint8_t input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Cast uint16_t -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(uint16_t input, bool& result, bool strict);
template<>
bool TryCast::Operation(uint16_t input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(uint16_t input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(uint16_t input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(uint16_t input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(uint16_t input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(uint16_t input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(uint16_t input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(uint16_t input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(uint16_t input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(uint16_t input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(uint16_t input, float& result, bool strict);
template<>
bool TryCast::Operation(uint16_t input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Cast uint32_t -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(uint32_t input, bool& result, bool strict);
template<>
bool TryCast::Operation(uint32_t input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(uint32_t input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(uint32_t input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(uint32_t input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(uint32_t input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(uint32_t input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(uint32_t input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(uint32_t input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(uint32_t input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(uint32_t input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(uint32_t input, float& result, bool strict);
template<>
bool TryCast::Operation(uint32_t input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Cast uint64_t -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(uint64_t input, bool& result, bool strict);
template<>
bool TryCast::Operation(uint64_t input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(uint64_t input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(uint64_t input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(uint64_t input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(uint64_t input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(uint64_t input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(uint64_t input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(uint64_t input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(uint64_t input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(uint64_t input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(uint64_t input, float& result, bool strict);
template<>
bool TryCast::Operation(uint64_t input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Cast float -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(float input, bool& result, bool strict);
template<>
bool TryCast::Operation(float input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(float input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(float input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(float input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(float input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(float input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(float input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(float input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(float input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(float input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(float input, float& result, bool strict);
template<>
bool TryCast::Operation(float input, double& result, bool strict);

//===--------------------------------------------------------------------===//
// Cast double -> Numeric
//===--------------------------------------------------------------------===//
template<>
bool TryCast::Operation(double input, bool& result, bool strict);
template<>
bool TryCast::Operation(double input, int8_t& result, bool strict);
template<>
bool TryCast::Operation(double input, int16_t& result, bool strict);
template<>
bool TryCast::Operation(double input, int32_t& result, bool strict);
template<>
bool TryCast::Operation(double input, int64_t& result, bool strict);
template<>
bool TryCast::Operation(double input, hugeint_t& result, bool strict);
template<>
bool TryCast::Operation(double input, uhugeint_t& result, bool strict);
template<>
bool TryCast::Operation(double input, uint8_t& result, bool strict);
template<>
bool TryCast::Operation(double input, uint16_t& result, bool strict);
template<>
bool TryCast::Operation(double input, uint32_t& result, bool strict);
template<>
bool TryCast::Operation(double input, uint64_t& result, bool strict);
template<>
bool TryCast::Operation(double input, float& result, bool strict);
template<>
bool TryCast::Operation(double input, double& result, bool strict);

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
template<>
bool TryCastErrorMessage::Operation(string_t input, float& result,
                                    CastParameters& parameters);
template<>
bool TryCastErrorMessage::Operation(string_t input, double& result,
                                    CastParameters& parameters);
template<>
bool TryCastErrorMessageCommaSeparated::Operation(string_t input, float& result,
                                                  CastParameters& parameters);
template<>
bool TryCastErrorMessageCommaSeparated::Operation(string_t input,
                                                  double& result,
                                                  CastParameters& parameters);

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
    throw InternalException("Unsupported type for try cast to time (ns)");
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
    throw duckdb::NotImplementedException(
      "Cast to string could not be performed!");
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
    throw duckdb::NotImplementedException(
      "Cast to string could not be performed!");
  }
};

struct CastFromTimestampMS {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    throw duckdb::NotImplementedException(
      "Cast to string could not be performed!");
  }
};

struct CastFromTimestampSec {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    throw duckdb::NotImplementedException(
      "Cast to string could not be performed!");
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
    throw duckdb::NotImplementedException(
      "Cast from blob could not be performed!");
  }
};
template<>
duckdb::string_t CastFromBlob::Operation(duckdb::string_t input,
                                         StringHeap& heap);

struct CastFromBlobToBit {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    throw NotImplementedException("Cast from blob could not be performed!");
  }
};
template<>
string_t CastFromBlobToBit::Operation(string_t input, StringHeap& heap);

struct TryCastToBlob {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, Vector& result_vector,
                               CastParameters& parameters) {
    throw InternalException("Unsupported type for try cast to blob");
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
    throw duckdb::NotImplementedException(
      "Cast from bit could not be performed!");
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
        parameters);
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
    return heap.AddBlob(Bit::BitToBlob(input));
  }
};

struct TryCastToBit {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, Vector& result_vector,
                               CastParameters& parameters) {
    throw InternalException("Unsupported type for try cast to bit");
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
    throw duckdb::NotImplementedException(
      "Cast from uuid could not be performed!");
  }
};
template<>
duckdb::string_t CastFromUUID::Operation(duckdb::hugeint_t input,
                                         StringHeap& heap);

struct TryCastToUUID {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, Vector& result_vector,
                               CastParameters& parameters) {
    throw InternalException("Unsupported type for try cast to uuid");
  }
};

template<>
bool TryCastToUUID::Operation(string_t input, hugeint_t& result,
                              Vector& result_vector,
                              CastParameters& parameters);

struct CastFromUUIDToBlob {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    throw duckdb::NotImplementedException(
      "Cast from uuid to blob could not be performed!");
  }
};
template<>
duckdb::string_t CastFromUUIDToBlob::Operation(duckdb::hugeint_t input,
                                               StringHeap& heap);

struct TryCastBlobToUUID {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, Vector& result_vector,
                               CastParameters& parameters) {
    throw InternalException("Unsupported type for try cast blob to uuid");
  }
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, bool strict) {
    throw InternalException("Unsupported type for try cast blob to uuid");
  }
};
template<>
bool TryCastBlobToUUID::Operation(string_t input, hugeint_t& result,
                                  Vector& result_vector,
                                  CastParameters& parameters);
template<>
bool TryCastBlobToUUID::Operation(string_t input, hugeint_t& result,
                                  bool strict);

struct CastFromUUIDToUHugeint {
  template<typename SRC, typename DST>
  static inline DST Operation(SRC input) {
    throw duckdb::NotImplementedException(
      "Cast from uuid to uhugeint could not be performed!");
  }
};
template<>
duckdb::uhugeint_t CastFromUUIDToUHugeint::Operation(duckdb::hugeint_t input);

struct CastFromUHugeintToUUID {
  template<typename SRC, typename DST>
  static inline DST Operation(SRC input) {
    throw duckdb::NotImplementedException(
      "Cast from uhugeint to uuid could not be performed!");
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
    throw InternalException("Unsupported type for try cast to geometry");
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
    throw duckdb::NotImplementedException(
      "Cast from pointer could not be performed!");
  }
};
template<>
duckdb::string_t CastFromPointer::Operation(uintptr_t input, StringHeap& heap);

//! Parses the text produced by CastFromPointer; not registered as a SQL cast
struct CastToPointer {
  template<typename SRC, typename DST>
  static inline DST Operation(SRC input) {
    throw duckdb::NotImplementedException(
      "Cast to pointer could not be performed!");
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
    throw duckdb::NotImplementedException(
      "Cast from pointer could not be performed!");
  }
};
template<>
duckdb::string_t CastFromType::Operation(string_t input, StringHeap& heap);

}  // namespace duckdb
