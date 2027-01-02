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
#include "iresearch/types/operator/temporal_cast.hpp"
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

template<typename T>
bool TextToNumber(string_t input, T& result, bool strict);

template<typename T>
struct TextToTemporal {
  static bool Try(string_t input, T& result, bool strict);
  static bool Try(string_t input, T& result, CastParameters& parameters);
  static T Get(string_t input);
};

template<typename SRC, typename DST>
inline constexpr bool IS_TEXT_TO_TEMPORAL =
  std::is_same_v<SRC, string_t> &&
  (std::is_same_v<DST, date_t> || TemporalCast::IS_TIME<DST> ||
   TemporalCast::IS_TIMESTAMP<DST>);

inline bool TryCastStringBool(std::string_view value, bool& result,
                              bool strict) {
  static constexpr auto kWord = [](std::string_view text) {
    uint64_t word = 0;
    for (const char letter : text) {
      word = word << 8 | static_cast<uint8_t>(letter | 0x20);
    }
    return word;
  };
  if (!strict) {
    value = absl::StripAsciiWhitespace(value);
  }
  if (value.size() > 5) {
    return false;
  }
  switch (kWord(value)) {
    case kWord("t"):
    case kWord("true"):
    case kWord("yes"):
      result = true;
      return true;
    case kWord("f"):
    case kWord("false"):
    case kWord("no"):
      result = false;
      return true;
    case kWord("tr"):
    case kWord("tru"):
    case kWord("y"):
    case kWord("ye"):
    case kWord("on"):
      result = true;
      return !strict;
    case kWord("fa"):
    case kWord("fal"):
    case kWord("fals"):
    case kWord("n"):
    case kWord("of"):
    case kWord("off"):
      result = false;
      return !strict;
    case kWord("0"):
    case kWord("1"):
      result = value[0] == '1';
      return !strict && (result || value[0] == '0');
    default:
      return false;
  }
}

struct TryCast {
  static std::string NoCastText(std::string_view source,
                                std::string_view target);
  [[noreturn]] static void ThrowNoCast(PhysicalType source,
                                       PhysicalType target);

  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, bool strict = false) {
    if constexpr (TypeIsNumber<SRC>() && TypeIsNumber<DST>()) {
      return NumericTryCast::Operation(input, result);
    } else if constexpr (TemporalCast::Exists<SRC, DST>()) {
      return TemporalCast::Try(input, result);
    } else if constexpr (IS_TEXT_TO_TEMPORAL<SRC, DST>) {
      return TextToTemporal<DST>::Try(input, result, strict);
    } else if constexpr (std::is_same_v<SRC, string_t> &&
                         std::is_same_v<DST, bool>) {
      return TryCastStringBool(input.AsView(), result, strict);
    } else if constexpr (std::is_same_v<SRC, string_t> && TypeIsNumber<DST>()) {
      return TextToNumber(input, result, strict);
    } else {
      ThrowNoCast(GetTypeId<SRC>(), GetTypeId<DST>());
    }
  }
};

inline std::string CastStringExceptionText(std::string_view input,
                                           std::string_view target) {
  return absl::StrCat("Could not convert string '", input, "' to ", target);
}

template<typename SRC, typename DST>
static std::string CastExceptionText(SRC input) {
  if constexpr (std::is_same_v<SRC, string_t>) {
    return CastStringExceptionText(ConvertToString::Operation<SRC>(input),
                                   magic_enum::enum_name(GetTypeId<DST>()));
  } else if constexpr (std::is_same_v<SRC, bignum_t> &&
                       std::is_same_v<DST, double>) {
    return absl::StrCat("Could not convert bignum '",
                        ConvertToString::Operation(input), "' to Double");
  } else if constexpr (std::is_same_v<SRC, bignum_t>) {
    return absl::StrCat("BIGNUM value ", ConvertToString::Operation(input),
                        " is out of range for type ",
                        magic_enum::enum_name(GetTypeId<DST>()));
  } else if constexpr (TypeIsNumber<SRC>() && TypeIsNumber<DST>()) {
    return absl::StrCat(
      "Type ", magic_enum::enum_name(GetTypeId<SRC>()), " with value ",
      ConvertToString::Operation<SRC>(input),
      " can't be cast because the value is out of range for the destination "
      "type ",
      magic_enum::enum_name(GetTypeId<DST>()));
  } else {
    return absl::StrCat("Type ", magic_enum::enum_name(GetTypeId<SRC>()),
                        " with value ", ConvertToString::Operation<SRC>(input),
                        " can't be cast to the destination type ",
                        magic_enum::enum_name(GetTypeId<DST>()));
  }
}

template<typename SRC>
static std::string CastExceptionText(SRC input,
                                     const LogicalType& target_type) {
  if constexpr (std::is_same_v<SRC, string_t>) {
    return CastStringExceptionText(ConvertToString::Operation<SRC>(input),
                                   target_type.ToString());
  } else {
    return absl::StrCat("Type ", magic_enum::enum_name(GetTypeId<SRC>()),
                        " with value ", ConvertToString::Operation<SRC>(input),
                        " can't be cast to the destination type ",
                        target_type.ToString());
  }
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
  template<typename DST, typename SRC>
  [[noreturn]] static void ThrowFails(SRC input) {
    THROW_SQL_ERROR(ERR_CODE((kCastErrcode<SRC, DST>)),
                    ERR_MSG(CastExceptionText<SRC, DST>(input)));
  }

  template<typename SRC, typename DST>
  static inline DST Operation(SRC input) {
    if constexpr (TemporalCast::IS_TIMESTAMP<SRC> &&
                  TemporalCast::Exists<SRC, DST>()) {
      return TemporalCast::FromTimestamp<DST>(input);
    } else if constexpr (IS_TEXT_TO_TEMPORAL<SRC, DST>) {
      return TextToTemporal<DST>::Get(input);
    } else {
      DST result;
      if (!TryCast::Operation(input, result)) [[unlikely]] {
        ThrowFails<DST>(input);
      }
      return result;
    }
  }
};

struct HandleCastError {
  static void AssignError(std::string_view error_message,
                          CastParameters& parameters, int errcode,
                          std::string_view hint = {});
  static void AssignError(std::string_view error_message,
                          std::string* error_message_ptr, int errcode,
                          optional_ptr<const Identifier> source_name = nullptr,
                          QueryLocation error_location = QueryLocation(),
                          std::string_view hint = {});
  static void AssignStringToDecimalError(string_t input, uint8_t width,
                                         uint8_t scale, char decimal_separator,
                                         CastParameters& parameters);
  static void AssignStringToTimeError(string_t input,
                                      CastParameters& parameters);
};

}  // namespace duckdb
