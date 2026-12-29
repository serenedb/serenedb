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
#include "iresearch/utils/error/conversion_exception.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct CastParameters;
struct ValidityMask;
class Vector;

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

struct TryCast {
  static ConversionException UnimplementedErrorMessage(PhysicalType source,
                                                       PhysicalType target);
  static std::string UnimplementedCastMessage(const LogicalType& source,
                                              const LogicalType& target);

  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, bool strict = false) {
    if constexpr (TypeIsNumber<SRC>() && TypeIsNumber<DST>()) {
      return NumericTryCast::Operation(input, result);
    } else if constexpr (TemporalCast::Exists<SRC, DST>()) {
      return TemporalCast::Try(input, result);
    } else if constexpr (IS_TEXT_TO_TEMPORAL<SRC, DST>) {
      return TextToTemporal<DST>::Try(input, result, strict);
    } else {
      throw UnimplementedErrorMessage(GetTypeId<SRC>(), GetTypeId<DST>());
    }
  }
};

struct TryCastErrorMessage {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result,
                        CastParameters& parameters) = delete;

  template<typename SRC, typename DST>
    requires IS_TEXT_TO_TEMPORAL<SRC, DST>
  static bool Operation(SRC input, DST& result, CastParameters& parameters) {
    return TextToTemporal<DST>::Try(input, result, parameters);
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

struct Cast {
  template<typename SRC, typename DST>
  static inline DST Operation(SRC input) {
    if constexpr (TemporalCast::IS_TIMESTAMP<SRC> &&
                  TemporalCast::Exists<SRC, DST>()) {
      return TemporalCast::FromTimestamp<DST>(input);
    } else if constexpr (IS_TEXT_TO_TEMPORAL<SRC, DST>) {
      return TextToTemporal<DST>::Get(input);
    } else {
      DST result;
      if (!TryCast::Operation(input, result)) {
        throw InvalidInputException(CastExceptionText<SRC, DST>(input));
      }
      return result;
    }
  }
};

struct HandleCastError {
  static constexpr std::string_view NUMERIC_VALUE_OUT_OF_RANGE =
    "NUMERIC_VALUE_OUT_OF_RANGE";
  static constexpr std::string_view DATETIME_VALUE_OUT_OF_RANGE =
    "DATETIME_VALUE_OUT_OF_RANGE";
  static constexpr std::string_view FEATURE_NOT_SUPPORTED =
    "FEATURE_NOT_SUPPORTED";

  static void AssignError(std::string_view error_message,
                          CastParameters& parameters,
                          std::string_view error_subtype = std::string_view());
  static void AssignError(std::string_view error_message,
                          std::string* error_message_ptr,
                          optional_ptr<const Identifier> source_name = nullptr,
                          QueryLocation error_location = QueryLocation(),
                          std::string_view error_subtype = std::string_view());
  static void AssignStringToDecimalError(string_t input, uint8_t width,
                                         uint8_t scale, char decimal_separator,
                                         CastParameters& parameters);
};

//===--------------------------------------------------------------------===//
// String -> Numeric Casts
//===--------------------------------------------------------------------===//
inline bool TryCastStringBool(std::string_view value, bool& result,
                              bool strict) {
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
// String -> Interval Casts
//===--------------------------------------------------------------------===//
template<>
bool TryCastErrorMessage::Operation(string_t input, interval_t& result,
                                    CastParameters& parameters);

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
};
template<>
bool TryCastBlobToUUID::Operation(string_t input, hugeint_t& result,
                                  Vector& result_vector,
                                  CastParameters& parameters);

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
