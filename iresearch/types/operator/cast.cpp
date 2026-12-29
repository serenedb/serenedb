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
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

ConversionException TryCast::UnimplementedErrorMessage(PhysicalType source,
                                                       PhysicalType target) {
  return ConversionException("Unimplemented type for cast (%s -> %s)", source,
                             target);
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
static bool TryParseNumber(string_t input, T& result, bool strict) {
  return TextParse::WithDuckDBForm(strict, [&](auto form) {
    return TextParse::Number<decltype(form)>(input.GetData(), input.GetSize(),
                                             TextParse::Limit(input), '.',
                                             result)
      .Ok();
  });
}

template<>
bool TryCast::Operation(string_t input, bool& result, bool strict) {
  return TryCastStringBool(input.AsView(), result, strict);
}
template<>
bool TryCast::Operation(string_t input, int8_t& result, bool strict) {
  return TryParseNumber(input, result, strict);
}
template<>
bool TryCast::Operation(string_t input, int16_t& result, bool strict) {
  return TryParseNumber(input, result, strict);
}
template<>
bool TryCast::Operation(string_t input, int32_t& result, bool strict) {
  return TryParseNumber(input, result, strict);
}
template<>
bool TryCast::Operation(string_t input, int64_t& result, bool strict) {
  return TryParseNumber(input, result, strict);
}

template<>
bool TryCast::Operation(string_t input, uint8_t& result, bool strict) {
  return TryParseNumber(input, result, strict);
}
template<>
bool TryCast::Operation(string_t input, uint16_t& result, bool strict) {
  return TryParseNumber(input, result, strict);
}
template<>
bool TryCast::Operation(string_t input, uint32_t& result, bool strict) {
  return TryParseNumber(input, result, strict);
}
template<>
bool TryCast::Operation(string_t input, uint64_t& result, bool strict) {
  return TryParseNumber(input, result, strict);
}

template<>
bool TryCast::Operation(string_t input, float& result, bool strict) {
  return TryParseNumber(input, result, strict);
}

template<>
bool TryCast::Operation(string_t input, double& result, bool strict) {
  return TryParseNumber(input, result, strict);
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
    if (!absl::IsHexDigit(data[i]) ||
        address > (std::numeric_limits<uint64_t>::max() >> 4)) {
      throw ConversionException("Could not convert string '%s' to a pointer",
                                input.AsView());
    }
    address = (address << 4) | absl::HexDigitValue(data[i]);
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
  result = StringVector::EmptyString(result_vector, Bit::BitStringSize(input));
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
    return Geometry::FromString(input, result, heap, parameters.strict,
                                parameters.source_location);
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
static std::string TemporalTextError(TextFailure failure,
                                     std::string_view input) {
  if constexpr (TemporalCast::IS_TIME<T>) {
    return Time::ConversionError(input);
  } else {
    using KIND = std::conditional_t<std::is_same_v<T, date_t>, Date, Timestamp>;
    if (failure == TextFailure::RANGE || failure == TextFailure::MONTH) {
      return KIND::RangeError(input);
    }
    return failure == TextFailure::OFFSET && TemporalCast::IS_TIMESTAMP<T>
             ? Timestamp::UnsupportedTimezoneError(input)
             : KIND::FormatError(input);
  }
}

template<typename T>
IRS_NO_INLINE static bool TemporalTextFails(TextFailure failure, string_t input,
                                            CastParameters& parameters) {
  HandleCastError::AssignError(TemporalTextError<T>(failure, input.AsView()),
                               parameters);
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
  return TryParseNumber(input, result, strict);
}

template<>
bool TryCast::Operation(string_t input, uhugeint_t& result, bool strict) {
  return TryParseNumber(input, result, strict);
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

}  // namespace duckdb
