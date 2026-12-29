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

#include "iresearch/types/operator/convert_to_string.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/string_cast.hpp"
#include "iresearch/types/string_heap.hpp"

namespace duckdb {

template<typename T>
std::string StandardStringCast(T input) {
  StringHeap heap;
  return StringCast::Operation(input, heap).GetString();
}

template<>
std::string ConvertToString::Operation(bool input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(int8_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(int16_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(int32_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(int64_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(uint8_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(uint16_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(uint32_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(uint64_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(hugeint_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(uhugeint_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(float input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(double input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(interval_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(date_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(dtime_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(dtime_ns_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(dtime_tz_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(timestamp_sec_t input) {
  StringHeap heap;
  return CastFromTimestampSec::Operation(input, heap).GetString();
}
template<>
std::string ConvertToString::Operation(timestamp_ms_t input) {
  StringHeap heap;
  return CastFromTimestampMS::Operation(input, heap).GetString();
}
template<>
std::string ConvertToString::Operation(timestamp_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(timestamp_ns_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(timestamp_tz_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(timestamp_tz_ns_t input) {
  return StandardStringCast(input);
}
template<>
std::string ConvertToString::Operation(string_t input) {
  return input.GetString();
}
template<>
std::string ConvertToString::Operation(bignum_t input) {
  constexpr uint32_t kShownBytes = 1024;
  const auto size = input.data.GetSize() - bignum::kHeaderBytes;
  return size > kShownBytes ? absl::StrCat("<", size, " bytes>")
                            : bignum::ToString(input);
}

}  // namespace duckdb
