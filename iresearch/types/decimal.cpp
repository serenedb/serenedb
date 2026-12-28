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

#include "iresearch/types/decimal.hpp"

#include "iresearch/types/text/to_string.hpp"

namespace duckdb {

constexpr uint8_t Decimal::MAX_WIDTH_DECIMAL;

template<typename SIGNED>
std::string TemplatedDecimalToString(SIGNED value, uint8_t width,
                                     uint8_t scale) {
  auto len = DecimalToString::DecimalLength<SIGNED>(value, width, scale);
  auto data =
    std::make_unique_for_overwrite<char[]>(UnsafeNumericCast<size_t>(len + 1));
  DecimalToString::FormatDecimal<SIGNED>(value, width, scale, data.get(),
                                         UnsafeNumericCast<idx_t>(len));
  return std::string(data.get(), UnsafeNumericCast<uint32_t>(len));
}

std::string Decimal::ToString(int16_t value, uint8_t width, uint8_t scale) {
  return TemplatedDecimalToString<int16_t>(value, width, scale);
}

std::string Decimal::ToString(int32_t value, uint8_t width, uint8_t scale) {
  return TemplatedDecimalToString<int32_t>(value, width, scale);
}

std::string Decimal::ToString(int64_t value, uint8_t width, uint8_t scale) {
  return TemplatedDecimalToString<int64_t>(value, width, scale);
}

std::string Decimal::ToString(hugeint_t value, uint8_t width, uint8_t scale) {
  auto len = DecimalToString::DecimalLength(value, width, scale);
  auto data =
    std::make_unique_for_overwrite<char[]>(UnsafeNumericCast<size_t>(len + 1));
  DecimalToString::FormatDecimal(value, width, scale, data.get(),
                                 UnsafeNumericCast<idx_t>(len));
  return std::string(data.get(), UnsafeNumericCast<uint32_t>(len));
}

}  // namespace duckdb
