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

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <type_traits>

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/logical_type.hpp"

namespace duckdb {

template<typename PHYSICAL_TYPE>
struct DecimalWidth {};

template<>
struct DecimalWidth<int16_t> {
  static constexpr uint8_t max = 4;
};

template<>
struct DecimalWidth<int32_t> {
  static constexpr uint8_t max = 9;
};

template<>
struct DecimalWidth<int64_t> {
  static constexpr uint8_t max = 18;
};

template<>
struct DecimalWidth<hugeint_t> {
  static constexpr uint8_t max = 38;
};

//! The Decimal class is a static class that holds helper functions for the
//! Decimal type
class Decimal {
 public:
  static constexpr uint8_t MAX_WIDTH_INT16 = DecimalWidth<int16_t>::max;
  static constexpr uint8_t MAX_WIDTH_INT32 = DecimalWidth<int32_t>::max;
  static constexpr uint8_t MAX_WIDTH_INT64 = DecimalWidth<int64_t>::max;
  static constexpr uint8_t MAX_WIDTH_INT128 = DecimalWidth<hugeint_t>::max;
  static constexpr uint8_t MAX_WIDTH_DECIMAL = MAX_WIDTH_INT128;

 public:
  //! Whether width/scale form a valid DECIMAL type: width in [1,
  //! MAX_WIDTH_DECIMAL] and scale not exceeding width.
  static bool IsValidWidthScale(uint8_t width, uint8_t scale) {
    return width >= 1 && width <= MAX_WIDTH_DECIMAL && scale <= width;
  }
  static constexpr bool FitsInt128Width(hugeint_t value) {
    constexpr absl::uint128 kTenTo19 = 10'000'000'000'000'000'000u;
    constexpr absl::uint128 kMax = kTenTo19 * kTenTo19 - 1;
    return value.ToUint128() + kMax <= 2 * kMax;
  }
  static std::string ToString(hugeint_t value, uint8_t scale);

  template<typename T>
  static void EncodeBigEndian(const T& value, idx_t size, data_ptr_t out) {
    if constexpr (std::is_same_v<T, hugeint_t>) {
      const uint64_t bytes[] = {
        absl::big_endian::FromHost64(static_cast<uint64_t>(value.upper)),
        absl::big_endian::FromHost64(value.lower)};
      memcpy(out, const_data_ptr_cast(bytes) + sizeof(bytes) - size, size);
    } else {
      const auto bytes = absl::big_endian::FromHost64(
        static_cast<uint64_t>(static_cast<int64_t>(value)));
      memcpy(out, const_data_ptr_cast(&bytes) + sizeof(bytes) - size, size);
    }
  }

  template<typename T>
  static idx_t EncodeShortest(const T& value,
                              data_t (&out)[sizeof(hugeint_t)]) {
    idx_t bits;
    if constexpr (std::is_same_v<T, hugeint_t>) {
      const auto sign = static_cast<uint64_t>(value.upper >> 63);
      const auto high = static_cast<uint64_t>(value.upper) ^ sign;
      bits = high != 0 ? 64 + std::bit_width(high)
                       : std::bit_width(value.lower ^ sign);
    } else {
      const auto wide = static_cast<int64_t>(value);
      bits = std::bit_width(static_cast<uint64_t>(wide ^ (wide >> 63)));
    }
    const auto size = bits / 8 + 1;
    EncodeBigEndian(value, size, out);
    return size;
  }

  template<typename T>
  static bool TryDecodeBigEndian(const_data_ptr_t bytes, idx_t size,
                                 T& result) {
    int64_t value = size != 0 ? static_cast<int8_t>(bytes[0]) : 0;
    if (size > sizeof(hugeint_t)) {
      const auto sign = static_cast<uint8_t>(value >> 7);
      const auto* const end = bytes + size;
      const auto* const last = end - sizeof(hugeint_t);
      if (std::find_if(bytes, last,
                       [&](uint8_t byte) { return byte != sign; }) != last ||
          ((*last ^ sign) & 0x80) != 0) {
        return false;
      }
      bytes = last;
      size = sizeof(hugeint_t);
    }
    if (size > sizeof(int64_t)) {
      const auto high = static_cast<int64_t>(absl::big_endian::Load64(bytes));
      const uint64_t low = absl::big_endian::Load64(bytes + size - sizeof(low));
      return Hugeint::TryCast(
        hugeint_t::FromInt128(
          (absl::int128(high) << static_cast<int>(8 * (size - sizeof(low)))) |
          low),
        result);
    }
    if (size >= sizeof(int32_t)) {
      const uint32_t low = absl::big_endian::Load32(bytes + size - sizeof(low));
      value = static_cast<int32_t>(absl::big_endian::Load32(bytes));
      value = value << (8 * (size - sizeof(low))) | low;
    } else {
      for (idx_t i = 1; i < size; ++i) {
        value = value << 8 | bytes[i];
      }
    }
    return Hugeint::TryCast(hugeint_t(value), result);
  }
};

}  // namespace duckdb
