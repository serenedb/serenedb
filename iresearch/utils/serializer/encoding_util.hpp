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

#include <bit>
#include <type_traits>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

struct EncodingUtil {
  // The largest number of bytes the LEB128 encoding of a T takes
  template<typename T>
  static constexpr idx_t MaxLEB128Size() {
    return (sizeof(T) * 8 + 6) / 7;
  }

  template<typename T>
  static constexpr idx_t LEB128Size(T value) {
    static_assert(std::is_unsigned<T>::value, "Must be unsigned");
    return (static_cast<idx_t>(std::bit_width(static_cast<T>(value | 1u))) +
            6) /
           7;
  }

  // Encode unsigned integer, returns the number of bytes written
  template<typename T>
  static idx_t EncodeUnsignedLEB128(data_ptr_t target, T value) {
    static_assert(std::is_integral<T>::value, "Must be integral");
    static_assert(std::is_unsigned<T>::value, "Must be unsigned");
    static_assert(sizeof(T) <= sizeof(uint64_t), "Must be uint64_t or smaller");

    idx_t offset = 0;
    while (value >= 0x80) [[unlikely]] {
      target[offset++] = static_cast<uint8_t>(value) | 0x80;
      value >>= 7;
    }
    target[offset++] = static_cast<uint8_t>(value);
    return offset;
  }

  template<typename T>
  static idx_t TryDecodeUnsignedLEB128(const_data_ptr_t source, idx_t available,
                                       T& result) {
    static_assert(std::is_integral<T>::value, "Must be integral");
    static_assert(std::is_unsigned<T>::value, "Must be unsigned");
    static_assert(sizeof(T) <= sizeof(uint64_t), "Must be uint64_t or smaller");

    result = 0;
    const idx_t limit =
      available < MaxLEB128Size<T>() ? available : MaxLEB128Size<T>();
    for (idx_t offset = 0; offset < limit; offset++) {
      const uint8_t byte = source[offset];
      result |= static_cast<T>(byte & 0x7F) << (7 * offset);
      if (!(byte & 0x80)) {
        return offset + 1;
      }
    }
    return 0;
  }

  // Decode unsigned integer, returns the number of bytes read
  template<typename T>
  static idx_t DecodeUnsignedLEB128(const_data_ptr_t source, T& result) {
    const auto size =
      TryDecodeUnsignedLEB128(source, MaxLEB128Size<T>(), result);
    if (size == 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATA_CORRUPTED),
        ERR_MSG("Failed to decode LEB128 integer: data may be corrupt"));
    }
    return size;
  }

  template<typename T>
  static typename std::make_signed<T>::type ZigZagDecode(T value) {
    static_assert(std::is_unsigned<T>::value, "Must be unsigned");
    return static_cast<typename std::make_signed<T>::type>((value >> 1) ^
                                                           (~(value & 1) + 1));
  }

  template<typename T>
  static typename std::make_unsigned<T>::type ZigZagEncode(T value) {
    static_assert(std::is_signed<T>::value, "Must be signed");
    using unsigned_type = typename std::make_unsigned<T>::type;
    return (static_cast<unsigned_type>(value) << 1) ^
           static_cast<unsigned_type>(value >> (sizeof(T) * 8 - 1));
  }

  // Encode signed integer, returns the number of bytes written
  template<typename T>
  static idx_t EncodeSignedLEB128(data_ptr_t target, T value) {
    static_assert(std::is_integral<T>::value, "Must be integral");
    static_assert(std::is_signed<T>::value, "Must be signed");
    static_assert(sizeof(T) <= sizeof(int64_t), "Must be int64_t or smaller");

    idx_t offset = 0;
    do {
      uint8_t byte = value & 0x7F;
      value >>= 7;

      // Determine whether more bytes are needed
      if ((value == 0 && (byte & 0x40) == 0) ||
          (value == -1 && (byte & 0x40))) {
        target[offset++] = byte;
        break;
      } else {
        byte |= 0x80;
        target[offset++] = byte;
      }
    } while (true);
    return offset;
  }

  // Decode signed integer, returns the number of bytes read
  template<typename T>
  static idx_t DecodeSignedLEB128(const_data_ptr_t source, T& result) {
    constexpr idx_t max_shift = sizeof(T) * 8;
    static_assert(std::is_integral<T>::value, "Must be integral");
    static_assert(std::is_signed<T>::value, "Must be signed");
    static_assert(sizeof(T) <= sizeof(int64_t), "Must be int64_t or smaller");

    // This is used to avoid undefined behavior when shifting into the sign bit
    using unsigned_type = typename std::make_unsigned<T>::type;

    result = 0;
    idx_t shift = 0;
    idx_t offset = 0;

    uint8_t byte;
    do {
      byte = source[offset++];
      if (shift >= max_shift) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATA_CORRUPTED),
          ERR_MSG("Failed to decode LEB128 integer: data may be corrupt"));
      }
      result |= static_cast<unsigned_type>(byte & 0x7F) << shift;
      shift += 7;
    } while (byte & 0x80);

    // Sign-extend if the most significant bit of the last byte is set
    if (shift < sizeof(T) * 8 && (byte & 0x40)) {
      result |= -(static_cast<unsigned_type>(1) << shift);
    }
    return offset;
  }

  template<typename T>
  static typename std::enable_if<std::is_signed<T>::value, idx_t>::type
  DecodeLEB128(const_data_ptr_t source, T& result) {
    return DecodeSignedLEB128(source, result);
  }

  template<typename T>
  static typename std::enable_if<std::is_unsigned<T>::value, idx_t>::type
  DecodeLEB128(const_data_ptr_t source, T& result) {
    return DecodeUnsignedLEB128(source, result);
  }

  template<typename T>
  static typename std::enable_if<std::is_signed<T>::value, idx_t>::type
  EncodeLEB128(data_ptr_t target, T value) {
    return EncodeSignedLEB128(target, value);
  }

  template<typename T>
  static typename std::enable_if<std::is_unsigned<T>::value, idx_t>::type
  EncodeLEB128(data_ptr_t target, T value) {
    return EncodeUnsignedLEB128(target, value);
  }
};

}  // namespace duckdb
