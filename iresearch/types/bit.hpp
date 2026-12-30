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

#include <span>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/debug/d_assert.hpp"

namespace duckdb {

using bitstring_t = duckdb::string_t;

//! The Bit class is a static class that holds helper functions for the BIT
//! type.
class Bit {
 public:
  //! Returns the number of bits in the bit string
  static idx_t BitLength(const bitstring_t& bits) {
    return OctetLength(bits) * 8 - static_cast<data_t>(*bits.GetPrefix());
  }
  //! Returns the number of set bits in the bit string
  static idx_t BitCount(bitstring_t bits);
  static idx_t CountDifferent(bitstring_t left, bitstring_t right);
  static idx_t CountCommon(bitstring_t left, bitstring_t right);
  //! Returns the number of bytes in the bit string
  static idx_t OctetLength(const bitstring_t& bits) {
    return bits.GetSize() - 1;
  }
  //! Extracts the nth bit from bit string; the first (leftmost) bit is indexed
  //! 0
  static idx_t GetBit(bitstring_t bit_string, idx_t n);
  static data_t SortKeyByte(bitstring_t bit_string, idx_t n) {
    return GetBit(bit_string, n) ? 3 : 2;
  }
  //! Sets the nth bit in bit string to newvalue; the first (leftmost) bit is
  //! indexed 0
  static void SetBit(bitstring_t& bit_string, idx_t n, idx_t new_value);
  //! Returns first starting index of the specified substring within bits, or
  //! zero if it's not present.
  static idx_t BitPosition(bitstring_t substring, bitstring_t bits);
  //! Converts bits to a string, writing the output to the designated output
  //! string. The string needs to have space for at least GetStringSize(bits)
  //! bytes.
  static void ToString(bitstring_t bits, char* output);
  static void ToLeftAligned(const bitstring_t& bits, uint8_t* output);
  static void FromLeftAligned(std::span<const uint8_t> input, idx_t bit_length,
                              char* output);
  //! Returns the bit size of a string -> bit conversion
  static bool TryGetBitStringSize(string_t str, idx_t& result_size,
                                  std::string* error_message);
  //! Convert a string to a bit
  static bool ToBit(string_t str, bitstring_t& output,
                    std::string* error_message);
  //! Convert a hexadecimal string, e.g., 'x2F', to a bit string
  static bool HexToBit(string_t str, bitstring_t& output,
                       std::string* error_message);

  static std::string ToBit(string_t str);

  //! output needs to have enough space allocated before calling this function
  //! (blob size + 1)
  static void BlobToBit(string_t blob, bitstring_t& output);

  //! output_str needs to have enough space allocated before calling this
  //! function (sizeof(T) + 1)
  template<typename T>
  static void NumericToBit(T numeric, bitstring_t& output_str);

  //! bit is expected to fit inside of output num (bit size <= sizeof(T) + 1)
  template<typename T>
  static void BitToNumeric(bitstring_t bit, T& output_num);

  template<typename T>
  static T BitToNumeric(bitstring_t bit);

  //! bit is expected to fit inside of output_blob (bit size = output_blob + 1)
  static void BitToBlob(const bitstring_t& bit, string_t& output_blob);

  //! Creates a new bitstring of determined length
  static void BitString(const string_t& input, idx_t len, bitstring_t& result);
  static void ExtendBitString(const bitstring_t& input, idx_t bit_length,
                              bitstring_t& result);
  static void SetEmptyBitString(bitstring_t& target, string_t& input);
  static void SetEmptyBitString(bitstring_t& target, idx_t len);
  static void CopyBits(const bitstring_t& source, idx_t from, idx_t count,
                       bitstring_t& target, idx_t to);
  static constexpr idx_t ComputeBitstringLen(idx_t len) {
    return 1 + len / 8 + (len % 8 != 0);
  }
  static bool ValidateInputBitString(const string_t& input,
                                     std::string* error_message);

  static void Concat(const bitstring_t& lhs, const bitstring_t& rhs,
                     bitstring_t& result);
  static void RightShift(const bitstring_t& bit_string, idx_t shift,
                         bitstring_t& result);
  static void LeftShift(const bitstring_t& bit_string, idx_t shift,
                        bitstring_t& result);
  static void BitwiseAnd(const bitstring_t& rhs, const bitstring_t& lhs,
                         bitstring_t& result);
  static void BitwiseOr(const bitstring_t& rhs, const bitstring_t& lhs,
                        bitstring_t& result);
  static void BitwiseXor(const bitstring_t& rhs, const bitstring_t& lhs,
                         bitstring_t& result);
  static void BitwiseNot(const bitstring_t& rhs, bitstring_t& result);

  static void Verify(const bitstring_t& input);

 private:
  static void ShiftRightBytes(const bitstring_t& input,
                              std::span<uint8_t> output, idx_t shift);
  static void Finalize(bitstring_t& str);
  static idx_t GetBitInternal(bitstring_t bit_string, idx_t n);
  static void SetBitInternal(bitstring_t& bit_string, idx_t n, idx_t new_value);
  static idx_t GetBitIndex(idx_t n);
  static uint8_t GetFirstByte(const bitstring_t& str);
};

//===--------------------------------------------------------------------===//
// Bit Template definitions
//===--------------------------------------------------------------------===//
template<typename T>
void Bit::NumericToBit(T numeric, bitstring_t& output_str) {
  D_ASSERT(output_str.GetSize() >= sizeof(T) + 1);

  auto le_numeric = absl::little_endian::FromHost(numeric);
  auto output = output_str.GetDataWriteable();
  auto data = const_data_ptr_cast(&le_numeric);

  *output = 0;  // set padding to 0
  ++output;
  for (idx_t idx = 0; idx < sizeof(T); ++idx) {
    output[idx] = static_cast<char>(data[sizeof(T) - idx - 1]);
  }
  Bit::Finalize(output_str);
}

template<typename T>
T Bit::BitToNumeric(bitstring_t bit) {
  T output;
  Bit::BitToNumeric(bit, output);
  return (output);
}

template<typename T>
void Bit::BitToNumeric(bitstring_t bit, T& output_num) {
  D_ASSERT(bit.GetSize() <= sizeof(T) + 1);

  output_num = 0;
  if (bit.GetSize() < 2) {
    return;
  }
  auto data = const_data_ptr_cast(bit.GetData());
  auto output = data_ptr_cast(&output_num);

  idx_t padded_byte_idx = sizeof(T) - bit.GetSize() + 1;
  output[sizeof(T) - 1 - padded_byte_idx] = GetFirstByte(bit);
  for (idx_t idx = padded_byte_idx + 1; idx < sizeof(T); ++idx) {
    output[sizeof(T) - 1 - idx] = data[1 + idx - padded_byte_idx];
  }
  output_num = absl::little_endian::ToHost(output_num);
}

}  // namespace duckdb
