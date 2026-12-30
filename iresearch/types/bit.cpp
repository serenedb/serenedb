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

#include "iresearch/types/bit.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>

#include <cstdint>
#include <cstring>

#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/conversion_exception.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {
namespace {

// **** helper functions ****
char ComputePadding(idx_t len) {
  return UnsafeNumericCast<char>((8 - (len % 8)) % 8);
}

idx_t GetBitPadding(const bitstring_t& bit_string) {
  auto data = const_data_ptr_cast(bit_string.GetData());
  D_ASSERT(idx_t(data[0]) < 8);
  return data[0];
}

enum class ShiftDirection : uint8_t {
  Left,
  Right,
};

template<ShiftDirection kDirection>
uint8_t ShiftBytes(const uint8_t* input, uint8_t* output, idx_t size,
                   idx_t shift, uint64_t carry = 0) {
  if (shift == 0) {
    std::memcpy(output, input, size);
    return 0;
  }
  constexpr bool kLeft = kDirection == ShiftDirection::Left;
  const auto apply = [&]<typename T>(T value) {
    constexpr auto kWidth = 8 * sizeof(T);
    const uint64_t word = value;
    const auto shifted =
      kLeft ? word << shift | carry : word >> shift | carry << (kWidth - shift);
    carry = kLeft ? word >> (kWidth - shift) : word;
    return static_cast<T>(shifted);
  };
  idx_t i = 0;
  for (; size - i >= sizeof(uint64_t); i += sizeof(uint64_t)) {
    const auto at = kLeft ? size - i - sizeof(uint64_t) : i;
    absl::big_endian::Store64(output + at,
                              apply(absl::big_endian::Load64(input + at)));
  }
  for (; i < size; ++i) {
    const auto at = kLeft ? size - i - 1 : i;
    output[at] = apply(input[at]);
  }
  return static_cast<uint8_t>(carry);
}

idx_t GetBitSize(const string_t& str) {
  std::string error_message;
  idx_t str_len;
  if (!Bit::TryGetBitStringSize(str, str_len, &error_message)) {
    throw ConversionException(error_message);
  }
  return str_len;
}

void ToBitThrow(string_t str, bitstring_t& output_str) {
  std::string error_message;
  if (!Bit::ToBit(str, output_str, &error_message)) {
    throw ConversionException(error_message);
  }
}

void AssignInvalidCharacterError(char c, std::string* error_message) {
  auto error =
    absl::StrCat("Invalid character encountered in string -> bit conversion: '",
                 std::string_view(&c, 1), "'");
  HandleCastError::AssignError(error, error_message);
}

bool GetByteFromHex(char char_1, char char_2, data_t& output,
                    std::string* error_message) {
  if (!absl::ascii_isxdigit(char_1)) {
    AssignInvalidCharacterError(char_1, error_message);
    return false;
  }
  if (!absl::ascii_isxdigit(char_2)) {
    AssignInvalidCharacterError(char_2, error_message);
    return false;
  }
  output = UnsafeNumericCast<uint8_t>(absl::HexDigitValue(char_1) << 4 |
                                      absl::HexDigitValue(char_2));
  return true;
}

}  // namespace

uint8_t Bit::GetFirstByte(const bitstring_t& str) {
  D_ASSERT(str.GetSize() > 1);

  auto data = const_data_ptr_cast(str.GetData());
  return data[1] & ((1 << (8 - data[0])) - 1);
}

void Bit::Finalize(bitstring_t& str) {
  // bit strings require all padding bits to be set to 1
  // this method sets all padding bits to 1
  if (const auto padding = GetBitPadding(str); padding != 0) {
    data_ptr_cast(str.GetDataWriteable())[1] |=
      static_cast<data_t>(0xFF00 >> padding);
  }
  str.Finalize();
  Bit::Verify(str);
}

void Bit::SetEmptyBitString(bitstring_t& target, string_t& input) {
  char* res_buf = target.GetDataWriteable();
  const char* buf = input.GetData();
  memset(res_buf, 0, input.GetSize());
  res_buf[0] = buf[0];
  Bit::Finalize(target);
}

void Bit::SetEmptyBitString(bitstring_t& target, idx_t len) {
  char* res_buf = target.GetDataWriteable();
  memset(res_buf, 0, target.GetSize());
  res_buf[0] = ComputePadding(len);
  Bit::Finalize(target);
}

// **** casting functions ****
void Bit::ToString(bitstring_t bits, char* output) {
  auto data = const_data_ptr_cast(bits.GetData());
  auto len = bits.GetSize();
  if (len < 2) {
    return;
  }

  idx_t padding = GetBitPadding(bits);
  idx_t output_idx = 0;
  for (idx_t bit_idx = padding; bit_idx < 8; bit_idx++) {
    output[output_idx++] = data[1] & (1 << (7 - bit_idx)) ? '1' : '0';
  }
  for (idx_t byte_idx = 2; byte_idx < len; byte_idx++) {
    for (idx_t bit_idx = 0; bit_idx < 8; bit_idx++) {
      output[output_idx++] = data[byte_idx] & (1 << (7 - bit_idx)) ? '1' : '0';
    }
  }
}

bool Bit::TryGetBitStringSize(string_t str, idx_t& str_len,
                              std::string* error_message) {
  auto len = str.GetSize();
  auto data = const_data_ptr_cast(str.GetData());
  idx_t bit_count = len != 0 && data[0] == 'x' ? 4 * (len - 1) : len;
  str_len = ComputeBitstringLen(bit_count);
  return true;
}

bool Bit::ToBit(string_t str, bitstring_t& output_str,
                std::string* error_message) {
  auto data = str.GetData();
  auto len = str.GetSize();
  if (len == 0) {
    Bit::SetEmptyBitString(output_str, 0);
    return true;
  }
  if (data[0] == 'x') {
    return HexToBit(str, output_str, error_message);
  }

  auto output = output_str.GetDataWriteable();

  char byte = 0;
  idx_t padded_byte = len % 8;
  for (idx_t i = 0; i < padded_byte; i++) {
    byte <<= 1;
    if (data[i] == '1') {
      byte |= 1;
    } else if (data[i] != '0') {
      AssignInvalidCharacterError(data[i], error_message);
      return false;
    }
  }
  if (padded_byte != 0) {
    *(output++) = UnsafeNumericCast<char>((
      8 - padded_byte));  // the first byte contains the number of padded zeroes
  }
  *(output++) = byte;

  for (idx_t byte_idx = padded_byte; byte_idx < len; byte_idx += 8) {
    byte = 0;
    for (idx_t bit_idx = 0; bit_idx < 8; bit_idx++) {
      byte <<= 1;
      const idx_t idx = byte_idx + bit_idx;
      if (data[idx] == '1') {
        byte |= 1;
      } else if (data[idx] != '0') {
        AssignInvalidCharacterError(data[idx], error_message);
        return false;
      }
    }
    *(output++) = byte;
  }
  Bit::Finalize(output_str);
  return true;
}

bool Bit::HexToBit(string_t str, bitstring_t& output_str,
                   std::string* error_message) {
  const auto data = str.GetData();
  const auto len = str.GetSize() - 1;
  auto output = data_ptr_cast(output_str.GetDataWriteable());

  idx_t input_idx =
    1;  // Index 0 is 'x', so the first important byte is at index 1
  if (len % 2 != 0) {
    // Add one padding byte for uneven hexadecimals
    (*output++) = 4;
    if (!GetByteFromHex('0', data[input_idx++], *output++, error_message)) {
      return false;
    }
  } else {
    (*output++) = 0;
  }

  for (; input_idx < len; input_idx += 2) {
    if (!GetByteFromHex(data[input_idx], data[input_idx + 1], *output++,
                        error_message)) {
      return false;
    }
  }

  Bit::Finalize(output_str);
  return true;
}

std::string Bit::ToBit(string_t str) {
  auto bit_len = GetBitSize(str);
  auto buffer = std::make_unique_for_overwrite<char[]>(bit_len);
  bitstring_t output_str(buffer.get(), UnsafeNumericCast<uint32_t>(bit_len));
  ToBitThrow(str, output_str);
  return output_str.GetString();
}

void Bit::BlobToBit(string_t blob, bitstring_t& output_str) {
  auto data = const_data_ptr_cast(blob.GetData());
  auto output = output_str.GetDataWriteable();
  idx_t size = blob.GetSize();

  *output = 0;  // No padding
  memcpy(output + 1, data, size);
}

void Bit::ShiftRightBytes(const bitstring_t& input, std::span<uint8_t> output,
                          idx_t shift) {
  const auto size = OctetLength(input) - shift / 8;
  const auto zeros = output.size() - size;
  if (zeros != 0) {
    std::memset(output.data(), 0, zeros);
  }
  if (size == 0) {
    return;
  }
  const auto data = input.AsBytesView();
  const auto target = output.data() + zeros;
  const auto bits = shift % 8;
  const auto first = GetFirstByte(input);
  target[0] = static_cast<uint8_t>(first >> bits);
  ShiftBytes<ShiftDirection::Right>(data.data() + 2, target + 1, size - 1, bits,
                                    first);
}

void Bit::BitToBlob(const bitstring_t& bit, string_t& output_blob) {
  D_ASSERT(OctetLength(bit) == output_blob.GetSize());
  const auto output = data_ptr_cast(output_blob.GetDataWriteable());
  ShiftRightBytes(bit, {output, output_blob.GetSize()}, 0);
}

// **** scalar functions ****
void Bit::BitString(const string_t& input, idx_t bit_length,
                    bitstring_t& result) {
  ValidateInputBitString(input, nullptr);
  char* res_buf = result.GetDataWriteable();
  const char* buf = input.GetData();

  auto padding = ComputePadding(bit_length);
  res_buf[0] = padding;
  auto padding_len = UnsafeNumericCast<idx_t>(padding);
  for (idx_t i = 0; i < bit_length; i++) {
    if (i < bit_length - input.GetSize()) {
      Bit::SetBitInternal(result, i + padding_len, 0);
    } else {
      idx_t bit = buf[i - (bit_length - input.GetSize())] == '1' ? 1 : 0;
      Bit::SetBitInternal(result, i + padding_len, bit);
    }
  }
  Bit::Finalize(result);
}

void Bit::ExtendBitString(const bitstring_t& input, idx_t bit_length,
                          bitstring_t& result) {
  D_ASSERT(bit_length >= BitLength(input));
  const auto output = data_ptr_cast(result.GetDataWriteable());
  output[0] = static_cast<uint8_t>(ComputePadding(bit_length));
  ShiftRightBytes(input, {output + 1, OctetLength(result)}, 0);
  Finalize(result);
}

void Bit::CopyBits(const bitstring_t& source, idx_t from, idx_t count,
                   bitstring_t& target, idx_t to) {
  D_ASSERT(from + count <= BitLength(source) &&
           to + count <= BitLength(target));
  const auto input = const_data_ptr_cast(source.GetData()) + 1;
  const auto output = data_ptr_cast(target.GetDataWriteable()) + 1;
  auto read = from + GetBitPadding(source);
  auto write = to + GetBitPadding(target);
  while (count > 0) {
    const auto room = 8 - write % 8;
    const auto ready = 8 - read % 8;
    const auto size = std::min({count, ready, room});
    const auto mask = (0xFFU >> (8 - size)) << (room - size);
    const auto bits = (static_cast<uint32_t>(input[read / 8]) >> (ready - size))
                      << (room - size);
    auto& byte = output[write / 8];
    byte = static_cast<uint8_t>((byte & ~mask) | (bits & mask));
    read += size;
    write += size;
    count -= size;
  }
  Bit::Finalize(target);
}

bool Bit::ValidateInputBitString(const string_t& input,
                                 std::string* error_message) {
  const char* data = input.GetData();
  auto len = input.GetSize();

  for (idx_t i = 0; i < len; i++) {
    if (data[i] != '0' && data[i] != '1') {
      AssignInvalidCharacterError(data[i], error_message);
      return false;
    }
  }

  return true;
}

idx_t Bit::BitCount(bitstring_t bits) {
  const auto count = irs::CountSetBits(
    OctetLength(bits), [](uint64_t word) { return word; },
    const_data_ptr_cast(bits.GetData()) + 1);
  return count - GetBitPadding(bits);
}

idx_t Bit::CountDifferent(bitstring_t left, bitstring_t right) {
  D_ASSERT(BitLength(left) == BitLength(right));
  return irs::CountSetBits(
    OctetLength(left), [](uint64_t l, uint64_t r) { return l ^ r; },
    const_data_ptr_cast(left.GetData()) + 1,
    const_data_ptr_cast(right.GetData()) + 1);
}

idx_t Bit::CountCommon(bitstring_t left, bitstring_t right) {
  D_ASSERT(BitLength(left) == BitLength(right));
  const auto count = irs::CountSetBits(
    OctetLength(left), [](uint64_t l, uint64_t r) { return l & r; },
    const_data_ptr_cast(left.GetData()) + 1,
    const_data_ptr_cast(right.GetData()) + 1);
  return count - GetBitPadding(left);
}

idx_t Bit::BitPosition(bitstring_t substring, bitstring_t bits) {
  const auto substr_len = BitLength(substring);
  const auto bits_len = BitLength(bits);
  if (bits_len == 0 || substr_len > bits_len) {
    return 0;
  }
  if (substr_len == 0) {
    return 1;
  }

  const auto head_len = std::min<idx_t>(substr_len, 64);
  const auto mask = ~uint64_t{0} >> (64 - head_len);
  uint64_t head = 0;
  for (idx_t i = 0; i < head_len; i++) {
    head = head << 1 | GetBit(substring, i);
  }

  const auto last_end = bits_len - (substr_len - head_len);
  uint64_t window = 0;
  for (idx_t end = 1; end <= last_end; end++) {
    window = window << 1 | GetBit(bits, end - 1);
    if (end < head_len || (window & mask) != head) {
      continue;
    }
    const auto start = end - head_len;
    auto matched = head_len;
    while (matched < substr_len &&
           GetBit(bits, start + matched) == GetBit(substring, matched)) {
      matched++;
    }
    if (matched == substr_len) {
      return start + 1;
    }
  }
  return 0;
}

idx_t Bit::GetBit(bitstring_t bit_string, idx_t n) {
  return Bit::GetBitInternal(bit_string, n + GetBitPadding(bit_string));
}

idx_t Bit::GetBitIndex(idx_t n) { return n / 8 + 1; }

idx_t Bit::GetBitInternal(bitstring_t bit_string, idx_t n) {
  const char* buf = bit_string.GetData();
  auto idx = Bit::GetBitIndex(n);
  D_ASSERT(idx < bit_string.GetSize());
  auto byte = buf[idx] >> (7 - (n % 8));
  return (byte & 1 ? 1 : 0);
}

void Bit::SetBit(bitstring_t& bit_string, idx_t n, idx_t new_value) {
  SetBitInternal(bit_string, n + GetBitPadding(bit_string), new_value);
  Bit::Finalize(bit_string);
}

void Bit::SetBitInternal(bitstring_t& bit_string, idx_t n, idx_t new_value) {
  uint8_t* buf = reinterpret_cast<uint8_t*>(bit_string.GetDataWriteable());

  auto idx = Bit::GetBitIndex(n);
  D_ASSERT(idx < bit_string.GetSize());
  auto shift_byte = UnsafeNumericCast<uint8_t>(1 << (7 - (n % 8)));
  if (new_value == 0) {
    shift_byte = static_cast<uint8_t>(~shift_byte);
    buf[idx] &= shift_byte;
  } else {
    buf[idx] |= shift_byte;
  }
}

// **** BITWISE operators ****
void Bit::Concat(const bitstring_t& lhs, const bitstring_t& rhs,
                 bitstring_t& result) {
  const auto left = const_data_ptr_cast(lhs.GetData()) + 1;
  const auto right = const_data_ptr_cast(rhs.GetData()) + 1;
  const auto right_bits = BitLength(rhs);
  const auto shift = right_bits % 8;
  const auto left_size = OctetLength(lhs);
  const auto right_size = OctetLength(rhs);
  const auto end = OctetLength(result) - right_size;
  const auto output = data_ptr_cast(result.GetDataWriteable());
  const auto target = output + 1;
  output[0] = ComputePadding(BitLength(lhs) + right_bits);
  if (shift == 0 || left_size == 0) {
    std::memcpy(target, left, left_size);
    std::memcpy(target + end, right, right_size);
  } else {
    const auto start = end + 1 - left_size;
    const auto carry = ShiftBytes<ShiftDirection::Left>(
      left, target + start, left_size, shift, GetFirstByte(rhs));
    if (start != 0) {
      target[0] = carry;
    }
    std::memcpy(target + end + 1, right + 1, right_size - 1);
  }
  Finalize(result);
}

void Bit::ToLeftAligned(const bitstring_t& bits, uint8_t* output) {
  const auto input = bits.AsBytesView();
  ShiftBytes<ShiftDirection::Left>(input.data() + 1, output, OctetLength(bits),
                                   input[0]);
}

void Bit::FromLeftAligned(std::span<const uint8_t> input, idx_t bit_length,
                          char* output) {
  SDB_ASSERT(input.size() + 1 == ComputeBitstringLen(bit_length));
  const auto padding = ComputePadding(bit_length);
  output[0] = padding;
  ShiftBytes<ShiftDirection::Right>(input.data(), data_ptr_cast(output + 1),
                                    input.size(), padding, 0xFF);
}

void Bit::RightShift(const bitstring_t& bit_string, idx_t shift,
                     bitstring_t& result) {
  const auto output = data_ptr_cast(result.GetDataWriteable());
  output[0] = bit_string.AsBytesView()[0];
  ShiftRightBytes(bit_string, {output + 1, OctetLength(result)}, shift);
  Finalize(result);
}

void Bit::LeftShift(const bitstring_t& bit_string, idx_t shift,
                    bitstring_t& result) {
  const auto bytes = shift / 8;
  const auto size = OctetLength(bit_string) - bytes;
  const auto input = bit_string.AsBytesView();
  const auto output = data_ptr_cast(result.GetDataWriteable());
  output[0] = input[0];
  ShiftBytes<ShiftDirection::Left>(input.data() + 1 + bytes, output + 1, size,
                                   shift % 8);
  if (bytes != 0) {
    std::memset(output + 1 + size, 0, bytes);
  }
  Finalize(result);
}

void Bit::BitwiseAnd(const bitstring_t& rhs, const bitstring_t& lhs,
                     bitstring_t& result) {
  if (Bit::BitLength(lhs) != Bit::BitLength(rhs)) {
    throw InvalidInputException("Cannot AND bit strings of different sizes");
  }

  uint8_t* buf = reinterpret_cast<uint8_t*>(result.GetDataWriteable());
  const uint8_t* r_buf = reinterpret_cast<const uint8_t*>(rhs.GetData());
  const uint8_t* l_buf = reinterpret_cast<const uint8_t*>(lhs.GetData());

  buf[0] = l_buf[0];
  for (idx_t i = 1; i < lhs.GetSize(); i++) {
    buf[i] = l_buf[i] & r_buf[i];
  }
  Bit::Finalize(result);
}

void Bit::BitwiseOr(const bitstring_t& rhs, const bitstring_t& lhs,
                    bitstring_t& result) {
  if (Bit::BitLength(lhs) != Bit::BitLength(rhs)) {
    throw InvalidInputException("Cannot OR bit strings of different sizes");
  }

  uint8_t* buf = reinterpret_cast<uint8_t*>(result.GetDataWriteable());
  const uint8_t* r_buf = reinterpret_cast<const uint8_t*>(rhs.GetData());
  const uint8_t* l_buf = reinterpret_cast<const uint8_t*>(lhs.GetData());

  buf[0] = l_buf[0];
  for (idx_t i = 1; i < lhs.GetSize(); i++) {
    buf[i] = l_buf[i] | r_buf[i];
  }
  Bit::Finalize(result);
}

void Bit::BitwiseXor(const bitstring_t& rhs, const bitstring_t& lhs,
                     bitstring_t& result) {
  if (Bit::BitLength(lhs) != Bit::BitLength(rhs)) {
    throw InvalidInputException("Cannot XOR bit strings of different sizes");
  }

  uint8_t* buf = reinterpret_cast<uint8_t*>(result.GetDataWriteable());
  const uint8_t* r_buf = reinterpret_cast<const uint8_t*>(rhs.GetData());
  const uint8_t* l_buf = reinterpret_cast<const uint8_t*>(lhs.GetData());

  buf[0] = l_buf[0];
  for (idx_t i = 1; i < lhs.GetSize(); i++) {
    buf[i] = l_buf[i] ^ r_buf[i];
  }
  Bit::Finalize(result);
}

void Bit::BitwiseNot(const bitstring_t& input, bitstring_t& result) {
  uint8_t* result_buf = reinterpret_cast<uint8_t*>(result.GetDataWriteable());
  const uint8_t* buf = reinterpret_cast<const uint8_t*>(input.GetData());

  result_buf[0] = buf[0];
  for (idx_t i = 1; i < input.GetSize(); i++) {
    result_buf[i] = static_cast<uint8_t>(~buf[i]);
  }
  Bit::Finalize(result);
}

void Bit::Verify(const bitstring_t& input) {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  // bit strings require all padding bits to be set to 1
  auto padding = GetBitPadding(input);
  for (idx_t i = 0; i < padding; i++) {
    D_ASSERT(Bit::GetBitInternal(input, i));
  }
  // verify bit respects the "normal" string_t rules (i.e. null padding for
  // inlined strings, prefix matches)
  input.VerifyCharacters();
#endif
}

}  // namespace duckdb
