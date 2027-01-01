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
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>

#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/bits/digits.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {
namespace {

// **** helper functions ****
uint8_t ComputePadding(idx_t len) {
  return UnsafeNumericCast<uint8_t>((8 - (len % 8)) % 8);
}

idx_t GetBitPadding(const bitstring_t& bit_string) {
  auto data = const_data_ptr_cast(bit_string.GetData());
  D_ASSERT(idx_t(data[0]) < 8);
  return data[0];
}

struct BitText {
  std::string_view digits;
  bool hex;
};

BitText SplitPrefix(std::string_view text) {
  const auto prefix = text.empty() ? '\0' : absl::ascii_tolower(text.front());
  const bool hex = prefix == 'x';
  return {hex || prefix == 'b' ? text.substr(1) : text, hex};
}

void AssignInvalidCharacterError(char c, std::string* error_message) {
  auto error =
    absl::StrCat("Invalid character encountered in string -> bit conversion: '",
                 std::string_view(&c, 1), "'");
  HandleCastError::AssignError(error, error_message,
                               ERRCODE_INVALID_TEXT_REPRESENTATION);
}

}  // namespace

idx_t Bit::ComputeBitstringLen(idx_t len) {
  idx_t result = len / 8;
  if (len % 8 != 0) {
    result++;
  }
  // additional first byte to store info on zero padding
  result++;
  return result;
}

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

  const auto padding = GetBitPadding(bits);
  char first[8];
  absl::big_endian::Store64(first, irs::EightDigits<1>(data[1]));
  memcpy(output, first + padding, sizeof(first) - padding);
  output += sizeof(first) - padding;
  for (idx_t byte_idx = 2; byte_idx < len; byte_idx++) {
    absl::big_endian::Store64(output, irs::EightDigits<1>(data[byte_idx]));
    output += 8;
  }
}

idx_t Bit::BitStringSize(string_t str) {
  const auto [digits, hex] = SplitPrefix(str.AsView());
  return ComputeBitstringLen(hex ? 4 * digits.size() : digits.size());
}

bool Bit::ToBit(string_t str, bitstring_t& output_str,
                std::string* error_message) {
  const auto [digits, hex] = SplitPrefix(str.AsView());
  auto* const output = data_ptr_cast(output_str.GetDataWriteable());
  size_t valid;
  if (hex) {
    output[0] = digits.size() % 2 != 0 ? 4 : 0;
    valid = irs::HexToBytes(digits, output + 1);
  } else {
    output[0] = ComputePadding(digits.size());
    valid = irs::BitsToBytes(digits, output + 1);
  }
  if (valid != digits.size()) {
    AssignInvalidCharacterError(digits[valid], error_message);
    return false;
  }
  Bit::Finalize(output_str);
  return true;
}

std::string Bit::ToBit(string_t str) {
  const auto size = BitStringSize(str);
  const auto buffer = std::make_unique_for_overwrite<char[]>(size);
  bitstring_t bits(buffer.get(), UnsafeNumericCast<uint32_t>(size));
  ToBit(str, bits, nullptr);
  return bits.GetString();
}

void Bit::BlobToBit(string_t blob, bitstring_t& output_str) {
  auto data = const_data_ptr_cast(blob.GetData());
  auto output = output_str.GetDataWriteable();
  idx_t size = blob.GetSize();

  *output = 0;  // No padding
  memcpy(output + 1, data, size);
}

void Bit::BitToBlob(bitstring_t bit, string_t& output_blob) {
  D_ASSERT(bit.GetSize() == output_blob.GetSize() + 1);

  auto data = const_data_ptr_cast(bit.GetData());
  auto output = output_blob.GetDataWriteable();
  idx_t size = output_blob.GetSize();
  if (size == 0) {
    return;
  }

  output[0] = static_cast<char>(GetFirstByte(bit));
  if (size >= 2) {
    ++output;
    // First byte in bitstring contains amount of padded bits,
    // second byte in bitstring is the padded byte,
    // therefore the rest of the data starts at data + 2 (third byte)
    memcpy(output, data + 2, size - 1);
  }
}

// **** scalar functions ****
void Bit::BitString(const string_t& input, idx_t bit_length,
                    bitstring_t& result) {
  D_ASSERT(bit_length >= input.GetSize());
  SetEmptyBitString(result, bit_length);
  const auto digits = input.AsView();
  auto* const end = data_ptr_cast(result.GetDataWriteable()) + result.GetSize();
  const auto valid = irs::BitsToBytes(digits, end - (digits.size() + 7) / 8);
  if (valid != digits.size()) {
    AssignInvalidCharacterError(digits[valid], nullptr);
  }
  Bit::Finalize(result);
}

void Bit::ExtendBitString(const bitstring_t& input, idx_t bit_length,
                          bitstring_t& result) {
  const auto original_length = Bit::BitLength(input);
  D_ASSERT(bit_length >= original_length);
  SetEmptyBitString(result, bit_length);
  CopyBits(input, 0, original_length, result, bit_length - original_length);
}

void Bit::ToLeftAligned(const bitstring_t& bits, uint8_t* output) {
  const auto size = OctetLength(bits);
  if (size == 0) {
    return;
  }
  const auto* data = const_data_ptr_cast(bits.GetData()) + 1;
  const auto padding = GetBitPadding(bits);
  for (idx_t i = 0; i + 1 < size; i++) {
    output[i] =
      static_cast<uint8_t>(data[i] << padding | data[i + 1] >> (8 - padding));
  }
  output[size - 1] = static_cast<uint8_t>(data[size - 1] << padding);
}

void Bit::FromLeftAligned(const uint8_t* bytes, idx_t bit_length,
                          bitstring_t& result) {
  auto* const output = data_ptr_cast(result.GetDataWriteable());
  const auto padding = ComputePadding(bit_length);
  output[0] = padding;
  uint32_t previous = 0;
  for (idx_t i = 0; i < (bit_length + 7) / 8; i++) {
    output[i + 1] =
      static_cast<uint8_t>(previous << (8 - padding) | bytes[i] >> padding);
    previous = bytes[i];
  }
  Bit::Finalize(result);
}

void Bit::CopyBits(const bitstring_t& source, idx_t from, idx_t count,
                   bitstring_t& target, idx_t to) {
  D_ASSERT(from + count <= BitLength(source) &&
           to + count <= BitLength(target));
  constexpr idx_t WORD = sizeof(uint64_t);
  static_assert(WORD < string_t::INLINE_LENGTH);
  const auto input = const_data_ptr_cast(source.GetData()) + 1;
  const auto output = data_ptr_cast(target.GetDataWriteable()) + 1;
  const auto last_input = std::max(OctetLength(source), WORD) - WORD;
  const auto last_output = std::max(OctetLength(target), WORD) - WORD;
  auto read = from + GetBitPadding(source);
  auto write = to + GetBitPadding(target);
  while (count > 0) {
    idx_t size = 8 * WORD;
    if (count >= size && write % 8 == 0) {
      const auto bytes = input + read / 8;
      const auto skipped = read % 8;
      auto word = absl::big_endian::Load64(bytes) << skipped;
      if (skipped != 0) {
        word |= bytes[WORD] >> (8 - skipped);
      }
      absl::big_endian::Store64(output + write / 8, word);
    } else {
      size = std::min(count, size - 8 - write % 8);
      const auto first = std::min(read / 8, last_input);
      const auto word = absl::big_endian::Load64(input + first)
                        << (read - 8 * first);
      const auto target_first = std::min(write / 8, last_output);
      const auto skipped = write - 8 * target_first;
      const auto mask = ~uint64_t{0} << (8 * WORD - size) >> skipped;
      const auto bytes = output + target_first;
      absl::big_endian::Store64(
        bytes,
        (absl::big_endian::Load64(bytes) & ~mask) | (word >> skipped & mask));
    }
    read += size;
    write += size;
    count -= size;
  }
  if (!target.IsInlined()) {
    target.Finalize();
  }
  Bit::Verify(target);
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
  auto left_size = OctetLength(lhs);
  const auto right_size = OctetLength(rhs);
  auto end = OctetLength(result) - right_size;
  const auto output = data_ptr_cast(result.GetDataWriteable());
  const auto target = output + 1;
  output[0] = ComputePadding(BitLength(lhs) + right_bits);
  memcpy(target + end, right, right_size);
  if (shift == 0) {
    memcpy(target, left, left_size);
  } else if (left_size != 0) {
    uint64_t carry = right[0] & ((1 << shift) - 1);
    ++end;
    for (; left_size >= sizeof(uint64_t); left_size -= sizeof(uint64_t)) {
      const auto word =
        absl::big_endian::Load64(left + left_size - sizeof(uint64_t));
      end -= sizeof(uint64_t);
      absl::big_endian::Store64(target + end, word << shift | carry);
      carry = word >> (64 - shift);
    }
    while (left_size != 0) {
      const uint64_t byte = left[--left_size];
      target[--end] = static_cast<data_t>(byte << shift | carry);
      carry = byte >> (8 - shift);
    }
    if (end != 0) {
      target[0] = static_cast<data_t>(carry);
    }
  }
  Finalize(result);
}

void Bit::RightShift(const bitstring_t& bit_string, idx_t shift,
                     bitstring_t& result) {
  const auto length = BitLength(bit_string);
  D_ASSERT(shift < length);
  SetEmptyBitString(result, length);
  CopyBits(bit_string, 0, length - shift, result, shift);
}

void Bit::LeftShift(const bitstring_t& bit_string, idx_t shift,
                    bitstring_t& result) {
  const auto length = BitLength(bit_string);
  D_ASSERT(shift < length);
  SetEmptyBitString(result, length);
  CopyBits(bit_string, shift, length - shift, result, 0);
}

void Bit::ThrowDifferentSizes(std::string_view verb) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_STRING_DATA_LENGTH_MISMATCH),
                  ERR_MSG("Cannot ", verb, " bit strings of different sizes"));
}

void Bit::BitwiseNot(const bitstring_t& input, bitstring_t& result) {
  uint8_t* result_buf = reinterpret_cast<uint8_t*>(result.GetDataWriteable());
  const uint8_t* buf = reinterpret_cast<const uint8_t*>(input.GetData());
  const idx_t size = input.GetSize();

  result_buf[0] = buf[0];
  for (idx_t i = 1; i < size; i++) {
    result_buf[i] = static_cast<uint8_t>(~buf[i]);
  }
  Bit::Finalize(result);
}

void Bit::Verify(const bitstring_t& input) {
#ifdef DEBUG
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
