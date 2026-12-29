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

#include "iresearch/types/bignum.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <cmath>
#include <span>

#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

void Bignum::Verify(const bignum_t& input) {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  // Size must be >= 4
  idx_t bignum_bytes = input.data.GetSize();
  if (bignum_bytes < 4) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Bignum number of bytes is invalid, current number of bytes is ",
              bignum_bytes));
  }
  // Bytes in header must quantify the number of data bytes
  auto bignum_ptr = input.data.GetData();
  bool is_negative = (bignum_ptr[0] & 0x80) == 0;
  uint32_t number_of_bytes = 0;
  if (bignum_bytes == 4 && is_negative) {
    // There is only one invalid value, which is -0
    if (bignum_ptr[3] == static_cast<char>(0xFF)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Bignum value -0 is not allowed in the Bignum specification."));
    }
  }

  char mask = 0x7F;
  if (is_negative) {
    number_of_bytes |=
      static_cast<uint32_t>(~bignum_ptr[0] & mask) << 16 & 0xFF0000;
    number_of_bytes |= static_cast<uint32_t>(~bignum_ptr[1]) << 8 & 0xFF00;
    ;
    number_of_bytes |= static_cast<uint32_t>(~bignum_ptr[2]) & 0xFF;
  } else {
    number_of_bytes |=
      static_cast<uint32_t>(bignum_ptr[0] & mask) << 16 & 0xFF0000;
    number_of_bytes |= static_cast<uint32_t>(bignum_ptr[1]) << 8 & 0xFF00;
    number_of_bytes |= static_cast<uint32_t>(bignum_ptr[2]) & 0xFF;
  }
  if (number_of_bytes != bignum_bytes - 3) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("The number of bytes set in the Bignum header: ", number_of_bytes,
              " bytes. Does not match the number of bytes encountered as the "
              "bignum data: ",
              bignum_bytes - 3, " bytes."));
  }
  //  No bytes between 4 and end can be 0, unless total size == 4
  if (bignum_bytes > 4) {
    if (is_negative) {
      if (static_cast<data_t>(~bignum_ptr[3]) == 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Invalid top data bytes set to 0 for BIGNUM values"));
      }
    } else {
      if (bignum_ptr[3] == 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Invalid top data bytes set to 0 for BIGNUM values"));
      }
    }
  }
#endif
}
void Bignum::SetHeader(char* blob, uint64_t number_of_bytes, bool is_negative) {
  uint32_t header = static_cast<uint32_t>(number_of_bytes);
  // Set MSBit of 3rd byte
  header |= 0x00800000;
  if (is_negative) {
    header = ~header;
  }
  // we ignore MSByte  of header.
  // write the 3 bytes to blob.
  blob[0] = static_cast<char>(header >> 16);
  blob[1] = static_cast<char>(header >> 8 & 0xFF);
  blob[2] = static_cast<char>(header & 0xFF);
}

// Creates a blob representing the value 0
bignum_t Bignum::InitializeBignumZero(Vector& result) {
  uint32_t blob_size = 1 + BIGNUM_HEADER_SIZE;
  auto blob = StringVector::EmptyString(result, blob_size);
  auto writable_blob = blob.GetDataWriteable();
  SetHeader(writable_blob, 1, false);
  writable_blob[3] = 0;
  blob.Finalize();
  const bignum_t result_bignum(blob);
  return result_bignum;
}

std::string Bignum::InitializeBignumZero() {
  uint32_t blob_size = 1 + BIGNUM_HEADER_SIZE;
  std::string result(blob_size, '0');
  SetHeader(&result[0], 1, false);
  result[3] = 0;
  return result;
}

char Bignum::DigitToChar(int digit) {
  // FIXME: this would be the proper solution:
  // return UnsafeNumericCast<char>(digit + '0');
  return static_cast<char>(digit + '0');
}

static void IncrementDecimalString(std::string& digits) {
  int carry = 1;
  for (int64_t i = static_cast<int64_t>(digits.size()) - 1; i >= 0 && carry;
       i--) {
    auto digit = static_cast<int>(digits[static_cast<idx_t>(i)] - '0') + carry;
    digits[static_cast<idx_t>(i)] = static_cast<char>('0' + (digit % 10));
    carry = digit / 10;
  }
  if (carry) {
    digits.insert(0, "1");
  }
}

std::string Bignum::EncodeVarcharBignum(const string_t& value, idx_t start_pos,
                                        idx_t end_pos, bool is_negative,
                                        bool is_zero, bool should_round_up) {
  if (start_pos == end_pos && !should_round_up) {
    is_zero = true;
  }
  if (should_round_up) {
    std::string integer_digits(value.GetData() + start_pos,
                               end_pos - start_pos);
    IncrementDecimalString(integer_digits);
    is_zero = false;
    string_t rounded_digits(integer_digits);
    return EncodeBignum(rounded_digits, 0, integer_digits.size(), is_negative,
                        is_zero);
  }
  return EncodeBignum(value, start_pos, end_pos, is_negative, is_zero);
}

bool Bignum::VarcharFormatting(const string_t& value, idx_t& start_pos,
                               idx_t& end_pos, bool& is_negative, bool& is_zero,
                               bool& should_round_up) {
  should_round_up = false;
  // If it's empty we error
  if (value.Empty()) {
    return false;
  }
  start_pos = 0;
  is_zero = false;

  auto int_value_char = value.GetData();
  end_pos = value.GetSize();

  // If first character is -, we have a negative number, if + we have a + number
  is_negative = int_value_char[0] == '-';
  if (is_negative) {
    start_pos++;
  }
  if (int_value_char[0] == '+') {
    start_pos++;
  }
  // Now lets trim 0s
  bool at_least_one_zero = false;
  while (start_pos < end_pos && int_value_char[start_pos] == '0') {
    start_pos++;
    at_least_one_zero = true;
  }
  if (start_pos == end_pos) {
    if (at_least_one_zero) {
      // This is a 0 value
      is_zero = true;
      return true;
    }
    // This is either a '+' or '-'. Hence, invalid.
    return false;
  }
  idx_t cur_pos = start_pos;
  // Verify all is numeric
  while (cur_pos < end_pos && absl::ascii_isdigit(int_value_char[cur_pos])) {
    cur_pos++;
  }
  if (cur_pos < end_pos) {
    idx_t possible_end = cur_pos;
    // Oh oh, this is not a digit, if it's a . we might be fine, otherwise, this
    // is invalid.
    if (int_value_char[cur_pos] == '.') {
      cur_pos++;
    } else {
      return false;
    }

    // Now cur_pos points to the first digit after the decimal point.
    bool has_digit_after_decimal = false;
    auto decimal_start = cur_pos;
    while (cur_pos < end_pos) {
      if (absl::ascii_isdigit(int_value_char[cur_pos])) {
        has_digit_after_decimal = true;
        cur_pos++;
      } else {
        // By now we can only have numbers, otherwise this is invalid.
        return false;
      }
    }
    should_round_up =
      has_digit_after_decimal && int_value_char[decimal_start] >= '5';
    // No integer digits before the decimal (e.g. ".5", "0.5" after leading zero
    // trim, "0.").
    if (possible_end == start_pos) {
      if (!at_least_one_zero && !has_digit_after_decimal) {
        return false;
      }
      end_pos = possible_end;
      if (should_round_up) {
        is_zero = false;
        return true;
      }
      is_zero = true;
      return true;
    }
    end_pos = possible_end;
  }
  return true;
}

std::string Bignum::EncodeBignum(const string_t& value, idx_t start_pos,
                                 idx_t end_pos, bool is_negative,
                                 bool is_zero) {
  if (is_zero) {
    // Return Value 0
    return InitializeBignumZero();
  }
  auto int_value_char = value.GetData();
  idx_t actual_size = end_pos - start_pos;

  std::string result(BIGNUM_HEADER_SIZE, '0');
  result.reserve(BIGNUM_HEADER_SIZE + actual_size / 2 + 1);
  constexpr idx_t max_digits = 16;
  constexpr uint64_t chunk_base = 10000000000000000ULL;
  constexpr idx_t inline_chunks = 8;
  const idx_t chunk_count = (actual_size + max_digits - 1) / max_digits;
  uint64_t local[inline_chunks];
  std::vector<uint64_t> heap;
  uint64_t* digits = local;
  if (chunk_count > inline_chunks) {
    heap.resize(chunk_count);
    digits = heap.data();
  }

  idx_t cur_end = end_pos;
  for (idx_t i = 0; i < chunk_count; i++) {
    const idx_t cur_start =
      cur_end - start_pos > max_digits ? cur_end - max_digits : start_pos;
    uint64_t chunk = 0;
    for (idx_t pos = cur_start; pos < cur_end; pos++) {
      chunk = chunk * 10 + static_cast<uint64_t>(int_value_char[pos] - '0');
    }
    digits[i] = chunk;
    cur_end = cur_start;
  }

  idx_t size = chunk_count;
  while (size != 0) {
    uint64_t remainder = 0;
    for (idx_t digit_idx = size; digit_idx-- > 0;) {
      const uint64_t current = digits[digit_idx] + remainder * chunk_base;
      remainder = current % 256;
      digits[digit_idx] = current / 256;
    }
    while (size != 0 && digits[size - 1] == 0) {
      size--;
    }
    if (is_negative) {
      result.push_back(static_cast<char>(~remainder));
    } else {
      result.push_back(static_cast<char>(remainder));
    }
  }
  const auto magnitude = std::span(result).subspan(BIGNUM_HEADER_SIZE);
  absl::c_reverse(magnitude);
  // Set header after we know the size of the bignum
  SetHeader(&result[0], result.size() - BIGNUM_HEADER_SIZE, is_negative);
  return result;
}

void Bignum::GetByteArray(std::vector<uint8_t>& byte_array, bool& is_negative,
                          const string_t& blob) {
  if (blob.GetSize() < 4) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("Invalid blob size."));
  }
  auto blob_ptr = blob.GetData();

  // Determine if the number is negative
  is_negative = (blob_ptr[0] & 0x80) == 0;
  byte_array.reserve(blob.GetSize() - 3);
  if (is_negative) {
    for (idx_t i = 3; i < blob.GetSize(); i++) {
      byte_array.push_back(static_cast<uint8_t>(~blob_ptr[i]));
    }
  } else {
    for (idx_t i = 3; i < blob.GetSize(); i++) {
      byte_array.push_back(static_cast<uint8_t>(blob_ptr[i]));
    }
  }
}

// typos:ignore-next-line
// Following CPython and Knuth (TAOCP, Volume 2 (3rd edn), section 4.4, Method
// 1b).
std::string Bignum::BignumToVarchar(const bignum_t& blob) {
  std::string decimal_string;
  std::vector<uint8_t> byte_array;
  bool is_negative;
  GetByteArray(byte_array, is_negative, blob.data);
  std::vector<digit_t> digits;
  // Rounding byte_array to digit_bytes multiple size, so that we can process
  // every digit_bytes bytes at a time without if check in the for loop
  idx_t padding_size = (-byte_array.size()) & (DIGIT_BYTES - 1);
  byte_array.insert(byte_array.begin(), padding_size, 0);
  for (idx_t i = 0; i < byte_array.size(); i += DIGIT_BYTES) {
    digit_t hi = 0;
    for (idx_t j = 0; j < DIGIT_BYTES; j++) {
      hi |= UnsafeNumericCast<digit_t>(byte_array[i + j])
            << (8 * (DIGIT_BYTES - j - 1));
    }

    for (idx_t j = 0; j < digits.size(); j++) {
      twodigit_t tmp =
        UnsafeNumericCast<twodigit_t>(digits[j]) << DIGIT_BITS | hi;
      hi =
        static_cast<digit_t>(tmp / UnsafeNumericCast<twodigit_t>(DECIMAL_BASE));
      digits[j] = static_cast<digit_t>(
        tmp - UnsafeNumericCast<twodigit_t>(DECIMAL_BASE * hi));
    }

    while (hi) {
      digits.push_back(hi % DECIMAL_BASE);
      hi /= DECIMAL_BASE;
    }
  }

  if (digits.empty()) {
    digits.push_back(0);
  }

  for (idx_t i = 0; i < digits.size() - 1; i++) {
    auto remain = digits[i];
    for (idx_t j = 0; j < DECIMAL_SHIFT; j++) {
      decimal_string += DigitToChar(static_cast<int>(remain % 10));
      remain /= 10;
    }
  }

  auto remain = digits.back();
  do {
    decimal_string += DigitToChar(static_cast<int>(remain % 10));
    remain /= 10;
  } while (remain != 0);

  if (is_negative) {
    decimal_string += '-';
  }
  // Reverse the string to get the correct decimal representation
  absl::c_reverse(decimal_string);
  return decimal_string;
}

namespace {

struct ScaledDigits {
  std::string digits;
  int64_t integral = 0;
  bool negative = false;
};

struct ScaledDigitsScan {
  template<typename S, bool NEGATIVE>
  static bool HandleDigit(S& state, uint8_t digit) {
    ++state.integral;
    return HandleDecimal<S, NEGATIVE>(state, digit);
  }

  template<typename S, bool NEGATIVE>
  static bool HandleDecimal(S& state, uint8_t digit) {
    state.negative = NEGATIVE;
    state.digits.push_back(static_cast<char>('0' + digit));
    return true;
  }

  template<typename S, bool NEGATIVE>
  static bool HandleExponent(S& state, int16_t exponent) {
    state.integral += exponent;
    return true;
  }

  template<typename S, bool NEGATIVE>
  static bool Finalize(S&) {
    return true;
  }
};

bool EncodePlainBignum(const string_t& value, std::string& result) {
  idx_t start_pos, end_pos;
  bool is_negative, is_zero, should_round_up;
  if (!Bignum::VarcharFormatting(value, start_pos, end_pos, is_negative,
                                 is_zero, should_round_up)) {
    return false;
  }
  result = Bignum::EncodeVarcharBignum(value, start_pos, end_pos, is_negative,
                                       is_zero, should_round_up);
  return true;
}

}  // namespace

bool Bignum::TryVarcharToBignum(const string_t& value, std::string& result) {
  if (EncodePlainBignum(value, result)) {
    return true;
  }
  ScaledDigits number;
  if (!TextParse::ScanNumberText<ScaledDigitsScan>(
        value.GetData(), value.GetSize(), '.', true, number)) {
    return false;
  }
  auto& digits = number.digits;
  if (number.integral < 0) {
    digits.insert(0, -number.integral, '0');
  }
  const auto integral =
    static_cast<size_t>(std::max<int64_t>(number.integral, 0));
  if (digits.size() < integral) {
    digits.resize(integral, '0');
  }
  digits.insert(integral, 1, '.');
  if (number.negative) {
    digits.insert(0, 1, '-');
  }
  return EncodePlainBignum(digits, result);
}

bool Bignum::TryVarcharToBignum(const string_t& value, Vector& result,
                                string_t& out) {
  std::string encoded;
  if (!TryVarcharToBignum(value, encoded)) {
    return false;
  }
  out = StringVector::AddStringOrBlob(result, encoded.data(), encoded.size());
  return true;
}

std::string Bignum::VarcharToBignum(const string_t& value) {
  std::string result;
  if (!TryVarcharToBignum(value, result)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("Could not convert string '", value.AsView(), "' to Bignum"));
  }
  return result;
}

IRS_NO_INLINE void Bignum::ThrowInvalidSize() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                  ERR_MSG("Invalid blob size."));
}

template<typename T>
bool Bignum::BignumToFloating(const bignum_t& blob, T& result) {
  const BignumDigits digits(blob);
  const auto leading = std::min(digits.bytes.size(), sizeof(uint64_t));
  const auto rest = digits.bytes.substr(leading);
  const bool is_inexact =
    absl::c_any_of(rest, [&](char byte) { return digits.Digit(byte) != 0; });
  const auto magnitude =
    static_cast<T>(digits.Read(0, leading) | uint64_t(is_inexact));
  result = std::ldexp(digits.is_negative ? -magnitude : magnitude,
                      static_cast<int>(rest.size() * 8));
  return std::isfinite(result);
}

template bool Bignum::BignumToFloating(const bignum_t&, float&);
template bool Bignum::BignumToFloating(const bignum_t&, double&);

}  // namespace duckdb
