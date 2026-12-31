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
#include <absl/base/internal/endian.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/powers_of_ten.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

void Bignum::Verify(const bignum_t& input) {
#ifdef DEBUG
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

namespace {

constexpr size_t kChunkDigits = 18;
constexpr auto kChunkBase = kPowersOfTen<uint64_t>[kChunkDigits];

constexpr size_t kMaxDigits = 20201779;

using BignumWords = absl::InlinedVector<uint64_t, 16>;

struct ParsedBignum {
  BignumWords words;
  bool is_negative = false;
};

void MultiplyAdd(BignumWords& words, uint64_t factor, uint64_t carry) {
  for (auto& word : words) {
    const auto product = static_cast<unsigned __int128>(word) * factor + carry;
    word = static_cast<uint64_t>(product);
    carry = static_cast<uint64_t>(product >> 64);
  }
  if (carry != 0) {
    words.push_back(carry);
  }
}

IRS_FORCE_INLINE uint64_t DivideByChunkBase(uint64_t high, uint64_t low,
                                            uint64_t& remainder) {
  constexpr auto kShift = std::countl_zero(kChunkBase);
  constexpr auto kInverse = static_cast<uint64_t>(
    ~static_cast<unsigned __int128>(0) / (kChunkBase << kShift));
  SDB_ASSERT(high < kChunkBase);
  const auto dividend = (static_cast<unsigned __int128>(high) << 64 | low)
                        << kShift;
  const auto quotient =
    static_cast<uint64_t>(((dividend >> 64) * kInverse + dividend) >> 64);
  const auto rest = low - quotient * kChunkBase;
  const uint64_t one_short = rest >= kChunkBase;
  remainder = rest - (kChunkBase & (0 - one_short));
  SDB_ASSERT(remainder < kChunkBase);
  return quotient + one_short;
}

void AppendWord(BignumWords& chunks, uint64_t word) {
  for (auto& chunk : chunks) {
    word = DivideByChunkBase(chunk, word, chunk);
  }
  while (word != 0 || chunks.empty()) {
    chunks.push_back(word % kChunkBase);
    word /= kChunkBase;
  }
}

const char* ReadDigits(const char* pos, const char* end, BignumWords& words) {
  if (static_cast<size_t>(end - pos) > kMaxDigits) [[unlikely]] {
    pos = std::find_if(pos, end, [](char digit) { return digit != '0'; });
    if (std::find_if_not(pos, end, absl::ascii_isdigit) - pos >
        static_cast<ptrdiff_t>(kMaxDigits)) {
      return nullptr;
    }
  }
  size_t digits;
  do {
    uint64_t chunk = 0;
    for (digits = 0; digits + 8 <= kChunkDigits && end - pos >= 8;
         digits += 8) {
      const auto eight = absl::little_endian::Load64(pos);
      if (!DigitsAreValid(eight)) {
        break;
      }
      chunk = chunk * 100000000 + EightDigits(eight);
      pos += 8;
    }
    for (; digits != kChunkDigits && pos != end && absl::ascii_isdigit(*pos);
         ++digits) {
      chunk = chunk * 10 + static_cast<uint64_t>(*pos++ - '0');
    }
    MultiplyAdd(words, kPowersOfTen<uint64_t>[digits], chunk);
  } while (digits == kChunkDigits);
  return pos;
}

bool ParsePlainBignum(std::string_view text, ParsedBignum& number) {
  const char* pos = text.data();
  const char* const end = pos + text.size();
  if (pos != end && (*pos == '-' || *pos == '+')) {
    number.is_negative = *pos++ == '-';
  }
  const char* const integer = pos;
  pos = ReadDigits(pos, end, number.words);
  if (!pos) {
    return false;
  }
  bool has_digits = pos != integer;
  if (pos != end && *pos == '.') {
    const char* const fraction = ++pos;
    while (pos != end && absl::ascii_isdigit(*pos)) {
      ++pos;
    }
    if (pos != fraction) {
      has_digits = true;
      if (*fraction >= '5') {
        MultiplyAdd(number.words, 1, 1);
      }
    }
  }
  return has_digits && pos == end;
}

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

bool ParseScaledBignum(std::string_view text, ParsedBignum& number) {
  ScaledDigits scaled;
  if (!TextParse::ScanNumberText<ScaledDigitsScan>(text.data(), text.size(),
                                                   '.', true, scaled)) {
    return false;
  }
  const std::string_view digits = scaled.digits;
  const auto integral =
    static_cast<size_t>(std::max<int64_t>(scaled.integral, 0));
  const auto integer = digits.substr(0, integral);
  if (!ReadDigits(integer.data(), integer.data() + integer.size(),
                  number.words)) {
    return false;
  }
  for (auto zeros = integral - integer.size(); zeros != 0;) {
    const auto shift = std::min(zeros, kChunkDigits);
    MultiplyAdd(number.words, kPowersOfTen<uint64_t>[shift], 0);
    zeros -= shift;
  }
  if (scaled.integral >= 0 && integral < digits.size() &&
      digits[integral] >= '5') {
    MultiplyAdd(number.words, 1, 1);
  }
  number.is_negative = scaled.negative;
  return true;
}

bool ParseBignum(std::string_view text, ParsedBignum& number) {
  if (!ParsePlainBignum(text, number)) {
    number = {};
    if (!ParseScaledBignum(text, number)) {
      return false;
    }
  }
  if (number.words.empty()) {
    number.words.push_back(0);
    number.is_negative = false;
  }
  return number.words.size() <= Bignum::MAX_DATA_SIZE / sizeof(uint64_t) ||
         Bignum::BlobSize(number.words) <=
           Bignum::BIGNUM_HEADER_SIZE + Bignum::MAX_DATA_SIZE;
}

}  // namespace

bool Bignum::TryVarcharToBignum(const string_t& value, Vector& result,
                                string_t& out) {
  ParsedBignum number;
  if (!ParseBignum(value.AsView(), number)) {
    return false;
  }
  out = MakeBlob(number.words, number.is_negative, [&](idx_t size) {
    return StringVector::EmptyString(result, size);
  });
  return true;
}

std::string Bignum::VarcharToBignum(const string_t& value) {
  ParsedBignum number;
  if (!ParseBignum(value.AsView(), number)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("Could not convert string '", value.AsView(), "' to Bignum"));
  }
  std::string result;
  result.resize_and_overwrite(
    BlobSize(number.words), [&](char* blob, size_t size) {
      WriteBlob(number.words, number.is_negative, blob, size);
      return size;
    });
  return result;
}

// typos:ignore-next-line
// Following CPython and Knuth (TAOCP, Volume 2 (3rd edn), section 4.4, Method
// 1b).
char* BignumDigits::WriteText(char* out) const {
  *out = '-';
  out += is_negative;
  const auto size = bytes.size();
  if (size <= sizeof(uhugeint_t)) [[likely]] {
    return NumberText::WriteUnsigned(ReadWide(), out);
  }
  BignumWords chunks;
  for (size_t from = 0, end = (size - 1) % sizeof(uint64_t) + 1; from < size;
       from = end, end += sizeof(uint64_t)) {
    AppendWord(chunks, Read(from, end - from));
  }
  const auto top_digits = NumberText::Digits(chunks.back());
  const auto lower = std::span(chunks).first(chunks.size() - 1);
  char* const end = out + top_digits + lower.size() * kChunkDigits;
  char* pos = end;
  for (const auto chunk : lower) {
    pos -= kChunkDigits;
    NumberText::Default::WriteUnsignedExact(kChunkBase + chunk,
                                            kChunkDigits + 1, pos - 1);
  }
  NumberText::Default::WriteUnsignedExact(chunks.back(), top_digits, out);
  return end;
}

std::string Bignum::BignumToVarchar(const bignum_t& blob) {
  const BignumDigits number(blob);
  const auto bound = number.TextBound();
  if (bound <= NumberText::SLACK) {
    char text[NumberText::SLACK];
    return std::string(text, number.WriteText(text));
  }
  std::string text;
  text.resize_and_overwrite(
    bound, [&](char* out, size_t) { return number.WriteText(out) - out; });
  return text;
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
