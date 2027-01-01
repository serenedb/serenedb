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
#include <limits>
#include <span>
#include <string_view>
#include <type_traits>

#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/string.hpp"

namespace duckdb {

using digit_t = uint32_t;
using twodigit_t = uint64_t;

struct BoundCastInfo;
struct CastParameters;

//! The Bignum class is a static class that holds helper functions for the
//! Bignum type.
class Bignum {
 public:
  //! This is the maximum number of bytes a BIGNUM can have on it's data size
  //! i.e., 2^(8*3-1) - 1.
  static constexpr uint32_t MAX_DATA_SIZE = 8388607;
  //! Header size of a Bignum is always 3 bytes.
  static constexpr uint8_t BIGNUM_HEADER_SIZE = 3;
  //! Max(e such that 10**e fits in a digit_t)
  static constexpr uint8_t DECIMAL_SHIFT = 9;
  //! 10 ** DECIMAL_SHIFT
  static constexpr digit_t DECIMAL_BASE = 1000000000;
  //! Bytes of a digit_t
  static constexpr uint8_t DIGIT_BYTES = sizeof(digit_t);
  //! Bits of a digit_t
  static constexpr uint8_t DIGIT_BITS = DIGIT_BYTES * 8;
  //! Verifies if a Bignum is valid. i.e., if it has 3 header bytes. The header
  //! correctly represents the number of data bytes, and the data bytes has no
  //! leading zero bytes.
  static void Verify(const bignum_t& input);

  static uint32_t Header(uint64_t number_of_bytes, bool is_negative) {
    constexpr uint32_t NOT_NEGATIVE = 0x00800000;
    const auto header = static_cast<uint32_t>(number_of_bytes) | NOT_NEGATIVE;
    return is_negative ? ~header & 0x00FFFFFF : header;
  }
  //! Sets the header of a bignum (i.e., char* blob), depending on the number of
  //! bytes that bignum needs and if it's a negative number
  static void SetHeader(char* blob, uint64_t number_of_bytes, bool is_negative);
  static idx_t BlobSize(std::span<const uint64_t> lowest_first) {
    return BIGNUM_HEADER_SIZE + (lowest_first.size() - 1) * sizeof(uint64_t) +
           (std::bit_width(lowest_first.back() | 1) + 7) / 8;
  }
  static void WriteBlob(std::span<const uint64_t> lowest_first,
                        bool is_negative, char* blob, idx_t size) {
    const uint64_t sign = is_negative ? ~uint64_t(0) : 0;
    const auto data_size = size - BIGNUM_HEADER_SIZE;
    const auto lower = lowest_first.first(lowest_first.size() - 1);
    const auto top_bits = (data_size - lower.size_bytes()) * 8;
    const uint64_t top = (lowest_first.back() ^ sign) << (64 - top_bits);
    absl::big_endian::Store32(blob, Header(data_size, is_negative) << 8 |
                                      static_cast<uint32_t>(top >> 56));
    absl::big_endian::Store64(blob + sizeof(uint32_t), top << 8);
    char* end = blob + size;
    for (const auto word : lower) {
      end -= sizeof(word);
      absl::big_endian::Store64(end, word ^ sign);
    }
  }
  template<typename ALLOCATE>
  IRS_FORCE_INLINE static string_t MakeBlob(
    std::span<const uint64_t> lowest_first, bool is_negative,
    ALLOCATE&& allocate) {
    const auto size = BlobSize(lowest_first);
    if (size <= string_t::INLINE_LENGTH) {
      char inlined[string_t::INLINE_LENGTH];
      WriteBlob(lowest_first, is_negative, inlined, size);
      string_t blob;
      blob.SetInlined(inlined, static_cast<uint32_t>(size));
      return blob;
    }
    string_t blob = allocate(size);
    WriteBlob(lowest_first, is_negative, blob.GetDataWriteable(), size);
    blob.Finalize();
    return blob;
  }
  //! Initializes and returns a blob with value 0, allocated in Vector& result
  static bignum_t InitializeBignumZero(Vector& result);
  static std::string InitializeBignumZero();

  //! Switch Case of To Bignum Conversion
  static BoundCastInfo NumericToBignumCastSwitch(const LogicalType& source);

  //! ----------------------------------- Varchar Cast
  //! ----------------------------------- // Function to prepare a varchar for
  //! conversion. We trim zero's, check for negative values, and what-not
  //! Returns false if this is an invalid varchar
  static bool VarcharFormatting(const string_t& value, idx_t& start_pos,
                                idx_t& end_pos, bool& is_negative,
                                bool& is_zero, bool& should_round_up);
  //! Encodes a VARCHAR into a BIGNUM blob using formatting information returned
  //! by VarcharFormatting.
  static std::string EncodeBignum(const string_t& value, idx_t start_pos,
                                  idx_t end_pos, bool is_negative,
                                  bool is_zero);
  //! Encodes a VARCHAR into a BIGNUM blob, applying decimal rounding if
  //! requested.
  static std::string EncodeVarcharBignum(const string_t& value, idx_t start_pos,
                                         idx_t end_pos, bool is_negative,
                                         bool is_zero, bool should_round_up);
  //! Converts a Digit to a char
  static char DigitToChar(int digit);
  //! Function to convert BIGNUM blob to a VARCHAR
  static std::string BignumToVarchar(const bignum_t& blob);
  //! Function to convert Varchar to BIGNUM blob
  static std::string VarcharToBignum(const string_t& value);
  static bool TryVarcharToBignum(const string_t& value, std::string& result);
  static bool TryVarcharToBignum(const string_t& value, Vector& result,
                                 string_t& out);
  //! ----------------------------------- Double Cast
  //! ----------------------------------- //
  template<typename T>
  static bool BignumToFloating(const bignum_t& blob, T& result);
  template<typename T>
  static bool BignumToInt(const bignum_t& blob, T& result);
  [[noreturn]] static void ThrowInvalidSize();
};

struct BignumDigits {
  explicit BignumDigits(const bignum_t& blob) : bytes(blob.data.AsView()) {
    if (bytes.size() <= Bignum::BIGNUM_HEADER_SIZE) [[unlikely]] {
      Bignum::ThrowInvalidSize();
    }
    is_negative = (bytes[0] & 0x80) == 0;
    bytes.remove_prefix(Bignum::BIGNUM_HEADER_SIZE);
  }

  uint8_t Digit(char byte) const {
    return static_cast<uint8_t>(is_negative ? ~byte : byte);
  }

  uint64_t Read(size_t from, size_t size) const {
    constexpr auto HALF = sizeof(uint32_t);
    const auto* data = bytes.data() + from;
    const uint64_t sign = is_negative ? ~uint64_t(0) : 0;
    auto result = sign;
    if (size >= HALF) {
      result = result << 32 | absl::big_endian::Load32(data);
      result = result << ((size - HALF) * 8) |
               absl::big_endian::Load32(data + size - HALF);
    } else {
      for (size_t i = 0; i < size; i++) {
        result = result << 8 | static_cast<uint8_t>(data[i]);
      }
    }
    return result ^ sign;
  }

  std::string_view bytes;
  bool is_negative;
};

template<typename T>
bool Bignum::BignumToInt(const bignum_t& blob, T& result) {
  using MAGNITUDE =
    std::conditional_t<sizeof(T) <= sizeof(uint64_t), uint64_t, uhugeint_t>;
  const BignumDigits digits(blob);
  const auto size = digits.bytes.size();
  if (size > sizeof(MAGNITUDE)) {
    return false;
  }
  MAGNITUDE magnitude;
  if constexpr (std::is_same_v<MAGNITUDE, uint64_t>) {
    magnitude = digits.Read(0, size);
  } else {
    const auto lower = std::min(size, sizeof(uint64_t));
    magnitude = uhugeint_t(digits.Read(0, size - lower),
                           digits.Read(size - lower, lower));
  }
  const auto max = static_cast<MAGNITUDE>(NumericLimits<T>::Maximum());
  const auto below_zero =
    NumericLimits<T>::IsSigned() ? max + MAGNITUDE(1) : MAGNITUDE(0);
  if (magnitude > (digits.is_negative ? below_zero : max)) {
    return false;
  }
  result = static_cast<T>(digits.is_negative ? -magnitude : magnitude);
  return true;
}

struct TryCastToBignum {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result, Vector& result_vector,
                               CastParameters& parameters) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported type for try cast to BIGNUM"));
  }
};

template<>
bool TryCastToBignum::Operation(double double_value, bignum_t& result_value,
                                Vector& result, CastParameters& parameters);

template<>
bool TryCastToBignum::Operation(float float_value, bignum_t& result_value,
                                Vector& result, CastParameters& parameters);

template<>
bool TryCastToBignum::Operation(string_t input_value, bignum_t& result_value,
                                Vector& result, CastParameters& parameters);

struct BignumCastToVarchar {
  template<typename SRC>
  static string_t Operation(SRC input, StringHeap& heap) {
    return heap.AddBlob(Bignum::BignumToVarchar(input));
  }
};

struct BignumToFloatingCast {
  template<typename SRC, typename DST>
  static bool Operation(const SRC& input, DST& result) {
    return Bignum::BignumToFloating(input, result);
  }
};

struct BignumToIntCast {
  template<typename SRC, typename DST>
  static bool Operation(const SRC& input, DST& result) {
    return Bignum::BignumToInt(input, result);
  }
};

}  // namespace duckdb
