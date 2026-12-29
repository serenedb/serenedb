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
#include <limits.h>

#include <bit>
#include <cfloat>
#include <cstring>  // strlen() on Solaris
#include <limits>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

struct Radix {
 public:
  template<typename T>
  static inline void EncodeData(data_ptr_t dataptr, T value) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cannot create data from this type"));
  }

  template<typename T>
  static inline T DecodeData(const_data_ptr_t input) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cannot read data from this type"));
  }

  static inline uint32_t EncodeFloat(float x) {
    return EncodeFloating<float, uint32_t>(x);
  }

  static inline float DecodeFloat(uint32_t input) {
    return DecodeFloating<float, uint32_t>(input);
  }

  static inline uint64_t EncodeDouble(double x) {
    return EncodeFloating<double, uint64_t>(x);
  }

  static inline double DecodeDouble(uint64_t input) {
    return DecodeFloating<double, uint64_t>(input);
  }

  static inline bool DecodesExactly(float x) {
    return DecodesExactly<float, uint32_t>(x);
  }

  static inline bool DecodesExactly(double x) {
    return DecodesExactly<double, uint64_t>(x);
  }

 private:
  template<typename T>
  static void EncodeSigned(data_ptr_t dataptr, T value);
  template<typename T>
  static T DecodeSigned(const_data_ptr_t input);

  //! Positive numbers set the sign bit and negative numbers flip every bit,
  //! without a branch on the sign; both zeros share a key, every NaN sorts last
  //! and the infinities take the keys next to the ends.
  template<typename F, typename U>
  static inline U EncodeFloating(F x) {
    constexpr U SIGN = U(1) << (sizeof(U) * 8 - 1);
    constexpr U INFINITE = std::bit_cast<U>(std::numeric_limits<F>::infinity());
    const auto bits = std::bit_cast<U>(x);
    const auto magnitude = static_cast<U>(bits & ~SIGN);
    const auto negative = static_cast<U>(
      static_cast<std::make_signed_t<U>>(bits) >> (sizeof(U) * 8 - 1));
    auto key = static_cast<U>(bits ^ (negative | SIGN));
    key = magnitude == 0 ? SIGN : key;
    key = magnitude == INFINITE ? static_cast<U>(~negative & (~U(0) - 1)) : key;
    return magnitude > INFINITE ? static_cast<U>(~U(0)) : key;
  }

  template<typename F, typename U>
  static inline bool DecodesExactly(F x) {
    constexpr U SIGN = U(1) << (sizeof(U) * 8 - 1);
    const auto bits = std::bit_cast<U>(x);
    return (bits != SIGN) &
           ((bits & ~SIGN) <=
            std::bit_cast<U>(std::numeric_limits<F>::infinity()));
  }

  template<typename F, typename U>
  static inline F DecodeFloating(U input) {
    constexpr U SIGN = U(1) << (sizeof(U) * 8 - 1);
    auto bits = (input & SIGN) != 0 ? static_cast<U>(input ^ SIGN)
                                    : static_cast<U>(~input);
    bits =
      input == 0 ? std::bit_cast<U>(-std::numeric_limits<F>::infinity()) : bits;
    bits = input == static_cast<U>(~U(0) - 1)
             ? std::bit_cast<U>(std::numeric_limits<F>::infinity())
             : bits;
    return std::bit_cast<F>(bits);
  }
};

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, bool value) {
  Store<uint8_t>(value ? 1 : 0, dataptr);
}

template<typename T>
void Radix::EncodeSigned(data_ptr_t dataptr, T value) {
  using UNSIGNED = typename MakeUnsigned<T>::type;
  constexpr auto SIGN =
    static_cast<UNSIGNED>(UNSIGNED(1) << (sizeof(UNSIGNED) * 8 - 1));
  absl::big_endian::Store(
    dataptr, static_cast<UNSIGNED>(static_cast<UNSIGNED>(value) ^ SIGN));
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, int8_t value) {
  EncodeSigned<int8_t>(dataptr, value);
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, int16_t value) {
  EncodeSigned<int16_t>(dataptr, value);
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, int32_t value) {
  EncodeSigned<int32_t>(dataptr, value);
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, int64_t value) {
  EncodeSigned<int64_t>(dataptr, value);
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, uint8_t value) {
  Store<uint8_t>(value, dataptr);
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, uint16_t value) {
  absl::big_endian::Store16(dataptr, value);
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, uint32_t value) {
  absl::big_endian::Store32(dataptr, value);
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, uint64_t value) {
  absl::big_endian::Store64(dataptr, value);
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, hugeint_t value) {
  EncodeData<int64_t>(dataptr, value.upper);
  EncodeData<uint64_t>(dataptr + sizeof(value.upper), value.lower);
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, uhugeint_t value) {
  EncodeData<uint64_t>(dataptr, value.upper);
  EncodeData<uint64_t>(dataptr + sizeof(value.upper), value.lower);
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, float value) {
  absl::big_endian::Store32(dataptr, EncodeFloat(value));
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, double value) {
  absl::big_endian::Store64(dataptr, EncodeDouble(value));
}

template<>
inline void Radix::EncodeData(data_ptr_t dataptr, interval_t value) {
  EncodeData<int32_t>(dataptr, value.months);
  dataptr += sizeof(value.months);
  EncodeData<int32_t>(dataptr, value.days);
  dataptr += sizeof(value.days);
  EncodeData<int64_t>(dataptr, value.micros);
}

template<>
inline bool Radix::DecodeData(const_data_ptr_t input) {
  return Load<uint8_t>(input) != 0;
}

template<typename T>
T Radix::DecodeSigned(const_data_ptr_t input) {
  using UNSIGNED = typename MakeUnsigned<T>::type;
  constexpr auto SIGN =
    static_cast<UNSIGNED>(UNSIGNED(1) << (sizeof(UNSIGNED) * 8 - 1));
  return static_cast<T>(
    static_cast<UNSIGNED>(absl::big_endian::Load<UNSIGNED>(input) ^ SIGN));
}

template<>
inline int8_t Radix::DecodeData(const_data_ptr_t input) {
  return DecodeSigned<int8_t>(input);
}

template<>
inline int16_t Radix::DecodeData(const_data_ptr_t input) {
  return DecodeSigned<int16_t>(input);
}

template<>
inline int32_t Radix::DecodeData(const_data_ptr_t input) {
  return DecodeSigned<int32_t>(input);
}

template<>
inline int64_t Radix::DecodeData(const_data_ptr_t input) {
  return DecodeSigned<int64_t>(input);
}

template<>
inline uint8_t Radix::DecodeData(const_data_ptr_t input) {
  return Load<uint8_t>(input);
}

template<>
inline uint16_t Radix::DecodeData(const_data_ptr_t input) {
  return absl::big_endian::Load16(input);
}

template<>
inline uint32_t Radix::DecodeData(const_data_ptr_t input) {
  return absl::big_endian::Load32(input);
}

template<>
inline uint64_t Radix::DecodeData(const_data_ptr_t input) {
  return absl::big_endian::Load64(input);
}

template<>
inline hugeint_t Radix::DecodeData(const_data_ptr_t input) {
  hugeint_t result;
  result.upper = DecodeData<int64_t>(input);
  result.lower = DecodeData<uint64_t>(input + sizeof(int64_t));
  return result;
}

template<>
inline uhugeint_t Radix::DecodeData(const_data_ptr_t input) {
  uhugeint_t result;
  result.upper = DecodeData<uint64_t>(input);
  result.lower = DecodeData<uint64_t>(input + sizeof(uint64_t));
  return result;
}

template<>
inline float Radix::DecodeData(const_data_ptr_t input) {
  return DecodeFloat(absl::big_endian::Load32(input));
}

template<>
inline double Radix::DecodeData(const_data_ptr_t input) {
  return DecodeDouble(absl::big_endian::Load64(input));
}

template<>
inline interval_t Radix::DecodeData(const_data_ptr_t input) {
  interval_t result;
  result.months = DecodeData<int32_t>(input);
  result.days = DecodeData<int32_t>(input + sizeof(int32_t));
  result.micros =
    DecodeData<int64_t>(input + sizeof(int32_t) + sizeof(int32_t));
  return result;
}

}  // namespace duckdb
