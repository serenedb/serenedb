////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/number_text.hpp"

#include <absl/strings/numbers.h>

#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstring>
#include <string_view>

#include "iresearch/common/number_text_float.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/types/cast_helpers.hpp"

namespace duckdb {

#if defined(__x86_64__)
static const bool HAS_IFMA =
  __builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512vl") &&
  __builtin_cpu_supports("avx512bw") && __builtin_cpu_supports("avx512dq") &&
  __builtin_cpu_supports("avx512ifma");
#endif

bool NumberText::HasIfma() {
#if defined(__x86_64__)
  return HAS_IFMA;
#else
  return false;
#endif
}

char* NumberText::WriteUnsigned(uint64_t value, char* out) {
#if defined(__x86_64__)
  if (HAS_IFMA) {
    return Ifma::WriteUnsignedOutOfLine(value, out);
  }
#endif
  return Default::WriteUnsigned(value, out);
}

char* NumberText::WriteSigned(int64_t value, char* out) {
#if defined(__x86_64__)
  if (HAS_IFMA) {
    return Ifma::WriteSignedOutOfLine(value, out);
  }
#endif
  return Default::WriteSigned(value, out);
}

#if DUCKDB_NUMBER_TEXT_SIMD
using WideWriter = NumberText::Mixed;
#else
using WideWriter = NumberText::Portable;
#endif

#if defined(__x86_64__)
DUCKDB_IFMA_TARGET static char* WriteUnsignedIfma(NumberText::Wide value,
                                                  char* out) {
  return NumberText::WriteUnsignedWith<NumberText::IfmaMixed>(value, out);
}

DUCKDB_IFMA_TARGET static char* WriteSignedIfma(hugeint_t value, char* out) {
  return NumberText::WriteSignedWith<NumberText::IfmaMixed>(value, out);
}
#endif

char* NumberText::WriteUnsigned(uhugeint_t value, char* out) {
#if defined(__x86_64__)
  if (HAS_IFMA) {
    return WriteUnsignedIfma({value.upper, value.lower}, out);
  }
#endif
  return WriteUnsignedWith<WideWriter>({value.upper, value.lower}, out);
}

char* NumberText::WriteSigned(hugeint_t value, char* out) {
#if defined(__x86_64__)
  if (HAS_IFMA) {
    return WriteSignedIfma(value, out);
  }
#endif
  return WriteSignedWith<WideWriter>(value, out);
}

template<typename T>
char* NumberText::WriteDecimal(T value, uint8_t width, uint8_t scale,
                               char* out) {
  return WriteDecimalWith<Default>(value, scale, out);
}

template char* NumberText::WriteDecimal<int16_t>(int16_t value, uint8_t width,
                                                 uint8_t scale, char* out);
template char* NumberText::WriteDecimal<int32_t>(int32_t value, uint8_t width,
                                                 uint8_t scale, char* out);
template char* NumberText::WriteDecimal<int64_t>(int64_t value, uint8_t width,
                                                 uint8_t scale, char* out);
template char* NumberText::WriteDecimal<hugeint_t>(hugeint_t value,
                                                   uint8_t width, uint8_t scale,
                                                   char* out);

#if defined(__x86_64__)
template<typename FORM, typename T>
DUCKDB_IFMA_TARGET static char* WriteFloatIfma(T value, char* out) {
  return number_text_float::WriteFloat<FORM, NumberText::Ifma>(value, out);
}
#endif

template<typename FORM, typename T>
static char* WriteFloatOf(T value, char* out) {
#if defined(__x86_64__)
  if (HAS_IFMA) {
    return WriteFloatIfma<FORM>(value, out);
  }
#endif
  return number_text_float::WriteFloat<FORM, NumberText::Default>(value, out);
}

template<>
char* NumberText::WriteFloat<NumberText::Postgres, double>(double value,
                                                           char* out) {
  return WriteFloatOf<Postgres>(value, out);
}

template<>
char* NumberText::WriteFloat<NumberText::Postgres, float>(float value,
                                                          char* out) {
  return WriteFloatOf<Postgres>(value, out);
}

template<>
char* NumberText::WriteFloat<NumberText::DuckDB, double>(double value,
                                                         char* out) {
  return WriteFloatOf<DuckDB>(value, out);
}

template<>
char* NumberText::WriteFloat<NumberText::DuckDB, float>(float value,
                                                        char* out) {
  return WriteFloatOf<DuckDB>(value, out);
}

template<>
char* NumberText::WriteFloat<NumberText::Json, double>(double value,
                                                       char* out) {
  return WriteFloatOf<Json>(value, out);
}

template<>
char* NumberText::WriteFloat<NumberText::Json, float>(float value, char* out) {
  return WriteFloatOf<Json>(value, out);
}

namespace {

struct RoundedDigits {
  std::array<char, 18> text;
  int count;
  int point;
};

RoundedDigits RoundDigits(double magnitude, int decimals, bool fixed) {
  const auto shortest =
    number_text_float::ShortestDigits<NumberText::Default>(magnitude);
  RoundedDigits digits;
  number_text_float::Store17(digits.text.data(), shortest);
  digits.count = shortest.count;
  digits.point = shortest.point;
  const int kept = decimals + (fixed ? digits.point : 1);
  if (kept >= digits.count) {
    return digits;
  }
  const bool rounds_up = [&] {
    if (kept < 0) {
      return false;
    }
    const auto next = digits.text[static_cast<size_t>(kept)];
    const bool odd =
      kept > 0 && (digits.text[static_cast<size_t>(kept - 1)] - '0') % 2 != 0;
    return next > '5' || (next == '5' && (kept + 1 < digits.count || odd));
  }();
  digits.count = std::max(kept, 0);
  const char dropped = rounds_up ? '9' : '0';
  while (digits.count > 0 &&
         digits.text[static_cast<size_t>(digits.count - 1)] == dropped) {
    --digits.count;
  }
  if (rounds_up) {
    if (digits.count == 0) {
      digits.text[0] = '1';
      digits.count = 1;
      ++digits.point;
    } else {
      ++digits.text[static_cast<size_t>(digits.count - 1)];
    }
  }
  return digits;
}

char* WriteDigits(char* out, const RoundedDigits& digits, int from, int to) {
  const auto size = static_cast<size_t>(to - from);
  memcpy(out, digits.text.data() + from, size);
  return out + size;
}

}  // namespace

char* NumberText::WriteRounded(double value, int decimals, char* out) {
  constexpr double FIXED_ABOVE = 1e-8;
  constexpr double FIXED_BELOW = 1e15;
  if (!std::isfinite(value)) [[unlikely]] {
    return number_text_float::WriteSpecial<Postgres>(
      std::signbit(value), std::isnan(value), /*zero=*/false, out);
  }
  const auto magnitude = std::abs(value);
  *out = '-';
  if (magnitude < FIXED_BELOW &&
      static_cast<double>(static_cast<uint64_t>(magnitude)) == magnitude) {
    return WriteUnsigned(static_cast<uint64_t>(magnitude), out + (value < 0));
  }
  const bool fixed = magnitude > FIXED_ABOVE && magnitude < FIXED_BELOW;
  const auto digits = RoundDigits(magnitude, std::max(decimals, 0), fixed);
  const auto [text, count, point] = digits;
  if (count == 0) {
    *out = '0';
    return out + 1;
  }
  out += value < 0;
  if (!fixed) {
    *out++ = text[0];
    if (count > 1) {
      *out++ = '.';
      out = WriteDigits(out, digits, 1, count);
    }
    const auto exponent = point - 1;
    *out++ = 'e';
    *out++ = exponent < 0 ? '-' : '+';
    return WriteUnsigned(static_cast<uint64_t>(std::abs(exponent)), out);
  }
  if (point <= 0) {
    memcpy(out, "0.00000000", 10);
    return WriteDigits(out + 2 - point, digits, 0, count);
  }
  if (count <= point) {
    out = WriteDigits(out, digits, 0, count);
    memset(out, '0', static_cast<size_t>(point - count));
    return out + (point - count);
  }
  out = WriteDigits(out, digits, 0, point);
  *out++ = '.';
  return WriteDigits(out, digits, point, count);
}

#if defined(__x86_64__)
DUCKDB_IFMA_TARGET char* NumberText::Ifma::WriteUnsignedOutOfLine(
  uint64_t value, char* out) {
  return WriteUnsigned(value, out);
}

DUCKDB_IFMA_TARGET char* NumberText::Ifma::WriteSignedOutOfLine(int64_t value,
                                                                char* out) {
  return WriteSigned(value, out);
}
#endif

}  // namespace duckdb
