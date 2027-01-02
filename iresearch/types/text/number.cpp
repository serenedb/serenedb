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

#include "iresearch/types/text/number.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/numbers.h>

#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstring>
#include <string_view>

#include "iresearch/types/text/number_float.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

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
  if (irs::HasAvx512Ifma()) {
    return WriteUnsignedIfma({value.upper, value.lower}, out);
  }
#endif
  return WriteUnsignedWith<NumberText::Mixed>({value.upper, value.lower}, out);
}

char* NumberText::WriteSigned(hugeint_t value, char* out) {
#if defined(__x86_64__)
  if (irs::HasAvx512Ifma()) {
    return WriteSignedIfma(value, out);
  }
#endif
  return WriteSignedWith<NumberText::Mixed>(value, out);
}

#if defined(__x86_64__)
template<typename FORM, typename T>
DUCKDB_IFMA_TARGET static char* WriteFloatIfma(T value, char* out) {
  return number_text_float::WriteFloat<FORM, NumberText::Ifma>(value, out);
}
#endif

template<typename FORM, typename T>
static char* WriteFloatOf(T value, char* out) {
#if defined(__x86_64__)
  if (irs::HasAvx512Ifma()) {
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

constexpr size_t MOST_DIGITS = 17;

struct RoundedDigits {
  std::array<char, 2 * MOST_DIGITS> text;
  int count;
  int point;
};

RoundedDigits RoundDigits(const number_text_float::Digits& shortest,
                          int decimals, bool fixed) {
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

uint64_t EightDigits(uint64_t value) {
  const auto thousands = (value * 109951163) >> 40;
  const auto fours = thousands + ((value - 10000 * thousands) << 32);
  const auto hundreds = ((fours * 10486) >> 20) & 0x0000007F0000007F;
  const auto twos = hundreds + ((fours - 100 * hundreds) << 16);
  const auto tens = ((twos * 103) >> 10) & 0x000F000F000F000F;
  return tens + ((twos - 10 * tens) << 8) + 0x3030303030303030;
}

char* WriteFewDecimals(double magnitude, int decimals, char* out) {
  constexpr double BELOW = 1e8;
  constexpr uint64_t PARTS = 10000000;
  if (!(magnitude < BELOW)) {
    return nullptr;
  }
  const auto parts = static_cast<uint64_t>(magnitude * PARTS + 0.5);
  if (static_cast<double>(parts) / PARTS != magnitude) {
    return nullptr;
  }
  const auto whole = parts / PARTS;
  const auto text = EightDigits(parts - whole * PARTS);
  const auto written = 7 - std::countl_zero(text ^ 0x3030303030303030) / 8;
  if (written > decimals) {
    return nullptr;
  }
  out = NumberText::Default::WriteUnsigned(whole, out);
  absl::little_endian::Store64(out, text);
  *out = '.';
  return out + 1 + written;
}

char* WriteDigits(char* out, const RoundedDigits& digits, int from, int to) {
  memcpy(out, digits.text.data() + from, MOST_DIGITS);
  return out + (to - from);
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
  if (char* const end =
        WriteFewDecimals(magnitude, decimals, out + (value < 0))) {
    return end;
  }
  const bool fixed = magnitude > FIXED_ABOVE && magnitude < FIXED_BELOW;
  const auto shortest =
    number_text_float::ShortestDigits<NumberText::Default>(magnitude);
  using LAYOUT = number_text_float::Layout<Postgres, double>;
  if (fixed && shortest.point >= LAYOUT::MIN_POINT &&
      shortest.count - shortest.point <= decimals) {
    return number_text_float::WriteDigits<LAYOUT>(shortest, value < 0, out);
  }
  constexpr int kMostDecimals = 400;
  const auto digits =
    RoundDigits(shortest, std::clamp(decimals, 0, kMostDecimals), fixed);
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
    memcpy(out, "0000000000000000", 16);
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
