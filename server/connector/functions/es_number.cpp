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

#include "connector/functions/es_number.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <cmath>
#include <limits>

#include "utils/json_builder.hpp"

namespace sdb::connector {

absl::int128 EsDecimal::Round(bool up) const {
  auto value = digits;
  bool rest = more;
  auto shift = exponent;
  for (; shift < 0 && value != 0; ++shift) {
    rest |= value % 10 != 0;
    value /= 10;
  }
  const auto limit = static_cast<absl::uint128>(kLimit);
  for (; shift > 0 && value != 0 && value < limit; --shift) {
    value *= 10;
  }
  if (value >= limit) {
    return kLimit;
  }
  return static_cast<absl::int128>(value) + (up && rest ? 1 : 0);
}

std::optional<EsDecimal> ReadEsDecimal(std::string_view text) {
  constexpr auto kMost = std::numeric_limits<absl::uint128>::max() / 10 - 1;
  EsDecimal out;
  out.negative = absl::ConsumePrefix(&text, "-");
  if (!out.negative) {
    absl::ConsumePrefix(&text, "+");
  }
  bool point = false;
  bool any = false;
  size_t i = 0;
  for (; i < text.size(); ++i) {
    if (text[i] == '.' && !point) {
      point = true;
      continue;
    }
    if (!absl::ascii_isdigit(text[i])) {
      break;
    }
    any = true;
    if (out.digits < kMost) {
      out.digits = out.digits * 10 + (text[i] - '0');
      out.exponent -= point;
    } else {
      out.more |= text[i] != '0';
      out.exponent += !point;
    }
  }
  if (!any) {
    return std::nullopt;
  }
  if (i < text.size()) {
    int32_t exponent = 0;
    if (absl::ascii_tolower(text[i]) != 'e' ||
        !absl::SimpleAtoi(text.substr(i + 1), &exponent)) {
      return std::nullopt;
    }
    out.exponent += exponent;
  }
  return out;
}

std::string EsShortText(double value) {
  utils::JsonBuilder sb;
  sb.Append(value);
  return std::string{sb.View()};
}

std::string EsDoubleText(double value) {
  if (!std::isfinite(value)) {
    return std::isnan(value) ? "NaN" : value < 0 ? "-Infinity" : "Infinity";
  }
  const auto* const sign = std::signbit(value) ? "-" : "";
  if (value == 0) {
    return absl::StrCat(sign, "0.0");
  }
  const auto decimal = *ReadEsDecimal(EsShortText(value));
  auto exponent = decimal.exponent;
  auto digits = absl::StrCat(decimal.digits);
  while (digits.size() > 1 && digits.back() == '0') {
    digits.pop_back();
    ++exponent;
  }
  const auto size = static_cast<int64_t>(digits.size());
  const auto point = size + exponent;
  const std::string_view all{digits};
  if (const auto size_of = std::abs(value); size_of < 1e-3 || size_of >= 1e7) {
    return absl::StrCat(sign, all.substr(0, 1), ".",
                        size > 1 ? all.substr(1) : "0", "E", point - 1);
  }
  if (point <= 0) {
    return absl::StrCat(sign, "0.", std::string(-point, '0'), all);
  }
  if (point >= size) {
    return absl::StrCat(sign, all, std::string(point - size, '0'), ".0");
  }
  return absl::StrCat(sign, all.substr(0, point), ".", all.substr(point));
}

float ToEsHalfFloat(double value) {
  return static_cast<float>(static_cast<_Float16>(static_cast<float>(value)));
}

int64_t ScaleEsNumber(double value, double factor) {
  const auto scaled = value * factor;
  const auto down = std::floor(scaled);
  const auto rounded = scaled - down >= 0.5 ? down + 1 : down;
  return rounded >= 0x1p63    ? std::numeric_limits<int64_t>::max()
         : rounded <= -0x1p63 ? std::numeric_limits<int64_t>::min()
                              : static_cast<int64_t>(rounded);
}

}  // namespace sdb::connector
