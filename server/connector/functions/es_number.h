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

#pragma once

#include <absl/numeric/int128.h>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace sdb::connector {

// A decimal number without rounding.
struct EsDecimal {
  // Beyond this a decimal is more than any number of a field.
  static constexpr absl::int128 kLimit = absl::int128{1} << 100;

  absl::uint128 digits = 0;
  int64_t exponent = 0;
  bool negative = false;
  // Digits follow that are left out.
  bool more = false;

  absl::int128 Floor() const { return negative ? -Up() : Down(); }
  absl::int128 Ceil() const { return negative ? -Down() : Up(); }

 private:
  absl::int128 Round(bool up) const;
  absl::int128 Down() const { return Round(false); }
  absl::int128 Up() const { return Round(true); }
};

std::optional<EsDecimal> ReadEsDecimal(std::string_view text);

// The shortest text that reads as the value.
std::string EsShortText(double value);

// The value as Elasticsearch writes it into a text.
std::string EsDoubleText(double value);

// What a half_float holds, infinite if the value is too large.
float ToEsHalfFloat(double value);

// The whole number that a scaled_float keeps of a value.
int64_t ScaleEsNumber(double value, double factor);

}  // namespace sdb::connector
