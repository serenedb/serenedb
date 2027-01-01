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

#include <cstdint>
#include <string>
#include <string_view>

#include "iresearch/utils/debug/assert.hpp"

namespace irs {

inline std::string RomanNumeral(int32_t number) {
  static constexpr std::string_view kHundreds[] = {
    "", "C", "CC", "CCC", "CD", "D", "DC", "DCC", "DCCC", "CM",
  };
  static constexpr std::string_view kTens[] = {
    "", "X", "XX", "XXX", "XL", "L", "LX", "LXX", "LXXX", "XC",
  };
  static constexpr std::string_view kOnes[] = {
    "", "I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX",
  };
  SDB_ASSERT(number > 0);
  std::string numeral(number / 1000, 'M');
  numeral += kHundreds[number / 100 % 10];
  numeral += kTens[number / 10 % 10];
  numeral += kOnes[number % 10];
  return numeral;
}

}  // namespace irs
