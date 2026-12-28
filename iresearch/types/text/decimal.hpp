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
#include <cstring>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/types/powers_of_ten.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/compiler.hpp"

namespace duckdb {

inline constexpr uint8_t kJsonDecimalWidth = 15;

template<typename T>
class JsonDecimalWriter {
 public:
  JsonDecimalWriter(uint8_t width, uint8_t scale)
    : _fixed_min{scale > 4 ? kPowersOfTen<int64_t>[scale - 4] : 0},
      _width{width},
      _scale{scale} {}

  IRS_FORCE_INLINE char* operator()(char* out, T value) const {
    if (value != 0 && value > -_fixed_min && value < _fixed_min) {
      double real;
      CastParameters parameters;
      TryCastFromDecimal::Operation<T, double>(value, real, parameters, _width,
                                               _scale);
      return NumberText::WriteFloat<NumberText::Json>(real, out);
    }
    char* end =
      NumberText::WriteDecimalWith<NumberText::Default>(value, _scale, out);
    if (_scale == 0) {
      memcpy(end, ".0", 2);
      return end + 2;
    }
    while (end[-1] == '0' && end[-2] != '.') {
      end--;
    }
    return end;
  }

 private:
  int64_t _fixed_min;
  uint8_t _width;
  uint8_t _scale;
};

}  // namespace duckdb
