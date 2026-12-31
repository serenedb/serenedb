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

#include <string_view>

#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/utils/compiler.hpp"

namespace duckdb {

struct JsonScalar {
  enum class Kind : uint8_t {
    BOOLEAN,
    SIGNED,
    UNSIGNED,
    DOUBLE,
    TEXT,
    OTHER,
  };

  Kind kind = Kind::OTHER;
  bool boolean = false;
  int64_t signed_integer = 0;
  uint64_t unsigned_integer = 0;
  double real = 0;
  std::string_view text;

  string_t Text() const {
    return string_t(text.data(), UnsafeNumericCast<uint32_t>(text.size()));
  }

  template<typename F>
  IRS_FORCE_INLINE bool Visit(F&& f) const {
    switch (kind) {
      case Kind::BOOLEAN:
        return f(boolean);
      case Kind::SIGNED:
        return f(signed_integer);
      case Kind::UNSIGNED:
        return f(unsigned_integer);
      case Kind::DOUBLE:
        return f(real);
      case Kind::TEXT:
        return f(Text());
      default:
        return false;
    }
  }
};

template<typename T>
bool JsonScalarNumber(const JsonScalar& scalar, bool strict, T& result) {
  return scalar.Visit([&]<typename S>(S value) IRS_FORCE_INLINE {
    return TryCast::Operation<S, T>(value, result, strict);
  });
}

template<typename T>
bool JsonScalarDecimal(const JsonScalar& scalar, CastParameters& parameters,
                       uint8_t width, uint8_t scale, T& result) {
  return scalar.Visit([&]<typename S>(S value) IRS_FORCE_INLINE {
    return TryCastToDecimal::Operation<S, T>(value, result, parameters, width,
                                             scale);
  });
}

}  // namespace duckdb
