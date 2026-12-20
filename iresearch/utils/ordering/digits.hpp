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

#include <algorithm>
#include <cstddef>
#include <cstdint>

#include "iresearch/utils/shared.hpp"

namespace irs::ordering::detail {

class PowerDigits {
 public:
  PowerDigits(uint32_t shift, uint32_t bits) : _shift{shift}, _bits{bits} {}

  size_t Buckets() const { return size_t{1} << _bits; }

  auto Pass(uint32_t pass) const {
    return [shift = _shift + pass * _bits,
            mask = Buckets() - 1]<typename Word>(Word word) -> size_t {
      return static_cast<size_t>(word >> shift) & mask;
    };
  }

 private:
  uint32_t _shift;
  uint32_t _bits;
};

IRS_FORCE_INLINE inline uint64_t HighProduct(uint64_t left, uint64_t right) {
  return static_cast<uint64_t>((static_cast<unsigned __int128>(left) * right) >>
                               64);
}

inline uint64_t ReciprocalOf(uint64_t divisor) {
  return ~uint64_t{0} / divisor + 1;
}

class OddDigits {
 public:
  OddDigits(uint32_t shift, uint32_t covered, uint32_t passes)
    : _shift{shift},
      _mask{~uint64_t{0} >> (64 - covered)},
      _divisor{(uint64_t{1} << ((covered + passes - 1) / passes)) - 1},
      _last{passes - 1} {}

  size_t Buckets() const {
    uint64_t most = _mask;
    for (uint32_t pass = 0; pass < _last; ++pass) {
      most /= _divisor;
    }
    return std::max(_divisor, most + 1);
  }

  auto Pass(uint32_t pass) const {
    uint64_t below = 1;
    for (uint32_t i = 0; i < pass; ++i) {
      below *= _divisor;
    }
    const bool first = pass == 0;
    const uint64_t lower = first ? 0 : ReciprocalOf(below);
    const uint64_t upper = ReciprocalOf(below * _divisor);
    return [shift = _shift, mask = _mask, divisor = _divisor, first,
            last = pass == _last, lower, upper](uint64_t word) -> size_t {
      const uint64_t value = (word >> shift) & mask;
      const uint64_t here = first ? value : HighProduct(value, lower);
      return last ? here : here - HighProduct(value, upper) * divisor;
    };
  }

 private:
  uint32_t _shift;
  uint64_t _mask;
  uint64_t _divisor;
  uint32_t _last;
};

class PowerSplit {
 public:
  PowerSplit(uint32_t top, uint32_t bits) : _shift{top - bits}, _bits{bits} {}

  size_t Buckets() const { return size_t{1} << _bits; }

  template<typename Word>
  IRS_FORCE_INLINE size_t operator()(Word word) const {
    return static_cast<size_t>(word >> _shift) & (Buckets() - 1);
  }

 private:
  uint32_t _shift;
  uint32_t _bits;
};

class OddSplit {
 public:
  OddSplit(uint32_t top, uint32_t bits)
    : _shift{64 - top}, _buckets{(uint64_t{1} << bits) - 1} {}

  size_t Buckets() const { return _buckets; }

  IRS_FORCE_INLINE size_t operator()(uint64_t word) const {
    return HighProduct(word << _shift, _buckets);
  }

 private:
  uint32_t _shift;
  uint64_t _buckets;
};

}  // namespace irs::ordering::detail
