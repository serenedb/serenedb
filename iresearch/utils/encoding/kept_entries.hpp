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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

#include "iresearch/utils/compiler.hpp"

namespace irs::encoding {

class KeptEntries {
 public:
  bool Known() const noexcept { return !_kept.empty(); }

  void Set(std::vector<uint64_t> kept_entries, size_t size) {
    _kept = std::move(kept_entries);
    _size = size;
    _kept[size / 64] &= (uint64_t{1} << size % 64) - 1;
    size_t kept = 0;
    _first = size;
    size_t end = 0;
    for (size_t word = 0; word != _kept.size(); ++word) {
      if (const uint64_t bits = _kept[word]; bits != 0) {
        kept += static_cast<size_t>(std::popcount(bits));
        _first = std::min(_first, word * 64 + std::countr_zero(bits));
        end = word * 64 + 64 - std::countl_zero(bits);
      }
    }
    _count = kept;
    _range = kept == 0 || end - _first == kept;
  }

  template<typename C>
  void Mask(const C* codes, size_t count, uint64_t* mask) const noexcept {
    if (_range) {
      const auto first = static_cast<C>(_first);
      const auto last = static_cast<C>(_count - 1);
      EachWord(count, mask, [&](size_t i) IRS_FORCE_INLINE {
        return static_cast<C>(codes[i] - first) <= last;
      });
      return;
    }
    EachWord(count, mask, [&](size_t i) IRS_FORCE_INLINE {
      const size_t code = codes[i];
      return (_kept[code / 64] >> code % 64 & 1) != 0;
    });
  }

  void SetRange(size_t first, size_t count, size_t size) {
    _kept.assign(1, 0);
    _size = size;
    _first = first;
    _count = count;
    _range = true;
  }

  bool Keeps(size_t entry) const noexcept {
    return _range ? entry - _first < _count
                  : (_kept[entry / 64] >> entry % 64 & 1) != 0;
  }

  bool None() const noexcept { return _count == 0; }

  bool Every() const noexcept { return _count == _size; }

 private:
  template<typename Keeps>
  IRS_FORCE_INLINE static void EachWord(size_t count, uint64_t* mask,
                                        Keeps&& keeps) noexcept {
    size_t first = 0;
    for (; first + 64 <= count; first += 64) {
      uint64_t word = 0;
      for (size_t i = 0; i != 64; ++i) {
        word |= uint64_t{keeps(first + i)} << i;
      }
      mask[first / 64] = word;
    }
    if (first != count) {
      uint64_t word = 0;
      for (size_t i = 0; first + i != count; ++i) {
        word |= uint64_t{keeps(first + i)} << i;
      }
      mask[first / 64] = word;
    }
  }

  std::vector<uint64_t> _kept;
  size_t _size = 0;
  size_t _first = 0;
  size_t _count = 0;
  bool _range = false;
};

}  // namespace irs::encoding
