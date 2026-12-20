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

#include <absl/algorithm/container.h>

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/math_utils.hpp"

namespace irs::ordering {

class FrequentValues {
 public:
  template<typename ValueAt>
  bool Find(size_t n, ValueAt value_at) {
    const auto take = [&](size_t from, size_t to) {
      for (size_t i = from; i < to; ++i) {
        _sample[i] = value_at(math::SpreadPosition(i, n));
      }
    };
    take(0, kLooked);
    size_t equal = 0;
    for (size_t i = 1; i < kLooked; ++i) {
      for (size_t j = 0; j < kLooked; ++j) {
        equal += j < i && _sample[i] == _sample[j];
      }
    }
    if (equal == 0) {
      return false;
    }
    take(kLooked, kSampled);
    absl::c_sort(_sample);
    return Rank();
  }

  bool HasDominant() const { return 2 * _most > kSampled; }
  uint64_t Dominant() const { return _dominant; }

  uint32_t Levels() const { return _levels; }

  template<uint32_t Levels>
  size_t BucketOf(uint64_t value) const {
    size_t at = 0;
    for (size_t step = size_t{1} << (Levels - 1); step != 0; step /= 2) {
      at += _values[at + step - 1] < value ? step : 0;
    }
    return 2 * at + (_values[at] == value);
  }

  struct LevelsAxis : Axis<1u, 2u, 3u, 4u, 5u> {
    static constexpr uint32_t Of(uint32_t levels) noexcept { return levels; }
  };

 private:
  static constexpr size_t kLooked = 16;
  static constexpr size_t kSampled = 128;
  static constexpr size_t kMostRare = kSampled / 8;
  static constexpr size_t kMostValues =
    (size_t{1} << LevelsAxis::kKeys.back()) - 1;

  bool Rank() {
    size_t found = 0;
    size_t rare = 0;
    for (size_t i = 0; i < kSampled;) {
      size_t end = i + 1;
      while (end < kSampled && _sample[end] == _sample[i]) {
        ++end;
      }
      if (end - i > _most) {
        _most = end - i;
        _dominant = _sample[i];
      }
      if (end - i == 1) {
        ++rare;
      } else if (found < kMostValues) {
        _values[found++] = _sample[i];
      } else {
        rare = kSampled;
      }
      i = end;
    }
    if (HasDominant()) {
      return true;
    }
    if (found == 0 || rare > kMostRare) {
      return false;
    }
    _levels = static_cast<uint32_t>(std::bit_width(found));
    absl::c_fill(std::span{_values}.subspan(found), _values[found - 1]);
    return true;
  }

  std::array<uint64_t, kSampled> _sample;
  std::array<uint64_t, kMostValues + 1> _values;
  uint64_t _dominant = 0;
  size_t _most = 0;
  uint32_t _levels = 0;
};

}  // namespace irs::ordering
