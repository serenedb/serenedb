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
#include <array>
#include <cstddef>
#include <cstdint>

#include "iresearch/utils/shared.hpp"

namespace irs::string_distance {

template<typename Unit, typename Value>
class UnitTable {
 public:
  static constexpr size_t Values(size_t units) noexcept {
    return kPages == 0 ? kPageUnits
                       : (std::min(units, kPages) + 2) * kPageUnits;
  }

  explicit UnitTable(Value* values) noexcept : _values{values} {
    std::fill_n(_values, (kPages == 0 ? 1 : 2) * kPageUnits, Value{});
  }

  IRS_FORCE_INLINE Value& operator[](Unit unit) noexcept {
    if constexpr (kPages == 0) {
      return _values[unit];
    } else {
      uint16_t& page = _pages[unit / kPageUnits];
      _used += page == 0;
      page = page == 0 ? static_cast<uint16_t>(_used) : page;
      std::fill_n(_values + (_used + 1) * kPageUnits, kPageUnits, Value{});
      return _values[size_t{page} * kPageUnits + unit % kPageUnits];
    }
  }

  IRS_FORCE_INLINE Value& Find(Unit unit) const noexcept {
    if constexpr (kPages == 0) {
      return _values[unit];
    } else {
      return _values[size_t{_pages[unit / kPageUnits]} * kPageUnits +
                     unit % kPageUnits];
    }
  }

 private:
  static constexpr size_t kPageUnits =
    sizeof(Unit) == sizeof(char16_t) ? 32 : 256;
  static constexpr size_t kPages =
    sizeof(Unit) == 1
      ? 0
      : (sizeof(Unit) == sizeof(char16_t) ? 0x10000 : 0x110000) / kPageUnits;

  Value* _values;
  size_t _used = 0;
  std::array<uint16_t, kPages> _pages{};
};

}  // namespace irs::string_distance
