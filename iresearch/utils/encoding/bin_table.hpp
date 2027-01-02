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

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/encoding/pivot_tree.hpp"

namespace irs::encoding {

inline constexpr size_t kMostBins = kMostSymbols;

template<typename U>
class BinTable {
 public:
  void Set(std::span<const U> lows, std::span<const uint8_t> widths) noexcept;

  U Low(size_t bin) const noexcept { return _lows[bin]; }

  void Pack(const U* values, const uint8_t* ids, size_t count, byte_type* out,
            size_t bit) const noexcept;

  void Unpack(const byte_type* in, size_t bit, size_t count, size_t wanted,
              uint8_t* ids, U* out) const noexcept;

  bool ReadsAtOnce() const noexcept;

  template<typename To>
  void Read(const byte_type* in, size_t bit, size_t rows, uint8_t* ids, To base,
            To* out) const noexcept;

  template<typename To>
  void ReadRoomy(const byte_type* in, size_t bit, size_t rows, size_t wanted,
                 uint8_t* ids, To base, To* out) const noexcept;

 private:
  alignas(64) std::array<U, kMostBins> _lows{};
  std::array<uint8_t, kMostBins> _widths{};
  unsigned _widest = 0;
};

}  // namespace irs::encoding
