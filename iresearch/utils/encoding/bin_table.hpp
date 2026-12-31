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

#include "iresearch/utils/encoding/pivot_tree.hpp"

namespace irs::encoding {

inline constexpr size_t kMostBins = kMostSymbols;

template<typename U>
class BinTable {
 public:
  void Set(std::span<const U> lows, std::span<const uint8_t> widths) noexcept;

  size_t Bins() const noexcept { return _bins; }

  void Rebase(U base) noexcept;

  void Join(const byte_type* in, size_t bit, size_t count, const uint8_t* ids,
            U* out) const noexcept;

  size_t BitsBefore(const uint8_t* ids, size_t count) const noexcept;

  U Value(const byte_type* in, size_t bit, uint8_t id) const noexcept;

 private:
  alignas(64) std::array<U, kMostBins> _based{};
  alignas(64) std::array<uint64_t, kMostBins> _masks{};
  alignas(64) std::array<uint8_t, kMostBins> _widths{};
  std::array<U, kMostBins> _lows{};
  size_t _bins = 0;
  unsigned _widest = 0;
};

}  // namespace irs::encoding
