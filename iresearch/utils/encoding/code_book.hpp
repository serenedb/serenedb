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

#include "iresearch/utils/encoding/bin_table.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/encoding/pivot_tree.hpp"

namespace irs::encoding {

inline constexpr size_t kCodeChunk = 1024;

class CodeBook {
 public:
  void SetFixed(size_t codes) noexcept;

  double SetBins(std::span<const uint32_t> counts);

  bool Binned() const noexcept { return _binned; }

  size_t Bins() const noexcept { return _bins; }

  uint16_t FirstCode(size_t bin) const noexcept { return _lows[bin]; }

  uint8_t BinOf(uint16_t code) const noexcept;

  void Open(PartCursor& in);

  void Write(Buffer& out) const;

  void Pack(std::span<const uint16_t> codes, Buffer& out) const;

  void Unpack(const byte_type* in, size_t count, uint16_t* out) const noexcept;

  struct Classes {
    static constexpr size_t kNone = ~size_t{0};

    size_t chunk = kNone;
    size_t rests = 0;
    alignas(64) std::array<uint8_t, kCodeChunk + 64> ids;
  };

  void Pick(const byte_type* in, size_t chunk, size_t chunk_size, size_t from,
            size_t count, Classes& classes, uint16_t* out) const noexcept;

 private:
  PivotTree _tree;
  PivotSides _sides{};
  BinTable<uint16_t> _table;
  SymbolDepths _depths{};
  std::array<uint16_t, kMostBins> _lows{};
  std::array<uint8_t, kMostBins> _widths{};
  size_t _bins = 1;
  unsigned _bits = 0;
  bool _binned = false;
};

}  // namespace irs::encoding
