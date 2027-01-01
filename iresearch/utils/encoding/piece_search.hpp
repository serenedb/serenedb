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
#include <string_view>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/encoding/piece_table.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {

class PieceSearch {
 public:
  PieceSearch(std::string_view needle, const PieceTable& table);

  bool MayContain(const uint16_t* codes, size_t shared,
                  size_t count) const noexcept;

 private:
  static constexpr size_t kMost = 8;

  using Lanes = simd::U64x8;
  using Mark = uint16_t;

  template<size_t kStride>
  Mark MarkOf(const byte_type* piece, size_t size) const noexcept;
  bool Follow(const uint16_t* codes, size_t at, size_t count, size_t shared,
              uint32_t states, uint32_t& open) const noexcept;

  size_t _size;
  uint64_t _needle = 0;
  Lanes _rests{};
  Lanes _starts{};
  Lanes _start_masks{};
  std::array<Lanes, kMost + 1> _rest_masks{};
  const byte_type* _rows;
  size_t _stride;
  ScratchVector<Mark> _marks;
};

}  // namespace irs::encoding
