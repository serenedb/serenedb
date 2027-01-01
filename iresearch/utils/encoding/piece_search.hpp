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
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/encoding/piece_pool.hpp"
#include "iresearch/utils/encoding/piece_table.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {

class PieceSearch {
 public:
  PieceSearch(std::string_view needle, const PoolView& pool);

  const std::string& Needle() const noexcept { return _text; }

  void Use(const PieceTable& table);

  struct Codes {
    const uint16_t* data;
    size_t shared;
    size_t count;
  };

  enum class Found : uint8_t {
    Nowhere,
    Inside,
    AtStart,
  };

  static constexpr uint32_t kAnyStart = 1;

  Found Next(const Codes& codes, size_t& at, uint32_t& open) const noexcept;

 private:
  static constexpr size_t kMost = 8;

  using Lanes = simd::U64x8;
  using Mark = uint16_t;

  Mark MarkOf(const byte_type* piece, size_t size) const noexcept;
  bool Follow(const Codes& codes, size_t at, uint32_t states,
              uint32_t& open) const noexcept;

  std::string _text;
  size_t _size;
  uint64_t _needle = 0;
  Lanes _rests{};
  Lanes _starts{};
  Lanes _start_masks{};
  std::array<Lanes, kMost + 1> _rest_masks{};
  std::vector<Mark> _of_pieces;
  const byte_type* _rows = nullptr;
  size_t _stride = 0;
  ScratchVector<Mark> _marks;
};

}  // namespace irs::encoding
