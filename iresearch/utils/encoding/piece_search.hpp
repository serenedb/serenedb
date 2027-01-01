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
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/encoding/code_set.hpp"
#include "iresearch/utils/encoding/piece_pool.hpp"
#include "iresearch/utils/encoding/piece_table.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {

class NeedleMarks {
 public:
  struct Mark {
    uint8_t ends;
    uint8_t rests;
    uint8_t finishes;
    uint8_t size;
  };

  static constexpr uint32_t kWithin = 1;

  NeedleMarks(std::string_view needle, const PoolView& pool);

  const std::string& Needle() const noexcept { return _text; }

  bool Exact() const noexcept { return _text.size() == _size; }

  Mark Of(uint32_t piece) const noexcept { return _of_pieces.data()[piece]; }

  bool Wanted(const Mark& mark) const noexcept {
    return ((mark.ends & _wanted.ends) | (mark.rests & _wanted.rests) |
            (mark.finishes & _wanted.finishes)) != 0;
  }

  uint32_t WantedEnds() const noexcept { return _wanted.ends; }

 private:
  static constexpr size_t kMost = 8;

  using Lanes = simd::U64x8;

  Mark Judge(const byte_type* piece, size_t size) const noexcept;

  std::string _text;
  size_t _size;
  uint64_t _needle = 0;
  Lanes _rests{};
  Lanes _starts{};
  Lanes _start_masks{};
  std::array<Lanes, kMost + 1> _rest_masks{};
  std::vector<Mark> _of_pieces;
  Mark _wanted{.ends = 0, .rests = 0, .finishes = kWithin, .size = 0};
};

class PieceSearch {
 public:
  using Mark = NeedleMarks::Mark;

  PieceSearch(std::shared_ptr<const NeedleMarks> needle,
              const PieceTable& table);

  bool Exact() const noexcept { return _needle->Exact(); }

  bool Nowhere() const noexcept { return _wanted.empty(); }

  bool Everywhere() const noexcept {
    return _wanted.size() > _marks.size() / 16;
  }

  void Find(const uint16_t* codes, size_t count,
            uint32_t* found) const noexcept {
    _set.Find(codes, count, found);
  }

  Mark MarkOf(uint16_t code) const noexcept { return _marks.data()[code]; }

  uint32_t WantedEnds() const noexcept { return _needle->WantedEnds(); }

 private:
  std::shared_ptr<const NeedleMarks> _needle;
  ScratchVector<Mark> _marks;
  std::vector<uint16_t> _wanted;
  CodeSet _set;
};

}  // namespace irs::encoding
