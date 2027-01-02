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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"

namespace irs::encoding {

inline void FlipRows(const uint16_t* rows, size_t count, uint64_t filled,
                     uint64_t* mask) noexcept {
  size_t word = ~size_t{0};
  uint64_t bits = filled;
  for (size_t i = 0; i != count; ++i) {
    const size_t at = rows[i] / 64;
    bits = (at == word ? bits : filled) ^ uint64_t { 1 } << rows[i] % 64;
    mask[at] = bits;
    word = at;
  }
}

inline constexpr size_t kBlockRows = bitpack::kBlockValues;
inline constexpr size_t kMaskWords = kBlockRows / 64;
inline constexpr size_t kMarkBlocks = 8;
inline constexpr size_t kPlacePrice = 1;
inline constexpr size_t kListRoom = kBlockRows + kMaterializeRoom;

size_t ListMask(const uint64_t* mask, size_t words, uint16_t* rows) noexcept;

constexpr size_t BlocksOf(size_t rows) noexcept {
  return (rows + kBlockRows - 1) / kBlockRows;
}

constexpr size_t RowsOf(size_t block, size_t rows) noexcept {
  return std::min(kBlockRows, rows - block * kBlockRows);
}

enum class SetForm : uint8_t {
  None,
  All,
  Places,
  Bitmap,
};

struct SetShape {
  SetForm form = SetForm::None;
  bool inverted = false;
  uint8_t low_bits = 0;
  uint16_t places = 0;
  uint16_t bytes = 0;
};

constexpr SetShape ShapeFor(size_t count, size_t rows) noexcept {
  SetShape shape;
  if (count == 0 || count == rows) {
    shape.form = count == 0 ? SetForm::None : SetForm::All;
    return shape;
  }
  const size_t places = std::min(count, rows - count);
  size_t least = places + rows - 1;
  for (unsigned low = 1; (rows >> low) != 0; ++low) {
    const size_t bits = places * (low + 1) + ((rows - 1) >> low);
    if (bits < least) {
      least = bits;
      shape.low_bits = static_cast<uint8_t>(low);
    }
  }
  if (least + places * kPlacePrice < rows) {
    shape.form = SetForm::Places;
    shape.inverted = places != count;
    shape.places = static_cast<uint16_t>(places);
  } else {
    least = rows;
    shape.form = SetForm::Bitmap;
    shape.places = static_cast<uint16_t>(count);
  }
  shape.bytes = static_cast<uint16_t>((least + 7) / 8);
  return shape;
}

inline constexpr auto kFullShapes = [] {
  std::array<SetShape, kBlockRows + 1> shapes;
  for (size_t count = 0; count != shapes.size(); ++count) {
    shapes[count] = ShapeFor(count, kBlockRows);
  }
  return shapes;
}();

inline constexpr auto kFullBytes = [] {
  std::array<uint8_t, kBlockRows + 1> bytes;
  for (size_t count = 0; count != bytes.size(); ++count) {
    bytes[count] = static_cast<uint8_t>(kFullShapes[count].bytes);
  }
  return bytes;
}();
static_assert(kFullShapes[kBlockRows / 2].bytes <= 0xFF);

IRS_FORCE_INLINE inline SetShape ShapeOf(size_t count, size_t rows) noexcept {
  return rows == kBlockRows ? kFullShapes[count] : ShapeFor(count, rows);
}

class RowSet {
 public:
  struct Place {
    size_t before;
    size_t count;
    const byte_type* data;
  };

  void Open(PartCursor& in, size_t rows);

  size_t Rows() const noexcept { return _rows; }

  size_t Size() const noexcept { return _size; }

  Place Locate(size_t block) const noexcept;

  Place Next(size_t block, const Place& place) const noexcept {
    const auto shape = ShapeOf(place.count, RowsOf(block, _rows));
    return {place.before + place.count, _counts[block + 1],
            place.data + shape.bytes};
  }

  void Mask(size_t block, const Place& place, uint64_t* mask) const noexcept;

  size_t List(size_t block, const Place& place, uint16_t* rows) const noexcept;

  struct Window {
    uint64_t members;
    size_t before;
  };

  Window From(size_t block, const Place& place, size_t first,
              size_t count) const noexcept;

  size_t Rank(size_t row) const noexcept;

  bool Contains(size_t row) const noexcept;

 private:
  PackedLine _counts;
  PackedLine _marks_before;
  PackedLine _marks_offset;
  const byte_type* _data = nullptr;
  size_t _rows = 0;
  size_t _size = 0;
};

class RankedRows {
 public:
  RankedRows(const RowSet& set, size_t block,
             const RowSet::Place& place) noexcept {
    set.Mask(block, place, _mask.data());
    size_t before = 0;
    for (size_t word = 0; word != kMaskWords; ++word) {
      _before[word] = static_cast<uint16_t>(before);
      before += static_cast<size_t>(std::popcount(_mask[word]));
    }
  }

  bool Has(size_t at) const noexcept {
    return (_mask[at / 64] >> at % 64 & 1) != 0;
  }

  size_t Before(size_t at) const noexcept {
    const uint64_t below = (uint64_t{1} << at % 64) - 1;
    return _before[at / 64] +
           static_cast<size_t>(std::popcount(_mask[at / 64] & below));
  }

 private:
  std::array<uint64_t, kMaskWords> _mask{};
  std::array<uint16_t, kMaskWords> _before;
};

class RowSetWalk {
 public:
  void Open(PartCursor& in, size_t rows) { _set.Open(in, rows); }

  const RowSet* operator->() const noexcept { return &_set; }

  const RowSet::Place& At(size_t block) noexcept {
    if (block != _block) {
      _place =
        block == _block + 1 ? _set.Next(_block, _place) : _set.Locate(block);
      _block = block;
    }
    return _place;
  }

  template<typename F>
  void FindMembers(size_t block, std::span<const uint16_t> rows, F&& found) {
    const auto& place = At(block);
    if (place.count == 0 || rows.empty()) {
      return;
    }
    uint16_t first = rows[0];
    uint16_t last = rows[0];
    for (const uint16_t row : rows) {
      first = std::min(first, row);
      last = std::max(last, row);
    }
    if (last - first < 64) {
      const auto [members, before] =
        _set.From(block, place, first, last - first + size_t{1});
      for (size_t i = 0; members != 0 && i != rows.size(); ++i) {
        const uint64_t member = uint64_t{1} << (rows[i] - first);
        if ((members & member) != 0) {
          found(i, before + static_cast<size_t>(
                              std::popcount(members & (member - 1))));
        }
      }
      return;
    }
    constexpr size_t kMostApart = 4;
    if (rows.size() <= kMostApart) {
      for (size_t i = 0; i != rows.size(); ++i) {
        const auto [member, before] = _set.From(block, place, rows[i], 1);
        if (member != 0) {
          found(i, before);
        }
      }
      return;
    }
    const RankedRows ranked{_set, block, place};
    for (size_t i = 0; i != rows.size(); ++i) {
      if (ranked.Has(rows[i])) {
        found(i, ranked.Before(rows[i]));
      }
    }
  }

 private:
  static constexpr size_t kNowhere = ~size_t{0} - 1;

  RowSet _set;
  RowSet::Place _place{};
  size_t _block = kNowhere;
};

size_t RowSetBytes(std::span<const uint32_t> members, size_t rows);

void WriteRowSet(std::span<const uint32_t> members, size_t rows, Buffer& out);

}  // namespace irs::encoding
