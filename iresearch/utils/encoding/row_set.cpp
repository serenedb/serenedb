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

#include "iresearch/utils/encoding/row_set.hpp"

#include <vector>

#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compression/bitpacking.hpp"

namespace irs::encoding {
namespace {

size_t ListPlaces(const byte_type* in, const SetShape& shape,
                  uint16_t* IRS_RESTRICT rows) noexcept {
  const unsigned low_bits = shape.low_bits;
  const size_t places = shape.places;
  const size_t first = places * low_bits;
  const size_t end = size_t{8} * shape.bytes;
  auto* to = rows;
  for (size_t bit = first; bit < end; bit += 64) {
    const auto bits = static_cast<unsigned>(std::min<size_t>(64, end - bit));
    to = MaterializeBits<uint16_t>(static_cast<uint16_t>(bit - first),
                                   BitsAt(in, bit, bits), to);
  }
  uint16_t lows[kBlockRows / 2 + 32];
  UnpackFrom(in, 0, low_bits, places, lows);
  for (size_t i = 0; i != places; ++i) {
    rows[i] = static_cast<uint16_t>((rows[i] - i) << low_bits | lows[i]);
  }
  return places;
}

size_t ListMask(const uint64_t* mask, size_t words, uint16_t* rows) noexcept {
  return static_cast<size_t>(MaterializeWords<uint16_t>(0, mask, words, rows) -
                             rows);
}

constexpr size_t WordsOf(size_t rows) noexcept { return (rows + 63) / 64; }

void FillMask(size_t rows, uint64_t* mask) noexcept {
  const size_t words = WordsOf(rows);
  std::fill_n(mask, words, ~uint64_t{0});
  mask[words - 1] = TailMask(static_cast<uint32_t>(rows));
}

void MaskOf(std::span<const uint16_t> places, uint64_t* mask) noexcept {
  size_t at = 0;
  for (size_t w = 0; w != kMaskWords; ++w) {
    uint64_t word = 0;
    for (const size_t end = w * 64 + 64; at != places.size() && places[at] < end;
         ++at) {
      word |= uint64_t{1} << places[at] % 64;
    }
    mask[w] = word;
  }
}

class SetBuilder {
 public:
  SetBuilder(std::span<const uint32_t> members, size_t rows)
    : _counts(BlocksOf(rows)),
      _before((_counts.size() + kMarkBlocks - 1) / kMarkBlocks),
      _offset(_before.size()) {
    size_t before = 0;
    for (size_t block = 0; block != _counts.size(); ++block) {
      if (block % kMarkBlocks == 0) {
        _before[block / kMarkBlocks] = before;
        _offset[block / kMarkBlocks] = _bytes;
      }
      const size_t from = before;
      for (const size_t end = (block + 1) * kBlockRows;
           before != members.size() && members[before] < end;) {
        ++before;
      }
      _counts[block] = before - from;
      _bytes += ShapeOf(before - from, RowsOf(block, rows)).bytes;
    }
  }

  size_t Bytes() const noexcept {
    return PackedLineBytes(_counts) + PackedLineBytes(_before) +
           PackedLineBytes(_offset) + _bytes;
  }

  void Write(std::span<const uint32_t> members, size_t rows, Buffer& out) {
    WritePackedLine(_counts, out);
    WritePackedLine(_before, out);
    WritePackedLine(_offset, out);
    auto* to = Grow(out, _bytes);
    const uint32_t* from = members.data();
    for (size_t block = 0; block != _counts.size(); ++block) {
      const size_t size = RowsOf(block, rows);
      const size_t count = _counts[block];
      const auto shape = ShapeOf(count, size);
      if (shape.bytes != 0) {
        uint16_t places[kListRoom];
        for (size_t i = 0; i != count; ++i) {
          places[i] = static_cast<uint16_t>(from[i] % kBlockRows);
        }
        uint64_t mask[kMaskWords];
        if (shape.form == SetForm::Bitmap || shape.inverted) {
          MaskOf({places, count}, mask);
        }
        if (shape.form == SetForm::Bitmap) {
          std::memcpy(to, mask, shape.bytes);
        } else {
          if (shape.inverted) {
            uint64_t full[kMaskWords];
            FillMask(size, full);
            for (size_t w = 0; w != WordsOf(size); ++w) {
              mask[w] ^= full[w];
            }
            ListMask(mask, WordsOf(size), places);
          }
          WritePlaces(shape, places, to);
        }
      }
      from += count;
      to += shape.bytes;
    }
  }

 private:
  static void WritePlaces(const SetShape& shape, const uint16_t* places,
                          byte_type* to) noexcept {
    constexpr size_t kGroup = 32;
    constexpr size_t kMostPlaces = kBlockRows / 2 + kGroup;
    const size_t size = shape.places;
    const unsigned low_bits = shape.low_bits;
    std::array<uint16_t, kMostPlaces> lows{};
    for (size_t i = 0; i != size; ++i) {
      lows[i] = static_cast<uint16_t>(places[i] & ((1U << low_bits) - 1));
    }
    std::array<byte_type, sizeof(lows)> packed;
    duckdb::bitpacking::Pack<uint16_t>(lows.data(), packed.data(), low_bits,
                                       (size + kGroup - 1) / kGroup * kGroup);
    std::memset(to, 0, shape.bytes);
    std::memcpy(to, packed.data(), (size * low_bits + 7) / 8);
    const size_t highs = size * low_bits;
    for (size_t i = 0; i != size; ++i) {
      const size_t bit = highs + i + (places[i] >> low_bits);
      to[bit / 8] = static_cast<byte_type>(to[bit / 8] | 1U << bit % 8);
    }
  }

  std::vector<uint64_t> _counts;
  std::vector<uint64_t> _before;
  std::vector<uint64_t> _offset;
  size_t _bytes = 0;
};

}  // namespace

void RowSet::Open(PartCursor& in, size_t rows) {
  const size_t blocks = BlocksOf(rows);
  const size_t marks = (blocks + kMarkBlocks - 1) / kMarkBlocks;
  _rows = rows;
  _size = 0;
  _counts.Open(in, blocks);
  _marks_before.Open(in, marks);
  _marks_offset.Open(in, marks);
  if (blocks == 0) {
    return;
  }
  size_t bytes = _marks_offset[marks - 1];
  CheckPart(bytes <= in.Remaining());
  _size = _marks_before[marks - 1];
  for (size_t block = (marks - 1) * kMarkBlocks; block != blocks; ++block) {
    const size_t size = RowsOf(block, rows);
    const size_t count = _counts[block];
    CheckPart(count <= size);
    _size += count;
    bytes += ShapeOf(count, size).bytes;
  }
  CheckPart(_size <= rows);
  _data = in.Take(bytes);
}

RowSet::Place RowSet::Locate(size_t block) const noexcept {
  const size_t mark = block / kMarkBlocks;
  size_t before = _marks_before[mark];
  size_t offset = _marks_offset[mark];
  for (size_t b = mark * kMarkBlocks; b != block; ++b) {
    const size_t count = _counts[b];
    before += count;
    offset += kFullShapes[count].bytes;
  }
  return {before, _counts[block], _data + offset};
}

void RowSet::Mask(size_t block, const Place& place,
                  uint64_t* mask) const noexcept {
  const size_t rows = RowsOf(block, _rows);
  const auto shape = ShapeOf(place.count, rows);
  switch (shape.form) {
    case SetForm::None:
      std::fill_n(mask, WordsOf(rows), 0);
      break;
    case SetForm::All:
      FillMask(rows, mask);
      break;
    case SetForm::Bitmap:
      mask[WordsOf(rows) - 1] = 0;
      std::memcpy(mask, place.data, shape.bytes);
      break;
    case SetForm::Places: {
      if (shape.inverted) {
        FillMask(rows, mask);
      } else {
        std::fill_n(mask, WordsOf(rows), 0);
      }
      uint16_t places[kListRoom];
      const size_t size = ListPlaces(place.data, shape, places);
      auto* const bytes = reinterpret_cast<byte_type*>(mask);
      for (size_t i = 0; i != size; ++i) {
        const size_t row = places[i];
        bytes[row / 8] = static_cast<byte_type>(bytes[row / 8] ^ 1U << row % 8);
      }
      break;
    }
  }
}

size_t RowSet::List(size_t block, const Place& place,
                    uint16_t* rows) const noexcept {
  if (place.count == 0) {
    return 0;
  }
  const size_t size = RowsOf(block, _rows);
  const auto shape = ShapeOf(place.count, size);
  if (shape.form == SetForm::Places && !shape.inverted) {
    return ListPlaces(place.data, shape, rows);
  }
  uint64_t mask[kMaskWords];
  Mask(block, place, mask);
  return ListMask(mask, WordsOf(size), rows);
}

size_t RowSet::Rank(size_t row) const noexcept {
  const size_t block = row / kBlockRows;
  if (block == BlocksOf(_rows)) {
    return _size;
  }
  const auto place = Locate(block);
  const size_t at = row % kBlockRows;
  const auto shape = ShapeOf(place.count, RowsOf(block, _rows));
  switch (shape.form) {
    case SetForm::None:
      return place.before;
    case SetForm::All:
      return place.before + at;
    case SetForm::Bitmap: {
      uint64_t mask[kMaskWords + 1] = {};
      std::memcpy(mask, place.data, shape.bytes);
      size_t rank = 0;
      for (size_t w = 0; w != at / 64; ++w) {
        rank += static_cast<size_t>(std::popcount(mask[w]));
      }
      const uint64_t below = (uint64_t{1} << at % 64) - 1;
      return place.before + rank +
             static_cast<size_t>(std::popcount(mask[at / 64] & below));
    }
    case SetForm::Places: {
      uint16_t places[kListRoom];
      const size_t size = ListPlaces(place.data, shape, places);
      size_t rank = 0;
      for (size_t i = 0; i != size; ++i) {
        rank += places[i] < at ? 1 : 0;
      }
      return place.before + (shape.inverted ? at - rank : rank);
    }
  }
}

bool RowSet::Contains(size_t row) const noexcept {
  const size_t block = row / kBlockRows;
  const auto place = Locate(block);
  uint64_t mask[kMaskWords];
  Mask(block, place, mask);
  return (mask[row % kBlockRows / 64] >> row % 64 & 1) != 0;
}

size_t RowSetBytes(std::span<const uint32_t> members, size_t rows) {
  return SetBuilder{members, rows}.Bytes();
}

void WriteRowSet(std::span<const uint32_t> members, size_t rows, Buffer& out) {
  SetBuilder{members, rows}.Write(members, rows, out);
}

}  // namespace irs::encoding
