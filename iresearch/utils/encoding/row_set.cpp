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

inline constexpr size_t kWindowBits = 56;

IRS_FORCE_INLINE inline uint64_t Window(const byte_type* in, size_t bit,
                                        size_t end) noexcept {
  const size_t bits = std::min(kWindowBits, end - bit);
  return ReadAs<uint64_t>(in + bit / 8) >> bit % 8 &
         ((uint64_t{1} << bits) - 1);
}

template<typename Visit>
IRS_FORCE_INLINE void VisitPlaces(const byte_type* in, const SetShape& shape,
                                  Visit&& visit) noexcept {
  const unsigned low_bits = shape.low_bits;
  const size_t places = shape.places;
  uint16_t lows[kBlockRows / 2 + 32];
  if (low_bits != 0) {
    duckdb::bitpacking::UnpackValues<uint16_t>(in, 0, lows, places, low_bits);
  } else {
    std::fill_n(lows, places, uint16_t{0});
  }
  const size_t first = places * low_bits;
  const size_t end = size_t{8} * shape.bytes;
  size_t index = 0;
  for (size_t bit = first; bit < end; bit += kWindowBits) {
    ForEachSetBit(Window(in, bit, end), [&](uint32_t at) IRS_FORCE_INLINE {
      visit((bit - first + at - index) << low_bits | lows[index]);
      ++index;
    });
  }
}

size_t ListMask(const uint64_t* mask, size_t words, uint16_t* rows) noexcept {
  size_t size = 0;
  for (size_t w = 0; w != words; ++w) {
    ForEachSetBit(mask[w], [&](uint32_t at) IRS_FORCE_INLINE {
      rows[size++] = static_cast<uint16_t>(w * 64 + at);
    });
  }
  return size;
}

constexpr size_t WordsOf(size_t rows) noexcept { return (rows + 63) / 64; }

void FillMask(size_t rows, uint64_t* mask) noexcept {
  const size_t words = WordsOf(rows);
  std::fill_n(mask, words, ~uint64_t{0});
  mask[words - 1] = TailMask(static_cast<uint32_t>(rows));
}

class SetBuilder {
 public:
  SetBuilder(std::span<const uint32_t> members, size_t rows)
    : _counts(BlocksOf(rows)),
      _before((_counts.size() + kMarkBlocks - 1) / kMarkBlocks),
      _offset(_before.size()) {
    for (const uint32_t row : members) {
      ++_counts[row / kBlockRows];
    }
    size_t before = 0;
    for (size_t block = 0; block != _counts.size(); ++block) {
      if (block % kMarkBlocks == 0) {
        _before[block / kMarkBlocks] = before;
        _offset[block / kMarkBlocks] = _bytes;
      }
      before += _counts[block];
      _bytes += ShapeOf(_counts[block], RowsOf(block, rows)).bytes;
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
      uint64_t mask[kMaskWords + 1] = {};
      for (size_t i = 0; i != count; ++i) {
        const size_t row = from[i] % kBlockRows;
        mask[row / 64] |= uint64_t{1} << row % 64;
      }
      from += count;
      if (shape.form == SetForm::Bitmap) {
        std::memcpy(to, mask, shape.bytes);
      } else if (shape.form == SetForm::Places) {
        WritePlaces(shape, size, mask, to);
      }
      to += shape.bytes;
    }
  }

 private:
  static void WritePlaces(const SetShape& shape, size_t rows, uint64_t* mask,
                          byte_type* to) noexcept {
    const size_t words = WordsOf(rows);
    if (shape.inverted) {
      uint64_t full[kMaskWords];
      FillMask(rows, full);
      for (size_t w = 0; w != words; ++w) {
        mask[w] ^= full[w];
      }
    }
    uint16_t places[kBlockRows];
    const size_t size = ListMask(mask, words, places);
    std::memset(to, 0, shape.bytes);
    const size_t highs = size * shape.low_bits;
    const auto set = [&](size_t bit) {
      to[bit / 8] = static_cast<byte_type>(to[bit / 8] | 1U << bit % 8);
    };
    for (size_t i = 0; i != size; ++i) {
      for (unsigned bit = 0; bit != shape.low_bits; ++bit) {
        if ((places[i] >> bit & 1) != 0) {
          set(i * shape.low_bits + bit);
        }
      }
      set(highs + i + (places[i] >> shape.low_bits));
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
    case SetForm::Places:
      if (shape.inverted) {
        FillMask(rows, mask);
      } else {
        std::fill_n(mask, WordsOf(rows), 0);
      }
      VisitPlaces(place.data, shape, [&](size_t row) IRS_FORCE_INLINE {
        mask[row / 64] ^= uint64_t{1} << row % 64;
      });
      break;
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
    size_t at = 0;
    VisitPlaces(place.data, shape, [&](size_t row) IRS_FORCE_INLINE {
      rows[at++] = static_cast<uint16_t>(row);
    });
    return at;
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
      size_t rank = 0;
      VisitPlaces(place.data, shape, [&](size_t member) IRS_FORCE_INLINE {
        rank += member < at ? 1 : 0;
      });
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
