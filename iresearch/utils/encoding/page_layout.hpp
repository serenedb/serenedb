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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/code_book.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"

namespace irs::encoding {

inline constexpr size_t kPageTexts = 128;
inline constexpr size_t kPageHeadBytes = 4;
inline constexpr unsigned kRunEndBits = 7;
inline constexpr size_t kMostListedRuns = kPageTexts / kRunEndBits;
inline constexpr size_t kAnchorParts = 32;

constexpr size_t AnchorsOf(size_t parts) noexcept {
  return (parts + kAnchorParts - 1) / kAnchorParts;
}

constexpr size_t CodeChunksOf(size_t codes) noexcept {
  return (codes + kCodeChunk - 1) / kCodeChunk;
}

constexpr size_t ChunkEndBytes(size_t codes) noexcept {
  return codes < size_t{1} << 22 ? 3 : 4;
}

struct PageHead {
  static PageHead Of(const byte_type* page) noexcept {
    return {page[0], size_t{page[1]} + 1, page[2], page[3]};
  }

  unsigned IdBits() const noexcept {
    return static_cast<unsigned>(std::bit_width(nodes));
  }

  bool RunsMarked() const noexcept { return runs - 1 > kMostListedRuns; }

  size_t nodes;
  size_t runs;
  unsigned node_bits;
  unsigned anchor_bits;
};

struct PageLayout {
  PageLayout(const PageHead& head, size_t texts) noexcept
    : run_nodes{head.RunsMarked() ? kPageTexts : (head.runs - 1) * kRunEndBits},
      parents{run_nodes + head.runs * head.IdBits()},
      node_bytes{parents + head.nodes * head.IdBits()},
      anchors{node_bytes + head.nodes * head.node_bits},
      codes{(anchors + AnchorsOf(head.nodes + texts) * head.anchor_bits + 7) /
            8} {}

  size_t run_nodes;
  size_t parents;
  size_t node_bytes;
  size_t anchors;
  size_t codes;
};

class PageCodes {
 public:
  PageCodes(const byte_type* page, size_t texts) noexcept
    : _head{PageHead::Of(page)},
      _layout{_head, texts},
      _in{page + kPageHeadBytes},
      _count{CodesBefore(_head.nodes + texts)},
      _ends{_in + _layout.codes},
      _end_bytes{ChunkEndBytes(_count)},
      _data{_ends +
            (std::max<size_t>(1, CodeChunksOf(_count)) - 1) * _end_bytes} {}

  const PageHead& Head() const noexcept { return _head; }

  size_t Count() const noexcept { return _count; }

  size_t CodesBefore(size_t parts) const noexcept {
    if (_head.anchor_bits == 0) {
      return 0;
    }
    const size_t anchor = std::max<size_t>(AnchorsOf(parts), 1) - 1;
    const size_t codes = BitsAt(
      _in, _layout.anchors + anchor * _head.anchor_bits, _head.anchor_bits);
    return parts == 0 ? 0 : codes;
  }

  uint64_t NodeSizes() const noexcept;

  size_t CodesIn(size_t chunk) const noexcept {
    return std::min(kCodeChunk, _count - chunk * kCodeChunk);
  }

  const byte_type* operator[](size_t chunk) const noexcept {
    return chunk == 0
             ? _data
             : _data + (ReadAs<uint32_t>(_ends + (chunk - 1) * _end_bytes) &
                        ~uint32_t{0} >> (32 - 8 * _end_bytes));
  }

 private:
  PageHead _head;
  PageLayout _layout;
  const byte_type* _in;
  size_t _count;
  const byte_type* _ends;
  size_t _end_bytes;
  const byte_type* _data;
};

struct TextWindow {
  static TextWindow Of(const byte_type* page, size_t texts,
                       size_t text) noexcept {
    const size_t nodes = PageHead::Of(page).nodes;
    const size_t group = (nodes + text) / kAnchorParts * kAnchorParts;
    const size_t first = std::max(group, nodes) - nodes;
    return {first, std::min(group + kAnchorParts - nodes, texts) - first};
  }

  size_t first;
  size_t count;
};

class RunEnds {
 public:
  explicit RunEnds(const byte_type* page) noexcept;

  uint64_t Word(size_t word) const noexcept { return _words[word]; }

  size_t RunOf(size_t text) const noexcept {
    SDB_ASSERT(text < kPageTexts);
    const uint64_t until = ~uint64_t{0} >> (63 - text % 64);
    const bool far = text >= 64;
    return static_cast<size_t>(
             std::popcount(_words[0] & (far ? ~uint64_t{0} : until))) +
           static_cast<size_t>(std::popcount(_words[1] & (far ? until : 0)));
  }

  uint32_t After(size_t text) const noexcept {
    SDB_ASSERT(text < kPageTexts);
    const unsigned shift = text % 64;
    const uint64_t near = text < 64 ? _words[0] : _words[1];
    const uint64_t far = text < 64 ? _words[1] : 0;
    return static_cast<uint32_t>(near >> shift | far << 1 << (63 - shift)) &
           ~1U;
  }

 private:
  std::array<uint64_t, kPageTexts / 64> _words;
};

struct PageParts {
  void Open(const byte_type* page, std::span<const uint32_t> sizes) noexcept;

  void OpenNodes(const byte_type* page, size_t texts) noexcept;

  size_t ParentOf(size_t node) const noexcept { return ids[runs + node]; }

  size_t nodes = 0;
  size_t runs = 0;
  size_t count = 0;
  std::array<uint32_t, 2 * kPageTexts + 1> ends;
  std::array<uint8_t, 2 * kPageTexts + 64> ids;
  std::array<uint8_t, kPageTexts + 64> node_of;
  std::array<uint32_t, kPageTexts + 1> node_sizes;
};

}  // namespace irs::encoding
