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
#include <vector>

#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/piece_finder.hpp"
#include "iresearch/utils/encoding/pieces.hpp"

namespace irs::encoding {

struct LearnConfig {
  double share = 0.2;
  uint32_t least = 3;
};

class PairCounts {
 public:
  struct alignas(64) Line {
    std::array<uint16_t, 16> tags;
    std::array<uint16_t, 16> counts;
  };

  struct Place {
    Line* line;
    uint16_t tag;
  };

  void Clear(size_t pairs);

  IRS_FORCE_INLINE Place PlaceOf(uint32_t left, uint32_t right) noexcept {
    const uint64_t hash = (uint64_t{left} << 16 | right) * 0x9E3779B97F4A7C15;
    return {_lines.data() + (hash >> _shift),
            static_cast<uint16_t>(hash >> 24 | 1)};
  }

  static uint16_t* Add(const Place& place) noexcept;

 private:
  ScratchVector<Line> _lines;
  unsigned _shift = 0;
};

struct TextSample {
  std::span<const byte_type> Chunk(size_t at) const noexcept {
    const size_t begin = order[at] == 0 ? 0 : ends[order[at] - 1];
    return std::span{bytes}.subspan(begin, ends[order[at]] - begin);
  }

  Buffer bytes;
  std::vector<uint32_t> ends;
  std::vector<uint32_t> order;
};

class PieceLearner {
 public:
  static constexpr uint32_t kFresh = ~uint32_t{0};

  void Start(const TextSample& sample, size_t text_bytes);

  void Continue(const PieceList& known, const TextSample& sample,
                size_t text_bytes, const LearnConfig& config);

  const PieceList& Pieces() const noexcept { return _pieces; }

  uint32_t PlaceInKnown(uint32_t code) const noexcept {
    const uint32_t at = code - _single_count;
    return code >= _single_count && at < _places.size() ? _places[at] : kFresh;
  }

  void Parse(std::span<ParseRun> runs) const {
    _finder.Parse<4>(runs, _long_pieces);
  }

 private:
  class Pace;

  void AddSingles(const PieceList& known);
  void SizeFor(uint32_t pieces) noexcept;
  void ParseSample(size_t wanted);
  void Merge(size_t text, bool first);
  bool MergeSmaller(size_t text, uint32_t most);
  uint32_t FittingBits(size_t text);
  double MergeChunks(size_t chunks, Pace& pace);
  template<bool kFar>
  double MergeChunksOf(size_t chunks, Pace& pace);
  uint32_t Create(uint32_t left, uint32_t right);
  void DropLongPieces() noexcept;

  PieceFinder _finder;
  PieceList _pieces;
  const TextSample* _sample = nullptr;
  PairCounts _pairs;
  std::array<uint32_t, 256> _singles;
  std::vector<std::array<uint32_t, 2>> _parents;
  std::vector<uint32_t> _places;
  std::vector<ParseRun> _runs;
  ScratchVector<uint16_t> _codes;
  std::vector<uint32_t> _uses;
  std::vector<uint32_t> _uses_apart;
  std::vector<uint32_t> _parts;
  size_t _next = 0;
  uint32_t _single_count = 0;
  uint32_t _capacity = 0;
  uint32_t _limit = 0;
  bool _long_pieces = false;
};

}  // namespace irs::encoding
