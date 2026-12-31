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
  double share = 0.3;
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

class PieceLearner {
 public:
  void Start(std::span<const byte_type> text, const LearnConfig& config);

  void Continue(const PieceList& known, std::span<const byte_type> text,
                const LearnConfig& config);

  const PieceList& Pieces() const noexcept { return _pieces; }

  void Parse(std::span<ParseRun> runs) const {
    _finder.Parse<4>(runs, _long_pieces);
  }

 private:
  class Pace;

  struct Candidate {
    uint32_t count;
    uint32_t code;
  };

  struct TextSample {
    Buffer bytes;
    std::vector<uint32_t> ends;
    size_t size = 0;
  };

  void TakeSample(std::span<const byte_type> text, double share);
  void AddSingles(const PieceList& known);
  void SizeFor(uint32_t pieces) noexcept;
  size_t ParseSample(size_t wanted);
  void CountUses();
  void KeepUsed(uint32_t room);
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
  TextSample _sample;
  PairCounts _pairs;
  std::array<uint32_t, 256> _singles;
  std::vector<std::array<uint32_t, 2>> _parents;
  std::vector<ParseRun> _runs;
  ScratchVector<uint16_t> _codes;
  std::vector<uint32_t> _uses;
  std::vector<uint32_t> _uses_apart;
  std::vector<uint32_t> _parts;
  std::vector<Candidate> _candidates;
  size_t _next = 0;
  uint32_t _single_count = 0;
  uint32_t _capacity = 0;
  uint32_t _limit = 0;
  bool _long_pieces = false;
};

}  // namespace irs::encoding
