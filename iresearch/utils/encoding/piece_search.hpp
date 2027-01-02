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
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/encoding/code_set.hpp"
#include "iresearch/utils/encoding/piece_pool.hpp"
#include "iresearch/utils/encoding/piece_table.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {

class NeedleMarks {
 public:
  struct Kind {
    uint64_t ends = 0;
    uint64_t rests = 0;
    uint64_t finishes = 0;

    bool operator==(const Kind&) const = default;

    template<typename H>
    friend H AbslHashValue(H state, const Kind& kind) {
      return H::combine(std::move(state), kind.ends, kind.rests, kind.finishes);
    }
  };

  struct Mark {
    uint16_t kind;
    uint8_t size;
    bool wanted;
  };

  static constexpr uint64_t kWithin = 1;
  static constexpr uint64_t kFromStart = 1;

  NeedleMarks(std::string_view needle, bool prefix, const PoolView& pool);

  bool IsFor(std::string_view needle, bool prefix) const noexcept {
    return _prefix == prefix && _text == needle;
  }

  bool Prefix() const noexcept { return _prefix; }

  bool Exact() const noexcept { return _text.size() == _size; }

  const Mark* Marks() const noexcept { return _marks.data(); }

  const Kind& KindOf(const Mark& mark) const noexcept {
    return _kinds.data()[mark.kind];
  }

  uint64_t WantedEnds() const noexcept { return _wanted.ends; }

  std::span<const uint32_t> WantedPieces() const noexcept {
    return _wanted_pieces;
  }

  bool Everywhere() const noexcept { return _everywhere; }

 private:
  static constexpr size_t kMost = 64;

  struct Touching {
    std::vector<uint32_t> pieces;
    size_t opening = 0;
    size_t closing = 0;
  };

  Kind Judge(const byte_type* piece, size_t size) const noexcept;
  void Want(const Touching& touching);

  std::string _text;
  bool _prefix;
  size_t _size;
  std::array<byte_type, kMost + kPieceReach> _needle{};
  std::vector<Kind> _kinds;
  ScratchVector<Mark> _marks;
  Kind _wanted{.finishes = kWithin};
  std::vector<uint32_t> _wanted_pieces;
  bool _everywhere = false;
};

class PieceSearch {
 public:
  using Mark = NeedleMarks::Mark;

  PieceSearch(std::shared_ptr<const NeedleMarks> needle,
              const PieceTable& table);

  bool Exact() const noexcept { return _needle->Exact(); }

  size_t Wanted() const noexcept { return _wanted; }

  bool Nowhere() const noexcept { return _wanted == 0; }

  bool Everywhere() const noexcept { return _wanted > _ids.size() / 16; }

  const CodeSet& Codes() const noexcept { return _set; }

  Mark MarkOf(uint16_t code) const noexcept {
    return _needle->Marks()[_ids.data()[code]];
  }

  const NeedleMarks& Needle() const noexcept { return *_needle; }

 private:
  std::shared_ptr<const NeedleMarks> _needle;
  std::span<const uint32_t> _ids;
  size_t _wanted = 0;
  CodeSet _set;
};

}  // namespace irs::encoding
