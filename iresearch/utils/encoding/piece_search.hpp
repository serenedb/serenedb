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
    uint16_t size;
  };

  static constexpr uint64_t kWithin = 1;
  static constexpr uint64_t kFromStart = 1;

  NeedleMarks(std::string_view needle, bool prefix, const PoolView& pool);

  bool IsFor(std::string_view needle, bool prefix) const noexcept {
    return _prefix == prefix && _text == needle;
  }

  bool Prefix() const noexcept { return _prefix; }

  bool Exact() const noexcept { return _text.size() == _size; }

  Mark Of(uint32_t piece) const noexcept { return _of_pieces.data()[piece]; }

  const Kind& KindOf(const Mark& mark) const noexcept {
    return _kinds.data()[mark.kind];
  }

  bool Wanted(const Mark& mark) const noexcept {
    const auto& kind = KindOf(mark);
    return ((kind.ends & _wanted.ends) | (kind.rests & _wanted.rests) |
            (kind.finishes & _wanted.finishes)) != 0;
  }

  uint64_t WantedEnds() const noexcept { return _wanted.ends; }

  bool Everywhere() const noexcept { return _everywhere; }

 private:
  static constexpr size_t kMost = 64;

  Kind Judge(const byte_type* piece, size_t size) const noexcept;

  std::string _text;
  bool _prefix;
  size_t _size;
  std::array<byte_type, kMost + kPieceReach> _needle{};
  std::vector<Kind> _kinds{Kind{}};
  std::vector<Mark> _of_pieces;
  Kind _wanted{.finishes = kWithin};
  bool _everywhere = false;
};

class PieceSearch {
 public:
  using Mark = NeedleMarks::Mark;

  PieceSearch(std::shared_ptr<const NeedleMarks> needle,
              const PieceTable& table);

  bool Exact() const noexcept { return _needle->Exact(); }

  size_t Wanted() const noexcept { return _wanted.size(); }

  bool Nowhere() const noexcept { return _wanted.empty(); }

  bool Everywhere() const noexcept {
    return _wanted.size() > _marks.size() / 16;
  }

  const CodeSet& Codes() const noexcept { return _set; }

  Mark MarkOf(uint16_t code) const noexcept { return _marks.data()[code]; }

  const NeedleMarks& Needle() const noexcept { return *_needle; }

 private:
  std::shared_ptr<const NeedleMarks> _needle;
  ScratchVector<Mark> _marks;
  std::vector<uint16_t> _wanted;
  CodeSet _set;
};

}  // namespace irs::encoding
