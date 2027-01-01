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
#include <optional>
#include <span>

#include "iresearch/utils/encoding/page_layout.hpp"
#include "iresearch/utils/encoding/piece_search.hpp"
#include "iresearch/utils/encoding/piece_table.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {

class PageSearch {
 public:
  using Mask = std::array<uint64_t, kPageTexts / 64>;

  enum class Look : uint8_t {
    Nowhere,
    Somewhere,
    Everywhere,
  };

  Look LookAt(const byte_type* page, size_t texts, const PieceTable& table,
              const PieceSearch& search);

  bool Judge(std::span<const uint32_t> sizes, Mask& found);

  bool Holds(const byte_type* page, size_t texts, const PieceTable& table,
             const CodeSet& set);

 private:
  struct Part {
    size_t part;
    size_t code;
  };

  struct Judged {
    size_t end;
    uint64_t open;
    bool found;
  };

  struct Page {
    const byte_type* bytes;
    PageCodes stored;
    const PieceSearch& search;
    const uint16_t* codes;
    size_t count;
    size_t of_nodes;

    NeedleMarks::Mark MarkAt(size_t code) const noexcept {
      return search.MarkOf(codes[code]);
    }

    const NeedleMarks::Kind& KindAt(size_t code) const noexcept {
      return search.Needle().KindOf(MarkAt(code));
    }
  };

  const uint16_t* Unpack(const byte_type* page, const PageCodes& stored,
                         const PieceTable& table);
  void Mark(const CodeSet& set, const uint16_t* codes, size_t count) noexcept;
  size_t NextThatMatters(size_t from) noexcept;
  bool Matters(const Page& page, size_t at) noexcept;
  bool Goes(const Page& page, size_t at, uint64_t open,
            bool from_start) noexcept;
  uint64_t OpenInNodes(const Page& page) noexcept;
  uint64_t NodeSizes(const Page& page) noexcept;
  Part PartOf(const Page& page, const Part& from, size_t code) const noexcept;
  size_t FirstCode(const Page& page, size_t part) const noexcept;
  Judged JudgePart(const Page& page, const Part& part,
                   uint64_t open) const noexcept;
  Judged JudgeNode(const Page& page, const Part& node);
  uint64_t OpenBefore(const Page& page, const Part& part, size_t parent);
  void PassOn(Mask& found) noexcept;

  std::optional<Page> _page;
  size_t _words = 0;
  Mask _holding;
  Mask _judged;
  std::array<uint64_t, kPageTexts> _open;
  std::optional<uint64_t> _ends_in_nodes;
  std::optional<uint64_t> _node_sizes;
  uint64_t _passing = 0;
  PageParts _parts;
  const byte_type* _unpacked = nullptr;
  ScratchVector<uint16_t> _codes;
  ScratchVector<uint32_t> _wanted;
};

}  // namespace irs::encoding
