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
#include <string_view>

#include "iresearch/utils/encoding/beginnings.hpp"
#include "iresearch/utils/encoding/code_book.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/piece_search.hpp"
#include "iresearch/utils/encoding/piece_table.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {

inline constexpr size_t kPageTexts = 128;

struct PagePart {
  uint32_t bytes;
  uint32_t pieces;
};

struct TextPage {
  std::span<const uint32_t> parents;
  std::span<const SharedRun> runs;
  std::span<const PagePart> parts;
  std::span<const uint16_t> codes;
};

void WriteTextPage(const TextPage& page, const CodeBook& codes, Buffer& out);

class PageReader {
 public:
  void Read(const byte_type* page, std::span<const uint32_t> sizes,
            const PieceTable& table, char* out, uint32_t* ends);

  std::string_view ReadOne(const byte_type* page,
                           std::span<const uint32_t> sizes, size_t at,
                           const PieceTable& table);

  bool MayContain(const byte_type* page, std::span<const uint32_t> sizes,
                  const PieceTable& table, const PieceSearch& search);

 private:
  void Open(const byte_type* page, std::span<const uint32_t> sizes) noexcept;

  void ReadPieces(const PieceTable& table, char* out);

  std::array<uint32_t, 2 * kPageTexts + 1> _ends;
  std::array<uint8_t, 2 * kPageTexts + 64> _ids;
  std::array<uint8_t, kPageTexts + 64> _run_ends;
  std::array<uint32_t, kPageTexts + 1> _node_sizes;
  size_t _nodes = 0;
  size_t _runs = 0;
  size_t _pieces = 0;
  const byte_type* _data = nullptr;
  ScratchVector<uint16_t> _codes;
  ScratchVector<char> _flat;
  ScratchVector<char> _beginnings;
};

}  // namespace irs::encoding
