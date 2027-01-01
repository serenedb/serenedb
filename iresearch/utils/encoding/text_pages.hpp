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

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

#include "iresearch/utils/encoding/beginnings.hpp"
#include "iresearch/utils/encoding/code_book.hpp"
#include "iresearch/utils/encoding/page_layout.hpp"
#include "iresearch/utils/encoding/piece_table.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {

inline constexpr size_t kReadRoom = 128;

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

  std::string_view ReadOne(const byte_type* page, size_t texts, size_t at,
                           const TextWindow& window, const uint32_t* sizes,
                           const PieceTable& table);

 private:
  void ReadPieces(const PageCodes& codes, const PieceTable& table, char* out);

  ScratchVector<uint16_t> _codes;
  ScratchVector<char> _flat;
  ScratchVector<char> _beginnings;
};

}  // namespace irs::encoding
