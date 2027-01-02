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
#include <string_view>
#include <vector>

#include "iresearch/utils/encoding/page_layout.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/encoding/piece_table.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {

class LoneTexts {
 public:
  static constexpr size_t kMost = 16;

  void Clear() noexcept;

  void Add(const byte_type* page, size_t texts, size_t at);

  TextWindow Window(size_t i) const noexcept {
    return TextWindow::Of(_texts[i].page, _texts[i].texts, _texts[i].at);
  }

  void Open(size_t i, const uint32_t* sizes, const CodeBook& book);

  void Find(const PieceTable& table, const PieceRows* rows,
            const byte_type* pool);

  std::string_view Read(size_t i);

 private:
  struct Text {
    const byte_type* page;
    uint32_t texts;
    uint32_t at;
    uint32_t size = 0;
    uint32_t parts_end = 0;
    uint32_t pieces_end = 0;
  };

  struct FoundPiece {
    const byte_type* bytes;
    uint32_t size;
  };

  struct Part {
    uint32_t first_code;
    uint32_t end_code;
    uint32_t skipped;
    uint32_t bytes;
    bool on;
    bool back;
  };

  template<typename Codes, typename BytesOfCode>
  void FindIn(Codes codes, const uint8_t* sizes, const BytesOfCode& bytes_of);

  std::vector<Text> _texts;
  std::vector<Part> _parts;
  ScratchVector<FoundPiece> _pieces;
  size_t _found = 0;
  ScratchVector<char> _flat;
};

}  // namespace irs::encoding
