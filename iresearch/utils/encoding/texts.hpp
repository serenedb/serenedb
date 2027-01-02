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
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/utils/encoding/code_set.hpp"
#include "iresearch/utils/encoding/lone_texts.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/page_search.hpp"
#include "iresearch/utils/encoding/piece_pool.hpp"
#include "iresearch/utils/encoding/piece_search.hpp"
#include "iresearch/utils/encoding/piece_table.hpp"
#include "iresearch/utils/encoding/text_fields.hpp"
#include "iresearch/utils/encoding/text_pages.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {

enum class TextForm : uint8_t {
  Raw,
  Pieces,
  Fields,
};

constexpr size_t PagesOf(size_t texts) noexcept {
  return (texts + kPageTexts - 1) / kPageTexts;
}

class Texts {
 public:
  Texts();
  Texts(Texts&&) noexcept;
  ~Texts();

  void OpenSizes(PartCursor& in, size_t texts);

  void OpenTexts(PartCursor& in, const PoolView& pool,
                 PieceTables* tables = nullptr);

  size_t Size() const noexcept { return _size; }

  size_t Pages() const noexcept { return PagesOf(_size); }

  size_t TextsIn(size_t page) const noexcept {
    return std::min(kPageTexts, _size - page * kPageTexts);
  }

  TextForm Form() const noexcept { return _form; }

  const uint32_t* Sizes(size_t page) {
    const size_t text = page * kPageTexts;
    return _sizes->Block(text / kBlockRows) + text % kBlockRows;
  }

  size_t BytesIn(size_t page) const noexcept {
    return _bytes[page + 1] - _bytes[page];
  }

  static constexpr size_t kWhole = ~size_t{0};

  void Read(size_t page, char* out, uint32_t* ends, size_t bytes = kWhole);

  const char* PlainAt(size_t page) const noexcept {
    const char* const texts = Plain();
    return texts ? texts + _bytes[page] : nullptr;
  }

  void EndsIn(size_t page, uint32_t* ends);

  const char* Stored(size_t page, uint32_t* ends);

  void UseDecoded(const char* texts) noexcept { _decoded = texts; }

  bool IsAscii(size_t page);

  std::string_view ReadOne(size_t text);

  template<typename Take>
  void ReadEach(std::span<const uint32_t> texts, Take&& take) {
    if (_form != TextForm::Pieces || Plain()) {
      for (size_t i = 0; i != texts.size(); ++i) {
        take(i, ReadOne(texts[i]));
      }
      return;
    }
    for (size_t first = 0; first < texts.size(); first += LoneTexts::kMost) {
      const size_t count = std::min(LoneTexts::kMost, texts.size() - first);
      auto& lone = FindEach(texts.subspan(first, count));
      for (size_t i = 0; i != count; ++i) {
        take(first + i, lone.Read(i));
      }
    }
  }

  std::optional<PieceSearch> SearchFor(
    std::shared_ptr<const NeedleMarks> needle);

  bool Find(size_t page, const PieceSearch& search, PageSearch::Mask& found);

  uint64_t Bytes() const noexcept { return _size == 0 ? 0 : _bytes[Pages()]; }

  void Describe(std::string& out);

 private:
  struct Others;

  struct NonAscii {
    bool any;
    bool many;
    CodeSet codes;
  };

  const char* Plain() const noexcept {
    return _decoded || _form != TextForm::Raw
             ? _decoded
             : reinterpret_cast<const char*>(_data);
  }

  const PieceTable& Table();
  const PieceRows& Rows();
  PageSearch& Search();
  LoneTexts& FindEach(std::span<const uint32_t> texts);
  void OpenFields(PartCursor& in, const PoolView& pool);
  void ReadFields(size_t page, char* out, uint32_t* ends, size_t bytes);
  std::string_view ReadField(size_t text);

  TextForm _form = TextForm::Raw;
  size_t _size = 0;
  PackedLine _bytes;
  PackedLine _starts;
  const byte_type* _data = nullptr;
  const char* _decoded = nullptr;
  std::optional<NumberCursor<uint32_t>> _sizes;
  const PoolView* _pool = nullptr;
  NumbersPtr<uint8_t> _kinds;
  CodeBook _codes;
  PieceTables* _tables = nullptr;
  size_t _visible = 0;
  std::shared_ptr<const PieceTable> _table;
  std::shared_ptr<const PieceRows> _rows;
  bool _table_was_kept = false;
  PageReader _pages;
  std::unique_ptr<PageSearch> _page_search;
  std::unique_ptr<LoneTexts> _lone;
  std::optional<NonAscii> _non_ascii;
  FieldTexts _fields;
  std::unique_ptr<Others> _others;
  ScratchVector<char> _one;
};

}  // namespace irs::encoding
