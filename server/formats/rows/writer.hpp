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

#include <absl/algorithm/container.h>

#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/string/scattered_texts.hpp"
#include "iresearch/vector/rows.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct TextRowShape {
  char tag = '\0';
  bool field_count = false;
  std::string_view delimiter;
  std::string_view first;
  std::string_view before;
  std::string_view after;
  const UnifiedVectorFormat* row_validity = nullptr;
  std::string_view null_row;
  bool* found_null = nullptr;
};

struct TextColumn {
  using Size = void (*)(const TextColumn& column, idx_t begin, idx_t count,
                        uint32_t* sizes);
  using Add = void (*)(const TextColumn& column, idx_t begin, idx_t count,
                       idx_t* row_sizes);
  using Write = void (*)(const TextColumn& column, idx_t begin, idx_t count,
                         char** cursors);

  Size size = nullptr;
  Add add = nullptr;
  Write write = nullptr;
  const void* state = nullptr;
  std::string_view prefix;
  const UnifiedVectorFormat* framed = nullptr;
};

inline char* PutText(char* out, std::string_view text) {
  memcpy(out, text.data(), text.size());
  return out + text.size();
}

template<typename SIZE>
char* PlaceTexts(const SIZE* sizes, idx_t count, char* out, char** cursors) {
  for (idx_t i = 0; i < count; i++) {
    cursors[i] = out;
    out += sizes[i];
  }
  return out;
}

struct TextStringCell {
  const UnifiedVectorFormat* data = nullptr;
  std::string_view null_text;
  const void* context = nullptr;
  ArenaAllocator* arena = nullptr;
  mutable idx_t plain_first = 0;
  mutable const bool* plain = nullptr;
};

template<typename ESCAPE>
TextColumn BindTextStrings(const TextStringCell& cell) {
  D_ASSERT(cell.arena);
  TextColumn column;
  column.size = [](const TextColumn& column, idx_t begin, idx_t count,
                   uint32_t* sizes) {
    const auto& cell = *static_cast<const TextStringCell*>(column.state);
    const VectorRows rows(*cell.data);
    const auto values = UnifiedVectorFormat::GetData<string_t>(*cell.data);
    const auto null_size = static_cast<uint32_t>(cell.null_text.size());
    auto plain =
      reinterpret_cast<bool*>(cell.arena->Allocate(std::max<idx_t>(count, 1)));
    const auto text_at = [&](idx_t i) IRS_FORCE_INLINE {
      return rows.Find(values, begin + i);
    };
    const bool scattered = irs::AreTextsScattered(count, text_at);
    for (idx_t i = 0; i < count; i++) {
      if (scattered) {
        irs::PrefetchTextAhead(i, count, text_at);
      }
      const auto idx = rows.Index(begin + i);
      if (!rows.Valid(idx)) {
        sizes[i] = null_size;
        continue;
      }
      const auto value = values[idx].AsView();
      const auto size = ESCAPE::Size(value, cell.context);
      plain[i] = size == value.size() + ESCAPE::PLAIN_EXTRA;
      sizes[i] = string_t::CheckedSize(size);
    }
    cell.plain_first = begin;
    cell.plain = plain;
  };
  column.write = [](const TextColumn& column, idx_t begin, idx_t count,
                    char** cursors) {
    const auto& cell = *static_cast<const TextStringCell*>(column.state);
    const VectorRows rows(*cell.data);
    const auto values = UnifiedVectorFormat::GetData<string_t>(*cell.data);
    D_ASSERT(begin >= cell.plain_first);
    const auto plain = cell.plain + (begin - cell.plain_first);
    for (idx_t i = 0; i < count; i++) {
      const auto idx = rows.Index(begin + i);
      if (!rows.Valid(idx)) {
        memcpy(cursors[i], cell.null_text.data(), cell.null_text.size());
        cursors[i] += cell.null_text.size();
      } else if (plain[i]) {
        cursors[i] = ESCAPE::WritePlain(cursors[i], values[idx].AsView());
      } else {
        cursors[i] =
          ESCAPE::Write(cursors[i], values[idx].AsView(), cell.context);
      }
    }
  };
  column.state = &cell;
  return column;
}

class TextRenderedColumn {
 public:
  using Render = void (*)(const void* state, idx_t begin, idx_t count,
                          char** cursors);
  using Append = void (*)(const void* state, idx_t begin, idx_t count,
                          irs::TrackedString& scratch, idx_t* offsets);

  TextColumn Bind(Render render, idx_t fixed_bound, const void* state);
  TextColumn BindAppend(Append append, const void* state);

 private:
  static void SizeRendered(const TextColumn& column, idx_t begin, idx_t count,
                           uint32_t* sizes);
  static void SizeAppended(const TextColumn& column, idx_t begin, idx_t count,
                           uint32_t* sizes);
  static void WriteRendered(const TextColumn& column, idx_t begin, idx_t count,
                            char** cursors);
  static void WriteAppended(const TextColumn& column, idx_t begin, idx_t count,
                            char** cursors);

  Render render = nullptr;
  Append append = nullptr;
  idx_t fixed_bound = 0;
  const void* state = nullptr;
  idx_t first = 0;
  irs::TrackedString scratch;
  irs::ScratchVector<idx_t> offsets;
  irs::ScratchVector<char*> ends;
};

class TextListRuns {
 public:
  TextListRuns(const TextColumn& child, char** cursors)
    : child(child), cursors(cursors) {}

  IRS_FORCE_INLINE char** Add(const list_entry_t& list) {
    if (list.offset != end) {
      Write();
      first = list.offset;
    }
    end = list.offset + list.length;
    return cursors + (list.offset - first);
  }

  IRS_FORCE_INLINE void Write() const {
    if (end > first) {
      child.write(child, first, end - first, cursors);
    }
  }

 private:
  const TextColumn& child;
  char** cursors;
  idx_t first = 0;
  idx_t end = 0;
};

struct TextListSyntax {
  std::string_view open;
  std::string_view close;
  std::string_view separator;
  std::string_view null_text;
};

class TextListColumn {
 public:
  TextColumn Bind(const UnifiedVectorFormat& lists, const TextColumn& child,
                  const TextListSyntax& syntax, idx_t array_size = 0);

 private:
  static void SizeLists(const TextColumn& column, idx_t begin, idx_t count,
                        uint32_t* sizes);
  template<typename MARK>
  static void WriteLists(const TextColumn& column, idx_t begin, idx_t count,
                         char** cursors);

  const UnifiedVectorFormat* lists = nullptr;
  ListEntries entries;
  TextColumn child;
  TextListSyntax syntax;
  idx_t child_first = 0;
  irs::ScratchVector<uint32_t> child_sizes;
  irs::ScratchVector<char*> child_cursors;
};

class TextRows {
 public:
  static constexpr idx_t ROW_TAG_BYTES = 5;
  static constexpr idx_t FIELD_LENGTH_BYTES = 4;

  void Measure(std::span<const TextColumn> columns, idx_t begin, idx_t count,
               const TextRowShape& shape);
  idx_t RowSize(idx_t row) const { return row_sizes[row]; }
  idx_t TotalSize() const { return absl::c_accumulate(row_sizes, idx_t{0}); }
  idx_t Write(std::span<const TextColumn> columns, const TextRowShape& shape,
              idx_t first, idx_t last, char* base);
  void WriteAt(std::span<const TextColumn> columns, const TextRowShape& shape,
               idx_t first, idx_t last, char** row_cursors);
  void Append(std::span<const TextColumn> columns, idx_t rows,
              const TextRowShape& shape, message::Buffer& out);

 private:
  void WriteRows(std::span<const TextColumn> columns, const TextRowShape& shape,
                 idx_t first, idx_t rows, char** row_cursors);

  irs::ScratchVector<uint32_t> field_sizes;
  irs::ScratchVector<idx_t> row_sizes;
  std::vector<bool> null_rows;
  irs::TrackedString null_scratch;
  irs::ScratchVector<char*> cursors;
  idx_t begin = 0;
  idx_t count = 0;
};

class TextNestedColumn {
 public:
  TextColumn Bind(const std::vector<TextColumn>& members,
                  const TextRowShape& shape);
  TextColumn BindAdd(const std::vector<TextColumn>& members,
                     const TextRowShape& shape);

 private:
  void Measure(idx_t begin, idx_t count);
  static void Size(const TextColumn& column, idx_t begin, idx_t count,
                   uint32_t* sizes);
  static void Add(const TextColumn& column, idx_t begin, idx_t count,
                  idx_t* row_sizes);
  static void Write(const TextColumn& column, idx_t begin, idx_t count,
                    char** cursors);

  const std::vector<TextColumn>* members = nullptr;
  TextRowShape shape;
  TextRows rows;
  idx_t measured = 0;
};

}  // namespace duckdb
