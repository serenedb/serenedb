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

#include "server/formats/rows/writer.hpp"

#include <absl/base/internal/endian.h>

#include <cstring>
#include <limits>

#include "iresearch/types/text/value_text.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

TextColumn TextRenderedColumn::Bind(Render render_p, idx_t fixed_bound_p,
                                    const void* state_p) {
  render = render_p;
  fixed_bound = fixed_bound_p;
  state = state_p;
  TextColumn column;
  column.size = SizeRendered;
  column.write = WriteRendered;
  column.state = this;
  return column;
}

void TextRenderedColumn::SizeRendered(const TextColumn& column, idx_t begin,
                                      idx_t count, uint32_t* sizes) {
  auto& rendered =
    *static_cast<TextRenderedColumn*>(const_cast<void*>(column.state));
  const auto bound = rendered.fixed_bound;
  rendered.first = begin;
  rendered.scratch.resize_and_overwrite(
    count * bound, [](char*, size_t size) { return size; });
  char* const texts = rendered.scratch.data();
  rendered.ends.resize(count);
  for (idx_t i = 0; i < count; i++) {
    rendered.ends[i] = texts + i * bound;
  }
  rendered.render(rendered.state, begin, count, rendered.ends.data());
  for (idx_t i = 0; i < count; i++) {
    sizes[i] = NumericCast<uint32_t>(rendered.ends[i] - (texts + i * bound));
  }
}

TextColumn TextRenderedColumn::BindAppend(Append append_p,
                                          const void* state_p) {
  append = append_p;
  state = state_p;
  TextColumn column;
  column.size = SizeAppended;
  column.write = WriteAppended;
  column.state = this;
  return column;
}

void TextRenderedColumn::SizeAppended(const TextColumn& column, idx_t begin,
                                      idx_t count, uint32_t* sizes) {
  auto& rendered =
    *static_cast<TextRenderedColumn*>(const_cast<void*>(column.state));
  rendered.first = begin;
  rendered.scratch.clear();
  rendered.offsets.resize(count + 1);
  rendered.append(rendered.state, begin, count, rendered.scratch,
                  rendered.offsets.data());
  for (idx_t i = 0; i < count; i++) {
    sizes[i] =
      NumericCast<uint32_t>(rendered.offsets[i + 1] - rendered.offsets[i]);
  }
}

namespace {

template<typename TEXT>
void CopyTexts(idx_t count, char** cursors, TEXT text_at) {
  for (idx_t i = 0; i < count; i++) {
    const std::string_view text = text_at(i);
    if (text.empty()) {
      continue;
    }
    memcpy(cursors[i], text.data(), text.size());
    cursors[i] += text.size();
  }
}

}  // namespace

void TextRenderedColumn::WriteRendered(const TextColumn& column, idx_t begin,
                                       idx_t count, char** cursors) {
  const auto& rendered = *static_cast<const TextRenderedColumn*>(column.state);
  const auto bound = rendered.fixed_bound;
  const auto first = begin - rendered.first;
  const char* const texts = rendered.scratch.data() + first * bound;
  const auto ends = rendered.ends.data() + first;
  CopyTexts(count, cursors, [=](idx_t i) IRS_FORCE_INLINE {
    const char* const text = texts + i * bound;
    return std::string_view(text, static_cast<size_t>(ends[i] - text));
  });
}

void TextRenderedColumn::WriteAppended(const TextColumn& column, idx_t begin,
                                       idx_t count, char** cursors) {
  const auto& rendered = *static_cast<const TextRenderedColumn*>(column.state);
  const char* const texts = rendered.scratch.data();
  const auto offsets = rendered.offsets.data() + (begin - rendered.first);
  CopyTexts(count, cursors, [=](idx_t i) IRS_FORCE_INLINE {
    return std::string_view(texts + offsets[i], offsets[i + 1] - offsets[i]);
  });
}

TextColumn TextListColumn::Bind(const UnifiedVectorFormat& lists_p,
                                const TextColumn& child_p,
                                const TextListSyntax& syntax_p,
                                idx_t array_size_p) {
  lists = &lists_p;
  array_size = array_size_p;
  child = child_p;
  syntax = syntax_p;
  TextColumn column;
  column.size = SizeLists;
  column.write = WriteLists;
  column.state = this;
  return column;
}

void TextListColumn::SizeLists(const TextColumn& column, idx_t begin,
                               idx_t count, uint32_t* sizes) {
  auto& self = *static_cast<TextListColumn*>(const_cast<void*>(column.state));
  const VectorRows rows(*self.lists);
  idx_t lo = std::numeric_limits<idx_t>::max();
  idx_t hi = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto idx = rows.Index(begin + i);
    if (!rows.Valid(idx)) {
      continue;
    }
    const auto entry = self.Entry(idx);
    if (entry.length > 0) {
      lo = std::min<idx_t>(lo, entry.offset);
      hi = std::max<idx_t>(hi, entry.offset + entry.length);
    }
  }
  self.child_first = hi > lo ? lo : 0;
  self.child_sizes.resize(hi > lo ? hi - lo : 0);
  if (hi > lo) {
    self.child.size(self.child, lo, hi - lo, self.child_sizes.data());
  }
  const auto frame = self.syntax.open.size() + self.syntax.close.size();
  for (idx_t i = 0; i < count; i++) {
    const auto idx = rows.Index(begin + i);
    if (!rows.Valid(idx)) {
      sizes[i] = NumericCast<uint32_t>(self.syntax.null_text.size());
      continue;
    }
    const auto entry = self.Entry(idx);
    idx_t size = frame;
    if (entry.length > 0) {
      size += (entry.length - 1) * self.syntax.separator.size();
      const auto first =
        self.child_sizes.data() + (entry.offset - self.child_first);
      for (idx_t k = 0; k < entry.length; k++) {
        size += first[k];
      }
    }
    sizes[i] = NumericCast<uint32_t>(size);
  }
}

void TextListColumn::WriteLists(const TextColumn& column, idx_t begin,
                                idx_t count, char** cursors) {
  auto& self = *static_cast<TextListColumn*>(const_cast<void*>(column.state));
  const VectorRows rows(*self.lists);
  const auto& syntax = self.syntax;
  idx_t run_first = DConstants::INVALID_INDEX;
  idx_t run_end = 0;
  bool contiguous = true;
  for (idx_t i = 0; i < count && contiguous; i++) {
    const auto idx = rows.Index(begin + i);
    if (!rows.Valid(idx)) {
      continue;
    }
    const auto entry = self.Entry(idx);
    if (entry.length == 0) {
      continue;
    }
    if (run_first == DConstants::INVALID_INDEX) {
      run_first = entry.offset;
    } else if (entry.offset != run_end) {
      contiguous = false;
    }
    run_end = entry.offset + entry.length;
  }
  if (contiguous && run_first != DConstants::INVALID_INDEX) {
    self.child_cursors.resize(run_end - run_first);
    const auto sizes = self.child_sizes.data() + (run_first - self.child_first);
    for (idx_t i = 0; i < count; i++) {
      char*& cursor = cursors[i];
      const auto idx = rows.Index(begin + i);
      if (!rows.Valid(idx)) {
        memcpy(cursor, syntax.null_text.data(), syntax.null_text.size());
        cursor += syntax.null_text.size();
        continue;
      }
      memcpy(cursor, syntax.open.data(), syntax.open.size());
      cursor += syntax.open.size();
      const auto entry = self.Entry(idx);
      char* position = cursor;
      for (idx_t k = entry.offset; k < entry.offset + entry.length; k++) {
        self.child_cursors[k - run_first] = position;
        position += sizes[k - run_first] + syntax.separator.size();
      }
    }
    self.child.write(self.child, run_first, run_end - run_first,
                     self.child_cursors.data());
    for (idx_t i = 0; i < count; i++) {
      char*& cursor = cursors[i];
      const auto idx = rows.Index(begin + i);
      if (!rows.Valid(idx)) {
        continue;
      }
      const auto entry = self.Entry(idx);
      if (entry.length > 0) {
        const auto element =
          self.child_cursors.data() + (entry.offset - run_first);
        for (idx_t k = 0; k + 1 < entry.length; k++) {
          memcpy(element[k], syntax.separator.data(), syntax.separator.size());
        }
        cursor = element[entry.length - 1];
      }
      memcpy(cursor, syntax.close.data(), syntax.close.size());
      cursor += syntax.close.size();
    }
    return;
  }
  for (idx_t i = 0; i < count; i++) {
    char*& cursor = cursors[i];
    const auto idx = rows.Index(begin + i);
    if (!rows.Valid(idx)) {
      memcpy(cursor, syntax.null_text.data(), syntax.null_text.size());
      cursor += syntax.null_text.size();
      continue;
    }
    const auto entry = self.Entry(idx);
    memcpy(cursor, syntax.open.data(), syntax.open.size());
    cursor += syntax.open.size();
    if (entry.length > 0) {
      self.child_cursors.resize(entry.length);
      const auto first =
        self.child_sizes.data() + (entry.offset - self.child_first);
      char* position = cursor;
      for (idx_t k = 0; k < entry.length; k++) {
        self.child_cursors[k] = position;
        position += first[k] + syntax.separator.size();
      }
      self.child.write(self.child, entry.offset, entry.length,
                       self.child_cursors.data());
      for (idx_t k = 0; k + 1 < entry.length; k++) {
        memcpy(self.child_cursors[k], syntax.separator.data(),
               syntax.separator.size());
      }
      cursor = self.child_cursors[entry.length - 1];
    }
    memcpy(cursor, syntax.close.data(), syntax.close.size());
    cursor += syntax.close.size();
  }
}

void TextRows::Measure(std::span<const TextColumn> columns, idx_t begin_p,
                       idx_t count_p, const TextRowShape& shape) {
  begin = begin_p;
  count = count_p;
  const idx_t column_count = columns.size();
  idx_t fixed =
    (shape.tag != '\0' ? ROW_TAG_BYTES : 0) + (shape.field_count ? 2 : 0) +
    shape.before.size() + shape.after.size() +
    (column_count > 0 ? (column_count - 1) * shape.delimiter.size() : 0);
  bool framed = false;
  for (const auto& column : columns) {
    fixed += column.prefix.size();
    if (column.framed) {
      fixed += FIELD_LENGTH_BYTES;
      framed = true;
    }
  }
  field_sizes.resize(framed ? column_count * count : count);
  row_sizes.assign(count, fixed);
  for (idx_t column = 0; column < column_count; column++) {
    auto sizes = field_sizes.data() + (framed ? column * count : 0);
    columns[column].size(columns[column], begin, count, sizes);
    for (idx_t row = 0; row < count; row++) {
      row_sizes[row] += sizes[row];
    }
  }
  if (count > 0) {
    row_sizes[0] += shape.first.size();
  }
  null_rows.clear();
  if (shape.row_validity && shape.row_validity->validity.CanHaveNull()) {
    const VectorRows validity(*shape.row_validity);
    idx_t scratch = 0;
    for (idx_t row = 0; row < count; row++) {
      if (validity.Valid(validity.Index(begin + row))) {
        continue;
      }
      if (null_rows.empty()) {
        null_rows.resize(count, false);
      }
      null_rows[row] = true;
      scratch = std::max(scratch, row_sizes[row]);
      row_sizes[row] = shape.null_row.size();
    }
    null_scratch.resize_and_overwrite(scratch,
                                      [](char*, size_t size) { return size; });
  }
}

namespace {

void WriteTag(char*& cursor, char tag, idx_t row_size) {
  cursor[0] = tag;
  absl::big_endian::Store32(cursor + 1, NumericCast<uint32_t>(row_size - 1));
  cursor += TextRows::ROW_TAG_BYTES;
}

void WriteFieldCount(char*& cursor, uint16_t fields) {
  absl::big_endian::Store16(cursor, fields);
  cursor += 2;
}

void WriteFieldLengths(char** cursors, idx_t rows, const uint32_t* sizes,
                       const UnifiedVectorFormat& framed, idx_t begin) {
  const VectorRows validity(framed);
  for (idx_t i = 0; i < rows; i++) {
    const auto length = validity.Valid(validity.Index(begin + i))
                          ? sizes[i]
                          : std::numeric_limits<uint32_t>::max();
    absl::big_endian::Store32(cursors[i], length);
    cursors[i] += TextRows::FIELD_LENGTH_BYTES;
  }
}

}  // namespace

idx_t TextRows::Write(std::span<const TextColumn> columns,
                      const TextRowShape& shape, idx_t first, idx_t last,
                      char* base) {
  const idx_t rows = last - first;
  cursors.resize(rows);
  const char* const end =
    PlaceTexts(row_sizes.data() + first, rows, base, cursors.data());
  WriteRows(columns, shape, first, rows, cursors.data());
  D_ASSERT(rows == 0 || !null_rows.empty() || cursors.back() == end);
  return NumericCast<idx_t>(end - base);
}

void TextRows::WriteAt(std::span<const TextColumn> columns,
                       const TextRowShape& shape, idx_t first, idx_t last,
                       char** row_cursors) {
  const idx_t rows = last - first;
  if (null_rows.empty()) {
    WriteRows(columns, shape, first, rows, row_cursors);
    return;
  }
  cursors.assign(row_cursors, row_cursors + rows);
  WriteRows(columns, shape, first, rows, cursors.data());
  for (idx_t i = 0; i < rows; i++) {
    row_cursors[i] += row_sizes[first + i];
  }
}

void TextRows::Append(std::span<const TextColumn> columns, idx_t rows,
                      const TextRowShape& shape, message::Buffer& out) {
  Measure(columns, 0, rows, shape);
  message::Writer writer(out);
  writer.Write(TotalSize(), [&](uint8_t* data) {
    return Write(columns, shape, 0, rows, char_ptr_cast(data));
  });
  writer.Commit(false);
}

void TextRows::WriteRows(std::span<const TextColumn> columns,
                         const TextRowShape& shape, idx_t first, idx_t rows,
                         char** row_cursors) {
  if (!null_rows.empty()) {
    for (idx_t i = 0; i < rows; i++) {
      if (null_rows[first + i]) {
        memcpy(row_cursors[i], shape.null_row.data(), shape.null_row.size());
        row_cursors[i] = null_scratch.data();
      }
    }
  }
  if (shape.tag != '\0') {
    for (idx_t i = 0; i < rows; i++) {
      WriteTag(row_cursors[i], shape.tag, row_sizes[first + i]);
    }
  }
  if (first == 0 && rows > 0 && !shape.first.empty()) {
    memcpy(row_cursors[0], shape.first.data(), shape.first.size());
    row_cursors[0] += shape.first.size();
  }
  if (shape.field_count) {
    const auto fields = NumericCast<uint16_t>(columns.size());
    for (idx_t i = 0; i < rows; i++) {
      WriteFieldCount(row_cursors[i], fields);
    }
  }
  value_text::WriteAffix(row_cursors, rows, shape.before);
  for (idx_t column = 0; column < columns.size(); column++) {
    if (column > 0) {
      value_text::WriteAffix(row_cursors, rows, shape.delimiter);
    }
    value_text::WriteAffix(row_cursors, rows, columns[column].prefix);
    if (columns[column].framed) {
      WriteFieldLengths(row_cursors, rows,
                        field_sizes.data() + column * count + first,
                        *columns[column].framed, begin + first);
    }
    columns[column].write(columns[column], begin + first, rows, row_cursors);
  }
  value_text::WriteAffix(row_cursors, rows, shape.after);
}

TextColumn TextNestedColumn::Bind(const std::vector<TextColumn>& members_p,
                                  const TextRowShape& shape_p) {
  members = &members_p;
  shape = shape_p;
  TextColumn column;
  column.state = this;
  column.size = Size;
  column.write = Write;
  return column;
}

void TextNestedColumn::Size(const TextColumn& column, idx_t begin, idx_t count,
                            uint32_t* sizes) {
  auto& self = *static_cast<TextNestedColumn*>(const_cast<void*>(column.state));
  self.measured = begin;
  self.rows.Measure(*self.members, begin, count, self.shape);
  for (idx_t i = 0; i < count; i++) {
    sizes[i] = NumericCast<uint32_t>(self.rows.RowSize(i));
  }
}

void TextNestedColumn::Write(const TextColumn& column, idx_t begin, idx_t count,
                             char** cursors) {
  auto& self = *static_cast<TextNestedColumn*>(const_cast<void*>(column.state));
  const idx_t first = begin - self.measured;
  self.rows.WriteAt(*self.members, self.shape, first, first + count, cursors);
}

}  // namespace duckdb
