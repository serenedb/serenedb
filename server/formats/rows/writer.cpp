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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

void ThrowTextTooLarge(idx_t size) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
    ERR_MSG("value takes ", size, " bytes in the output, the maximum is ",
            std::numeric_limits<uint32_t>::max()));
}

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
                                      idx_t count, uint32_t* sizes_out) {
  auto& rendered =
    *static_cast<TextRenderedColumn*>(const_cast<void*>(column.state));
  rendered.first = begin;
  rendered.offsets.resize(count + 1);
  rendered.scratch.resize_and_overwrite(
    count * rendered.fixed_bound, [](char*, size_t size) { return size; });
  rendered.slots.resize(count);
  for (idx_t i = 0; i < count; i++) {
    rendered.offsets[i] = i * rendered.fixed_bound;
    rendered.slots[i] = rendered.scratch.data() + rendered.offsets[i];
  }
  rendered.offsets[count] = count * rendered.fixed_bound;
  rendered.render(rendered.state, begin, count, rendered.slots.data());
  rendered.sizes.resize(count);
  for (idx_t i = 0; i < count; i++) {
    rendered.sizes[i] = CheckedTextSize(
      rendered.slots[i] - (rendered.scratch.data() + rendered.offsets[i]));
  }
  if (count > 0) {
    memcpy(sizes_out, rendered.sizes.data(), count * sizeof(uint32_t));
  }
}

TextColumn TextRenderedColumn::BindAppend(Append append_p,
                                          const void* state_p) {
  append = append_p;
  state = state_p;
  TextColumn column;
  column.size = SizeAppended;
  column.write = WriteRendered;
  column.state = this;
  return column;
}

void TextRenderedColumn::SizeAppended(const TextColumn& column, idx_t begin,
                                      idx_t count, uint32_t* sizes_out) {
  auto& rendered =
    *static_cast<TextRenderedColumn*>(const_cast<void*>(column.state));
  rendered.first = begin;
  rendered.scratch.clear();
  rendered.offsets.resize(count + 1);
  rendered.append(rendered.state, begin, count, rendered.scratch,
                  rendered.offsets.data());
  rendered.sizes.resize(count);
  for (idx_t i = 0; i < count; i++) {
    rendered.sizes[i] =
      CheckedTextSize(rendered.offsets[i + 1] - rendered.offsets[i]);
  }
  if (count > 0) {
    memcpy(sizes_out, rendered.sizes.data(), count * sizeof(uint32_t));
  }
}

void TextRenderedColumn::WriteRendered(const TextColumn& column, idx_t begin,
                                       idx_t count, char** cursors) {
  const auto& rendered = *static_cast<const TextRenderedColumn*>(column.state);
  for (idx_t i = 0; i < count; i++) {
    const idx_t slot = begin + i - rendered.first;
    const auto size = rendered.sizes[slot];
    if (size == 0) {
      continue;
    }
    memcpy(cursors[i], rendered.scratch.data() + rendered.offsets[slot], size);
    cursors[i] += size;
  }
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
    sizes[i] = CheckedTextSize(size);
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
  field_sizes.resize(column_count * count);
  idx_t fixed =
    (shape.tag != '\0' ? ROW_TAG_BYTES : 0) + (shape.field_count ? 2 : 0) +
    shape.before.size() + shape.after.size() +
    (column_count > 0 ? (column_count - 1) * shape.delimiter.size() : 0);
  for (const auto& column : columns) {
    fixed += column.prefix.size() + (column.framed ? FIELD_LENGTH_BYTES : 0);
  }
  row_sizes.assign(count, fixed);
  for (idx_t column = 0; column < column_count; column++) {
    auto sizes = field_sizes.data() + column * count;
    columns[column].size(columns[column], begin, count, sizes);
    for (idx_t row = 0; row < count; row++) {
      row_sizes[row] += sizes[row];
    }
  }
  if (count > 0) {
    row_sizes[0] += shape.first.size();
    if (shape.first_without_before) {
      row_sizes[0] -= shape.before.size();
    }
  }
  null_rows.clear();
  if (shape.row_validity) {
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

void WriteAffix(char** cursors, idx_t rows, std::string_view text) {
  switch (text.size()) {
    case 0:
      return;
    case 1: {
      const char byte = text[0];
      for (idx_t i = 0; i < rows; i++) {
        *cursors[i]++ = byte;
      }
      return;
    }
    case 2: {
      char pair[2];
      memcpy(pair, text.data(), 2);
      for (idx_t i = 0; i < rows; i++) {
        memcpy(cursors[i], pair, 2);
        cursors[i] += 2;
      }
      return;
    }
    default:
      for (idx_t i = 0; i < rows; i++) {
        memcpy(cursors[i], text.data(), text.size());
        cursors[i] += text.size();
      }
  }
}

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
  char* out = base;
  for (idx_t i = 0; i < rows; i++) {
    cursors[i] = out;
    out += row_sizes[first + i];
  }
  WriteRows(columns, shape, first, rows);
  return NumericCast<idx_t>(out - base);
}

void TextRows::WriteAt(std::span<const TextColumn> columns,
                       const TextRowShape& shape, idx_t first, idx_t last,
                       char** row_cursors) {
  const idx_t rows = last - first;
  cursors.assign(row_cursors, row_cursors + rows);
  WriteRows(columns, shape, first, rows);
  for (idx_t i = 0; i < rows; i++) {
    row_cursors[i] += row_sizes[first + i];
  }
}

void TextRows::WriteRows(std::span<const TextColumn> columns,
                         const TextRowShape& shape, idx_t first, idx_t rows) {
  if (!null_rows.empty()) {
    for (idx_t i = 0; i < rows; i++) {
      if (null_rows[first + i]) {
        memcpy(cursors[i], shape.null_row.data(), shape.null_row.size());
        cursors[i] = null_scratch.data();
      }
    }
  }
  const auto fields =
    shape.field_count ? NumericCast<uint16_t>(columns.size()) : uint16_t(0);
  idx_t from = 0;
  if (first == 0 && rows > 0 &&
      (!shape.first.empty() || shape.first_without_before)) {
    char*& cursor = cursors[0];
    if (shape.tag != '\0') {
      WriteTag(cursor, shape.tag, row_sizes[0]);
    }
    if (!shape.first.empty()) {
      memcpy(cursor, shape.first.data(), shape.first.size());
      cursor += shape.first.size();
    }
    if (shape.field_count) {
      WriteFieldCount(cursor, fields);
    }
    if (!shape.first_without_before && !shape.before.empty()) {
      memcpy(cursor, shape.before.data(), shape.before.size());
      cursor += shape.before.size();
    }
    from = 1;
  }
  if (shape.tag != '\0') {
    for (idx_t i = from; i < rows; i++) {
      WriteTag(cursors[i], shape.tag, row_sizes[first + i]);
    }
  }
  if (shape.field_count) {
    for (idx_t i = from; i < rows; i++) {
      WriteFieldCount(cursors[i], fields);
    }
  }
  WriteAffix(cursors.data() + from, rows - from, shape.before);
  for (idx_t column = 0; column < columns.size(); column++) {
    if (column > 0) {
      WriteAffix(cursors.data(), rows, shape.delimiter);
    }
    WriteAffix(cursors.data(), rows, columns[column].prefix);
    if (columns[column].framed) {
      WriteFieldLengths(cursors.data(), rows,
                        field_sizes.data() + column * count + first,
                        *columns[column].framed, begin + first);
    }
    columns[column].write(columns[column], begin + first, rows, cursors.data());
  }
  WriteAffix(cursors.data(), rows, shape.after);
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
    sizes[i] = CheckedTextSize(self.rows.RowSize(i));
  }
}

void TextNestedColumn::Write(const TextColumn& column, idx_t begin, idx_t count,
                             char** cursors) {
  auto& self = *static_cast<TextNestedColumn*>(const_cast<void*>(column.state));
  const idx_t first = begin - self.measured;
  self.rows.WriteAt(*self.members, self.shape, first, first + count, cursors);
}

}  // namespace duckdb
