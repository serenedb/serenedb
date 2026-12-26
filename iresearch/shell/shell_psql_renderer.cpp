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

#include <absl/base/internal/endian.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <cstring>

#include "iresearch/common/printer.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector/vector_writer.hpp"
#include "iresearch/formats/csv_encoder.hpp"
#include "iresearch/pg/serialize.hpp"
#include "iresearch/shell/shell_renderer.hpp"
#include "iresearch/shell/shell_state.hpp"
#include "server/utils/message_buffer.hpp"

namespace duckdb_shell {
namespace {

struct PsqlLine {
  const char* data = nullptr;
  idx_t size = 0;
  idx_t width = 0;
};

class PsqlCellLines {
 public:
  void Start(const char* data_p, idx_t size_p) {
    data = data_p;
    size = size_p;
    position = 0;
    has_next = true;
  }

  bool Next(PsqlLine& line) {
    if (!has_next) {
      return false;
    }
    idx_t end = position;
    bool plain = true;
    while (end < size && data[end] != '\n') {
      auto c = static_cast<unsigned char>(data[end]);
      plain = plain && c >= 0x20 && c != 0x7f;
      end++;
    }
    has_next = end < size;
    if (plain) {
      line.data = data + position;
      line.size = end - position;
      line.width = ShellState::RenderLength(line.data, line.size);
    } else {
      Format(end, line);
    }
    position = end + 1;
    return true;
  }

 private:
  void Format(idx_t end, PsqlLine& line) {
    buffer.clear();
    idx_t width = 0;
    idx_t run_start = position;
    for (idx_t i = position; i < end; i++) {
      auto c = static_cast<unsigned char>(data[i]);
      if (c >= 0x20 && c != 0x7f) {
        continue;
      }
      buffer.append(data + run_start, i - run_start);
      width += ShellState::RenderLength(data + run_start, i - run_start);
      if (c == '\t') {
        do {
          buffer += ' ';
          width++;
        } while (width % 8 != 0);
      } else {
        char escape[4] = {'\\', 'x'};
        absl::BytesToHexStringInternal<true>(&c, escape + 2, 1);
        buffer.append(escape, sizeof(escape));
        width += 4;
      }
      run_start = i + 1;
    }
    buffer.append(data + run_start, end - run_start);
    width += ShellState::RenderLength(data + run_start, end - run_start);
    line.data = buffer.data();
    line.size = buffer.size();
    line.width = width;
  }

  std::string buffer;
  const char* data = nullptr;
  idx_t size = 0;
  idx_t position = 0;
  bool has_next = false;
};

void RenderText(duckdb::ClientContext& client, duckdb::DataChunk& input,
                duckdb::DataChunk& output) {
  constexpr size_t kChunkMin = 4 << 10;
  constexpr size_t kChunkMax = 1 << 20;
  irs::pg::SerializationContext context;
  irs::pg::FillContext(client, context);
  const auto rows = input.size();
  const auto columns = input.ColumnCount();
  const auto types = input.GetTypes();
  const std::vector<irs::pg::VarFormat> formats(columns,
                                                irs::pg::VarFormat::Text);
  irs::pg::ChunkSerializer serializer{types, formats, context};
  sdb::message::Buffer buffer{kChunkMin, kChunkMax};
  serializer.Write(buffer, context, input, 0, rows, {});
  std::string bytes;
  const auto chain = buffer.ReleaseChain();
  for (auto* chunk = chain.head; chunk; chunk = chunk->Next()) {
    bytes.append(
      sdb::message::AsChars(chunk->Data(chunk->GetBegin(), chunk->GetEnd())));
  }
  struct Cell {
    size_t at;
    int32_t length;
  };
  std::vector<Cell> cells(rows * columns);
  size_t at = 0;
  for (idx_t row = 0; row < rows; ++row) {
    for (idx_t column = 0; column < columns; ++column) {
      const auto length =
        static_cast<int32_t>(absl::big_endian::Load32(bytes.data() + at));
      at += sizeof(int32_t);
      cells[column * rows + row] = {at, length};
      at += length < 0 ? 0 : static_cast<size_t>(length);
    }
  }
  for (idx_t column = 0; column < columns; ++column) {
    auto text =
      duckdb::FlatVector::Writer<duckdb::string_t>(output.data[column], rows);
    for (idx_t row = 0; row < rows; ++row) {
      const auto& cell = cells[column * rows + row];
      if (cell.length < 0) {
        text.WriteNull();
        continue;
      }
      text.WriteValue(duckdb::string_t{bytes.data() + cell.at,
                                       static_cast<uint32_t>(cell.length)});
    }
  }
}

class PsqlRenderer : public RowRenderer {
 public:
  explicit PsqlRenderer(ShellState& state)
    : RowRenderer(state),
      null_value(state.PsqlNullValue()),
      null_size(strlen(null_value)),
      footer(state.psql_footer) {}

  std::unique_ptr<duckdb::DataChunk> ConvertChunk(
    duckdb::DataChunk& chunk) final {
    auto text = std::make_unique<duckdb::DataChunk>();
    std::vector<duckdb::LogicalType> types(chunk.ColumnCount(),
                                           duckdb::LogicalType::VARCHAR);
    text->Initialize(duckdb::Allocator::DefaultAllocator(), types);
    RenderText(*state.conn->context, chunk, *text);
    text->SetChildCardinality(chunk.size());
    text->Flatten();
    return text;
  }

  const char* NullValue() override { return null_value; }

 protected:
  void AppendFooter(idx_t row_count) {
    absl::StrAppend(&buffer, "(", row_count,
                    row_count == 1 ? " row)" : " rows)");
  }

  const char* null_value;
  idx_t null_size;
  bool footer;
  std::string buffer;
};

class PsqlAlignedRenderer : public PsqlRenderer {
 public:
  explicit PsqlAlignedRenderer(ShellState& state)
    : PsqlRenderer(state),
      border(std::min<int64_t>(std::max<int64_t>(state.psql_border, 0), 2)),
      expanded_mode(state.psql_expanded) {}

  bool RequireMaterializedResult() const override { return true; }

  void Analyze(RenderingQueryResult& result) override {
    while (result.TryConvertChunk()) {
      if (state.seenInterrupt) {
        return;
      }
    }
    column_count = result.ColumnCount();
    row_count = result.loaded_row_count;
    column_widths.assign(column_count, 0);
    right_align.assign(column_count, false);
    PsqlLine line;
    for (idx_t c = 0; c < column_count; c++) {
      auto& name = result.metadata.column_names[c];
      cell.Start(name.c_str(), name.size());
      idx_t line_count = 0;
      while (cell.Next(line)) {
        line_count++;
        column_widths[c] = std::max(column_widths[c], line.width);
      }
      header_multiline = header_multiline || line_count > 1;
      header_width = std::max(header_width, column_widths[c]);
      right_align[c] = result.metadata.types[c].IsNumeric();
    }
    for (auto& chunk : result.chunks) {
      for (idx_t c = 0; c < column_count; c++) {
        auto& vector = chunk->data[c];
        auto strings = duckdb::FlatVector::GetData<duckdb::string_t>(vector);
        for (idx_t r = 0; r < chunk->size(); r++) {
          StartCell(cell, vector, strings, r);
          idx_t line_count = 0;
          while (cell.Next(line)) {
            line_count++;
            column_widths[c] = std::max(column_widths[c], line.width);
            data_width = std::max(data_width, line.width);
          }
          data_multiline = data_multiline || line_count > 1;
        }
      }
    }
    expanded = expanded_mode == PsqlExpanded::ON;
    if (expanded_mode == PsqlExpanded::AUTO && column_count > 1 &&
        state.stdout_is_console && state.outfile.empty()) {
      auto terminal_width = duckdb::Printer::TerminalWidth();
      expanded = terminal_width > 0 && TableWidth() > terminal_width;
    }
  }

  bool ShouldUsePager(RenderingQueryResult& result,
                      PagerMode global_mode) override {
    if (global_mode == PagerMode::PAGER_ON) {
      return true;
    }
    if (expanded) {
      return row_count * (column_count + 1) >= state.pager_min_rows ||
             header_width + data_width + 3 > state.GetMaxRenderWidth();
    }
    return row_count >= state.pager_min_rows ||
           TableWidth() > state.GetMaxRenderWidth();
  }

  SuccessState RenderQueryResult(PrintStream& out, ShellState& shell,
                                 RenderingQueryResult& result) override {
    auto complete =
      expanded ? RenderExpanded(out, result) : RenderTable(out, result);
    if (!complete) {
      shell.Print("Interrupt\n");
      return SuccessState::FAILURE;
    }
    return SuccessState::SUCCESS;
  }

 private:
  template<typename STRING>
  void StartCell(PsqlCellLines& lines, duckdb::Vector& vector, STRING strings,
                 idx_t row) {
    if (duckdb::FlatVector::IsNull(vector, row)) {
      lines.Start(null_value, null_size);
      return;
    }
    lines.Start(strings[row].GetData(), strings[row].GetSize());
  }

  idx_t TableWidth() const {
    idx_t width;
    if (border == 0) {
      width = column_count;
    } else if (border == 1) {
      width = column_count * 3 - (column_count > 0 ? 1 : 0);
    } else {
      width = column_count * 3 + 1;
    }
    for (auto column_width : column_widths) {
      width += column_width;
    }
    return width;
  }

  void RenderRule(PrintStream& out) {
    buffer.clear();
    if (border == 1) {
      buffer += '-';
    } else if (border == 2) {
      buffer += "+-";
    }
    for (idx_t c = 0; c < column_count; c++) {
      buffer.append(column_widths[c], '-');
      if (c + 1 < column_count) {
        buffer += border == 0 ? " " : "-+-";
      }
    }
    if (border == 2) {
      buffer += "-+";
    } else if (border == 1) {
      buffer += '-';
    }
    buffer += '\n';
    out.Print(buffer);
  }

  void PrepareCells() {
    cells.resize(column_count);
    cell_lines.resize(column_count);
    has_line.resize(column_count);
  }

  void RenderHeaderLines(PrintStream& out, ResultMetadata& metadata) {
    PrepareCells();
    for (idx_t c = 0; c < column_count; c++) {
      auto& name = metadata.column_names[c];
      cells[c].Start(name.c_str(), name.size());
      has_line[c] = cells[c].Next(cell_lines[c]);
    }
    bool more_lines = true;
    while (more_lines) {
      more_lines = false;
      buffer.clear();
      if (border == 2) {
        buffer += '|';
      }
      for (idx_t c = 0; c < column_count; c++) {
        if (border != 0) {
          buffer += ' ';
        }
        if (has_line[c]) {
          auto& line = cell_lines[c];
          auto spaces = column_widths[c] - line.width;
          buffer.append(spaces / 2, ' ');
          buffer.append(line.data, line.size);
          buffer.append((spaces + 1) / 2, ' ');
          has_line[c] = cells[c].Next(cell_lines[c]);
          more_lines = more_lines || has_line[c];
        } else {
          buffer.append(column_widths[c], ' ');
        }
        buffer += has_line[c] ? '+' : ' ';
        if (border != 0 && c + 1 < column_count) {
          buffer += '|';
        }
      }
      if (border == 2) {
        buffer += '|';
      }
      buffer += '\n';
      out.Print(buffer);
    }
  }

  void RenderRowLines(PrintStream& out) {
    bool more_lines = true;
    while (more_lines) {
      more_lines = false;
      buffer.clear();
      if (border == 2) {
        buffer += '|';
      }
      for (idx_t c = 0; c < column_count; c++) {
        bool last = c + 1 == column_count;
        bool final_spaces = border == 2 || !last;
        if (border != 0) {
          buffer += ' ';
        }
        idx_t printed = column_widths[c];
        bool continues = false;
        if (has_line[c]) {
          auto& line = cell_lines[c];
          printed = line.width;
          if (right_align[c] && column_widths[c] > printed) {
            buffer.append(column_widths[c] - printed, ' ');
          }
          buffer.append(line.data, line.size);
          has_line[c] = cells[c].Next(cell_lines[c]);
          continues = has_line[c];
          more_lines = more_lines || continues;
        } else if (final_spaces) {
          buffer.append(column_widths[c], ' ');
        }
        if (!right_align[c] && (final_spaces || continues) &&
            column_widths[c] > printed) {
          buffer.append(column_widths[c] - printed, ' ');
        }
        if (continues) {
          buffer += '+';
        } else if (final_spaces) {
          buffer += ' ';
        }
        if (border != 0 && !last) {
          buffer += '|';
        }
      }
      if (border == 2) {
        buffer += '|';
      }
      buffer += '\n';
      out.Print(buffer);
    }
  }

  bool RenderTable(PrintStream& out, RenderingQueryResult& result) {
    if (show_header) {
      if (border == 2) {
        RenderRule(out);
      }
      RenderHeaderLines(out, result.metadata);
      RenderRule(out);
    }
    PrepareCells();
    for (auto& chunk : result.chunks) {
      for (idx_t r = 0; r < chunk->size(); r++) {
        if (state.seenInterrupt) {
          return false;
        }
        for (idx_t c = 0; c < column_count; c++) {
          auto& vector = chunk->data[c];
          StartCell(cells[c], vector,
                    duckdb::FlatVector::GetData<duckdb::string_t>(vector), r);
          has_line[c] = cells[c].Next(cell_lines[c]);
        }
        RenderRowLines(out);
      }
    }
    if (border == 2) {
      RenderRule(out);
    }
    buffer.clear();
    if (show_header && footer) {
      AppendFooter(row_count);
      buffer += '\n';
    }
    buffer += '\n';
    out.Print(buffer);
    return true;
  }

  void RenderRecordLine(PrintStream& out, idx_t record) {
    buffer.clear();
    if (border == 2) {
      buffer += "+-";
    } else if (border == 1) {
      buffer += '-';
    }
    int64_t label = 0;
    if (record > 0) {
      auto label_start = buffer.size();
      if (border == 0) {
        absl::StrAppend(&buffer, "* Record ", record);
      } else {
        absl::StrAppend(&buffer, "[ RECORD ", record, " ]");
      }
      label = static_cast<int64_t>(buffer.size() - label_start);
    }
    if (border != 2) {
      label++;
    }
    auto fill = border > 0 ? '-' : ' ';
    auto header = static_cast<int64_t>(header_width);
    if (label < header) {
      buffer.append(static_cast<size_t>(header - label), fill);
    }
    label -= header;
    if (border > 0) {
      if (label-- <= 0) {
        buffer += '-';
      }
      if (label-- <= 0) {
        buffer += '+';
      }
      if (label-- <= 0) {
        buffer += '-';
      }
    } else if (label-- <= 0) {
      buffer += ' ';
    }
    label = std::max<int64_t>(label, 0);
    auto data = static_cast<int64_t>(data_width);
    if (label < data) {
      buffer.append(static_cast<size_t>(data - label), fill);
    }
    if (border == 2) {
      buffer += "-+";
    }
    buffer += '\n';
    out.Print(buffer);
  }

  void RenderField(PrintStream& out, PsqlCellLines& header_lines,
                   PsqlCellLines& value_lines) {
    PsqlLine header_line;
    PsqlLine value_line;
    bool header_complete = !header_lines.Next(header_line);
    bool value_complete = !value_lines.Next(value_line);
    while (!header_complete || !value_complete) {
      buffer.clear();
      if (border == 2) {
        buffer += '|';
      }
      if (!header_complete) {
        if (border == 2) {
          buffer += ' ';
        }
        buffer.append(header_line.data, header_line.size);
        if (header_width > header_line.width) {
          buffer.append(header_width - header_line.width, ' ');
        }
        header_complete = !header_lines.Next(header_line);
        if (border > 0 || header_multiline) {
          buffer += header_complete ? ' ' : '+';
        }
      } else {
        auto spaces = header_width + static_cast<idx_t>(border);
        if (border == 0 && header_multiline) {
          spaces++;
        }
        buffer.append(std::max<idx_t>(spaces, 1), ' ');
      }
      if (border > 0) {
        buffer += '|';
      }
      if (!value_complete) {
        buffer += ' ';
        buffer.append(value_line.data, value_line.size);
        auto spaces =
          data_width > value_line.width ? data_width - value_line.width : 0;
        value_complete = !value_lines.Next(value_line);
        if (!value_complete) {
          if (border > 1 || data_multiline) {
            buffer.append(spaces, ' ');
            buffer += '+';
          }
        } else if (border > 1) {
          buffer.append(spaces, ' ');
          buffer += ' ';
        }
        if (border == 2) {
          buffer += '|';
        }
        buffer += '\n';
      } else if (border < 2) {
        buffer += '\n';
      } else {
        buffer.append(data_width + 2, ' ');
        buffer += "|\n";
      }
      out.Print(buffer);
    }
  }

  bool RenderExpanded(PrintStream& out, RenderingQueryResult& result) {
    buffer.clear();
    if (row_count == 0) {
      if (show_header && footer) {
        AppendFooter(0);
        buffer += '\n';
      }
      buffer += '\n';
      out.Print(buffer);
      return true;
    }
    if (border == 2 && show_header) {
      const idx_t label = absl::StrCat(row_count).size() + 11;
      if (label > header_width + 3) {
        data_width = std::max(data_width, label - header_width - 3);
      }
    }
    auto& names = result.metadata.column_names;
    idx_t record = 0;
    for (auto& chunk : result.chunks) {
      for (idx_t r = 0; r < chunk->size(); r++) {
        if (state.seenInterrupt) {
          return false;
        }
        record++;
        if (show_header) {
          RenderRecordLine(out, record);
        } else if (record > 1 || border == 2) {
          RenderRecordLine(out, 0);
        }
        for (idx_t c = 0; c < column_count; c++) {
          header_cell.Start(names[c].c_str(), names[c].size());
          auto& vector = chunk->data[c];
          StartCell(cell, vector,
                    duckdb::FlatVector::GetData<duckdb::string_t>(vector), r);
          RenderField(out, header_cell, cell);
        }
      }
    }
    if (border == 2) {
      RenderRecordLine(out, 0);
    }
    out.Print("\n");
    return true;
  }

  int64_t border;
  PsqlExpanded expanded_mode;
  bool expanded = false;
  idx_t column_count = 0;
  idx_t row_count = 0;
  std::vector<idx_t> column_widths;
  std::vector<bool> right_align;
  idx_t header_width = 0;
  idx_t data_width = 0;
  bool header_multiline = false;
  bool data_multiline = false;
  PsqlCellLines cell;
  PsqlCellLines header_cell;
  std::vector<PsqlCellLines> cells;
  std::vector<PsqlLine> cell_lines;
  std::vector<bool> has_line;
};

class PsqlUnalignedRenderer : public PsqlRenderer {
 public:
  PsqlUnalignedRenderer(ShellState& state, bool expanded)
    : PsqlRenderer(state), expanded(expanded) {}

  SuccessState RenderQueryResult(PrintStream& out, ShellState& shell,
                                 RenderingQueryResult& result) override {
    row_count = 0;
    need_separator = false;
    return ShellRenderer::RenderQueryResult(out, shell, result);
  }

  void RenderHeader(PrintStream& out, ResultMetadata& result) override {
    if (expanded || !show_header) {
      return;
    }
    buffer = absl::StrJoin(result.column_names, col_sep);
    need_separator = true;
    out.Print(buffer);
  }

  void RenderRow(PrintStream& out, ResultMetadata& result,
                 RowData& row) override {
    buffer.clear();
    if (need_separator) {
      absl::StrAppend(&buffer, row_sep,
                      expanded ? row_sep : std::string_view{});
    }
    for (idx_t c = 0; c < row.data.size(); c++) {
      if (expanded) {
        absl::StrAppend(&buffer, c > 0 ? row_sep : std::string_view{},
                        result.column_names[c], col_sep, row.data[c].AsView());
      } else {
        absl::StrAppend(&buffer, c > 0 ? col_sep : std::string_view{},
                        row.data[c].AsView());
      }
    }
    need_separator = true;
    row_count++;
    out.Print(buffer);
  }

  void RenderFooter(PrintStream& out, ResultMetadata& result) override {
    buffer.clear();
    if (!expanded && show_header && footer) {
      if (need_separator) {
        buffer += row_sep;
      }
      AppendFooter(row_count);
      need_separator = true;
    }
    if (need_separator) {
      buffer += row_sep.size() == 1 && row_sep[0] == '\0' ? '\0' : '\n';
    }
    out.Print(buffer);
  }

 private:
  bool expanded;
  bool need_separator = false;
  idx_t row_count = 0;
};

class PsqlCsvRenderer : public PsqlRenderer {
 public:
  PsqlCsvRenderer(ShellState& state, bool expanded)
    : PsqlRenderer(state),
      expanded(expanded),
      separator(state.psql_csv_separator) {
    for (const char special : {separator, '"', '\n', '\r'}) {
      specials.Add(special);
    }
  }

  void RenderHeader(PrintStream& out, ResultMetadata& result) override {
    if (expanded || !show_header) {
      return;
    }
    buffer.clear();
    for (idx_t c = 0; c < result.ColumnCount(); c++) {
      if (c > 0) {
        buffer += separator;
      }
      auto& name = result.column_names[c];
      AppendField(name.c_str(), name.size(), true);
    }
    buffer += '\n';
    out.Print(buffer);
  }

  void RenderRow(PrintStream& out, ResultMetadata& result,
                 RowData& row) override {
    buffer.clear();
    for (idx_t c = 0; c < row.data.size(); c++) {
      auto& value = row.data[c];
      if (expanded) {
        auto& name = result.column_names[c];
        AppendField(name.c_str(), name.size(), true);
        buffer += separator;
      } else if (c > 0) {
        buffer += separator;
      }
      AppendField(value.GetData(), value.GetSize(), row.is_null[c]);
      if (expanded) {
        buffer += '\n';
      }
    }
    if (!expanded) {
      buffer += '\n';
    }
    out.Print(buffer);
  }

 private:
  void AppendField(const char* data, idx_t size, bool unambiguous) {
    const std::string_view field(data, size);
    const bool quote =
      separator == '\\' || separator == '.' || field == "\\." ||
      specials.In(field) ||
      (!unambiguous && field == std::string_view(null_value, null_size));
    if (!quote) {
      buffer.append(field);
      return;
    }
    const idx_t at = buffer.size();
    buffer.resize(at + field.size() + duckdb::CsvEscapes(field, '"', '"') + 2);
    duckdb::CsvWriteQuoted(&buffer[at], field, '"', '"');
  }

  bool expanded;
  char separator;
  duckdb::ByteSet specials;
};

}  // namespace

std::unique_ptr<ShellRenderer> CreatePsqlRenderer(ShellState& state) {
  auto expanded = state.psql_expanded == PsqlExpanded::ON;
  switch (state.psql_format) {
    case PsqlFormat::UNALIGNED:
      return std::make_unique<PsqlUnalignedRenderer>(state, expanded);
    case PsqlFormat::CSV:
      return std::make_unique<PsqlCsvRenderer>(state, expanded);
    default:
      return std::make_unique<PsqlAlignedRenderer>(state);
  }
}

}  // namespace duckdb_shell
