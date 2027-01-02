////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <span>
#include <string_view>

#include "iresearch/runtime/log/storage.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "server/session/result/table_layout.hpp"
#include "server/shell/highlight.hpp"
#include "server/shell/state.hpp"

namespace duckdb_shell {

struct ShellState;
struct RenderingResultIterator;

struct ResultMetadata {
  explicit ResultMetadata(duckdb::QueryResult& result);
  explicit ResultMetadata(duckdb::QueryResultStream<>& stream);
  ResultMetadata(std::span<const duckdb::Identifier> names,
                 std::span<const duckdb::LogicalType> result_types);

  std::vector<std::string> column_names;
  std::vector<duckdb::LogicalType> types;

  idx_t ColumnCount() const { return column_names.size(); }
};

struct RowData {
  std::vector<duckdb::string_t> data;
  std::vector<bool> is_null;
  idx_t row_index = 0;
};

struct RenderingQueryResult {
  RenderingQueryResult(duckdb::QueryResult& result, ShellRenderer& renderer)
    : result(result), renderer(renderer), metadata(result) {}
  RenderingQueryResult(duckdb::QueryResultStream<>& stream,
                       ShellRenderer& renderer)
    : stream(stream), renderer(renderer), metadata(stream) {}

  //! The retained result, or null when the rows come from a stream
  duckdb::optional_ptr<duckdb::QueryResult> result;
  //! The stream the rows come from, or null when they come from a retained
  //! result
  duckdb::optional_ptr<duckdb::QueryResultStream<>> stream;
  ShellRenderer& renderer;
  ResultMetadata metadata;
  std::vector<std::unique_ptr<duckdb::DataChunk>> chunks;
  bool exhausted_result = false;
  idx_t loaded_row_count = 0;

  idx_t ColumnCount() const { return metadata.ColumnCount(); }
  bool TryConvertChunk();
  //! Runs the result to completion without rendering it. Stops early on an
  //! interrupt
  void Drain(ShellState& state);
  //! Whether the query failed while its rows were streamed: Fetch then returns
  //! null, like a clean end
  bool HasError() const { return stream && stream->HasError(); }
  bool FailedBeforeFirstRow();

 public:
  RenderingResultIterator begin();  // NOLINT: match stl API
  RenderingResultIterator end();    // NOLINT: match stl API
};

struct PrintStream {
 public:
  explicit PrintStream(ShellState& state) : state(state) {}
  virtual ~PrintStream() = default;

  virtual void Print(std::string_view text) { state.Print(text); }
  virtual void SetBinaryMode() { state.SetBinaryMode(); }
  virtual void SetTextMode() { state.SetTextMode(); }
  virtual bool SupportsHighlight() { return true; }

  // Print a complete SQL statement, applying syntax highlighting when the
  // output stream supports it
  void PrintSQL(std::string sql);

  void PrintDashes(idx_t N) { Print(std::string(N, '-')); }

 public:
  ShellState& state;
};

class ShellRenderer {
 public:
  explicit ShellRenderer(ShellState& state)
    : state(state),
      show_header(state.showHeader),
      col_sep(state.colSeparator),
      row_sep(state.rowSeparator) {}
  virtual ~ShellRenderer() = default;

  ShellState& state;
  bool show_header;
  bool automatic_pager = true;
  std::string col_sep;
  std::string row_sep;

 public:
  virtual SuccessState RenderQueryResult(PrintStream& out, ShellState& state,
                                         RenderingQueryResult& result);
  virtual void RemoveRenderLimits() {}
  virtual void Analyze(RenderingQueryResult& result) {}
  virtual void RenderHeader(PrintStream& out, ResultMetadata& result) {}
  virtual void RenderRow(PrintStream& out, ResultMetadata& result,
                         RowData& row) {}
  virtual void RenderFooter(PrintStream& out, ResultMetadata& result) {}
  virtual const char* NullValue() { return state.nullValue.c_str(); }
  virtual bool RequireMaterializedResult() const = 0;
  virtual bool ShouldUsePager(RenderingQueryResult& result,
                              PagerMode global_mode) = 0;
  virtual std::unique_ptr<duckdb::DataChunk> ConvertChunk(
    duckdb::DataChunk& chunk);
  virtual bool HasConvertValue() { return false; }
  virtual bool ShouldConvertValue(const char* value, idx_t str_len) {
    return false;
  }
  virtual std::string ConvertValue(const char* value, idx_t str_len) {
    return std::string(value, str_len);
  }

 protected:
  std::unique_ptr<duckdb::DataChunk> CastColumns(
    duckdb::DataChunk& chunk, std::span<const duckdb::LogicalType> types);
};

class ColumnRenderer : public ShellRenderer {
 public:
  ColumnRenderer(ShellState& state, const duckdb::LineStyle& line_style)
    : ShellRenderer(state), line_style(line_style) {}

  void Analyze(RenderingQueryResult& result) override;
  void RenderRow(PrintStream& out, ResultMetadata& result,
                 RowData& row) override;

  bool RequireMaterializedResult() const override { return true; }
  bool ShouldUsePager(RenderingQueryResult& result,
                      PagerMode global_mode) override;

 protected:
  duckdb::ValueRenderAlignment ValueAlignment(idx_t c) const {
    return right_align[c] ? duckdb::ValueRenderAlignment::RIGHT
                          : duckdb::ValueRenderAlignment::LEFT;
  }
  void StartCell(idx_t c) {
    text_line += c == 0 ? line_style.start : line_style.separator;
  }
  void AppendCell(idx_t c, std::string_view text,
                  duckdb::ValueRenderAlignment alignment);
  void PrintLine(PrintStream& out);
  void PrintRule(PrintStream& out, const duckdb::LineStyle& style,
                 std::string_view line, idx_t padding);
  void RenderCenteredNames(PrintStream& out, const ResultMetadata& result);

  duckdb::LineStyle line_style;
  std::vector<idx_t> column_width;
  std::vector<bool> right_align;
  std::string text_line;
};

class RowRenderer : public ShellRenderer {
 public:
  explicit RowRenderer(ShellState& state) : ShellRenderer(state) {}

 public:
  void RenderHeader(PrintStream& out, ResultMetadata& result) override {}
  bool RequireMaterializedResult() const override { return false; }
  bool ShouldUsePager(RenderingQueryResult& result,
                      PagerMode global_mode) override;
};

std::unique_ptr<ShellRenderer> CreatePsqlRenderer(ShellState& state);

class ShellLogStorage final : public duckdb::LogStorage {
 public:
  explicit ShellLogStorage(ShellState& state)
    : _highlight{state}, _start{duckdb::TimePoint::Tick()} {}

  void Write(const duckdb::LogEntry& entry) final;

 private:
  ShellHighlight _highlight;
  duckdb::TimePoint _start;
  irs::containers::FlatHashSet<std::string> _printed;
};

}  // namespace duckdb_shell
