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

#include <list>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "server/session/result/box_renderer_context.hpp"
#include "server/session/result/column_data_collection_render_interface.hpp"

namespace duckdb {

enum class ValueRenderAlignment {
  LEFT,
  MIDDLE,
  RIGHT,
};
enum class RenderMode : uint8_t {
  ROWS,
  COLUMNS,
};

enum class ResultRenderType {
  LAYOUT,
  COLUMN_NAME,
  COLUMN_TYPE,
  VALUE,
  NULL_VALUE,
  FOOTER,
  STRING_LITERAL,
};

class BaseResultRenderer {
 public:
  BaseResultRenderer() : invalid_type(LogicalTypeId::INVALID) {}
  virtual ~BaseResultRenderer() = default;

  virtual void RenderLayout(std::string_view text) = 0;
  virtual void RenderColumnName(std::string_view text) = 0;
  virtual void RenderType(std::string_view text) = 0;
  virtual void RenderValue(std::string_view text, const LogicalType& type) = 0;
  virtual void RenderNull(std::string_view text, const LogicalType& type) = 0;
  virtual void RenderStringLiteral(std::string_view text,
                                   const LogicalType& type) {
    RenderValue(text, type);
  }
  virtual void RenderFooter(std::string_view text) = 0;

  BaseResultRenderer& operator<<(char c);
  BaseResultRenderer& operator<<(std::string_view val);

  void Render(ResultRenderType render_mode, std::string_view val);
  void SetResultTypes(std::vector<LogicalType> new_column_types) {
    column_types = std::move(new_column_types);
  }
  void SetValueColumn(optional_idx index);
  const LogicalType& GetValueType();

 private:
  std::vector<LogicalType> column_types;
  LogicalType invalid_type;
  optional_idx column_idx;
};

enum class LargeNumberRendering {
  NONE = 0,    // render all numbers as-is
  FOOTER = 1,  // if there is a single row, adds a second footer row with a
               // readable summarization of large numbers
  ALL = 2,     // renders all large numbers
};

struct BoxRendererConfig {
  // a max_width of 0 means we default to the terminal width
  idx_t max_width = 0;
  // the maximum amount of rows to render
  idx_t max_rows = 20;
  //! The maximum number of rows to analyze in order to determine column widths
  idx_t max_analyze_rows = (idx_t)-1;
  // the limit that is applied prior to rendering
  // if we are rendering exactly "limit" rows then a question mark is rendered
  // instead
  idx_t limit = 0;
  // the max col width determines the maximum size of a single column
  // note that the max col width is only used if the result does not fit on the
  // screen
  idx_t max_col_width = 20;
  //! how to render NULL values
  std::string null_value = "NULL";
  //! Decimal separator (if any)
  char decimal_separator = '\0';
  //! Thousand separator (if any)
  char thousand_separator = '\0';
  //! Whether or not to render row-wise or column-wise
  RenderMode render_mode = RenderMode::ROWS;
  //! How to render large numbers
  LargeNumberRendering large_number_rendering = LargeNumberRendering::NONE;
  //! Hidden rows hint
  std::string hidden_rows_hint;

  static constexpr const char* LTCORNER = "┌";
  static constexpr const char* RTCORNER = "┐";
  static constexpr const char* LDCORNER = "└";
  static constexpr const char* RDCORNER = "┘";

  static constexpr const char* MIDDLE = "┼";
  static constexpr const char* TMIDDLE = "┬";
  static constexpr const char* LMIDDLE = "├";
  static constexpr const char* RMIDDLE = "┤";
  static constexpr const char* DMIDDLE = "┴";

  static constexpr const char* VERTICAL = "│";
  static constexpr const char* HORIZONTAL = "─";

  static constexpr const char* DOTDOTDOT = "\u2026";
  static constexpr const char* DOT = "·";
  static constexpr idx_t DOTDOTDOT_LENGTH = 1;
};

struct BoxRendererState {
  virtual ~BoxRendererState() = default;

  virtual idx_t TotalRenderWidth() = 0;
  virtual void Render(BaseResultRenderer& ss) = 0;
};

class BoxRenderer {
 public:
  explicit BoxRenderer(BoxRendererConfig config_p = BoxRendererConfig())
    : config(std::move(config_p)) {}

  std::unique_ptr<BoxRendererState> Prepare(
    BoxRendererContext& context, const std::vector<std::string>& names,
    const ColumnDataCollectionRenderInterface& op);

  static std::string TryFormatLargeNumber(std::string_view numeric,
                                          char decimal_sep);
  static std::string TruncateValue(std::string_view value, idx_t column_width,
                                   idx_t& pos, idx_t& current_render_width);
  static std::string ShortenValue(std::string_view value, idx_t column_width,
                                  idx_t& render_width);

 private:
  //! The configuration used for rendering
  BoxRendererConfig config;
};

}  // namespace duckdb
