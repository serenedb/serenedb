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

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include "iresearch/utils/icu/utf8_grapheme.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_error_context.hpp"

namespace duckdb {

QueryErrorContext::QueryErrorContext(const ParsedExpression& expr)
  : query_location(expr.GetQueryLocation()) {}

std::string QueryErrorContext::Format(std::string_view query,
                                      std::string_view error_message,
                                      optional_idx error_loc,
                                      idx_t error_length,
                                      bool add_line_indicator) {
  static constexpr idx_t MAX_LINE_RENDER_WIDTH = 120;
  if (!error_loc.IsValid()) {
    // no location in query provided
    return std::string(error_message);
  }
  idx_t error_location = error_loc.GetIndex();
  if (error_location >= query.size()) {
    // out of bounds
    return std::string(error_message);
  }
  // count the line numbers until the error location
  // and set the start position as the first character of that line
  idx_t start_pos = 0;
  idx_t line_number = 1;
  for (idx_t i = 0; i < error_location; i++) {
    bool is_newline = false;
    switch (query[i]) {
      case '\r':
        if (i + 1 >= error_location || query[i + 1] != '\n') {
          // not \r\n
          is_newline = true;
        }
        break;
      case '\n':
        is_newline = true;
        break;
      default:
        break;
    }
    if (is_newline) {
      line_number++;
      start_pos = i + 1;
    }
  }
  // now find either the next newline token after the query, or find the end of
  // string this is the initial end position
  idx_t end_pos = query.size();
  for (idx_t i = error_location; i < query.size(); i++) {
    if (StringUtil::CharacterIsNewline(query[i])) {
      end_pos = i;
      break;
    }
  }
  // now start scanning from the start pos
  // we want to figure out the start and end pos of what we are going to render
  // we want to render at most 80 characters in total, with the error_location
  // located in the middle
  const char* buf = query.data() + start_pos;
  idx_t len = end_pos - start_pos;
  std::vector<idx_t> render_widths;
  std::vector<idx_t> positions;
  std::vector<idx_t> natural_break;
  if (irs::utf8_utils::IsValid(buf, len)) {
    // for unicode awareness, we traverse the graphemes of the current line and
    // keep track of their render widths and of their position in the string
    for (idx_t cpos = 0; cpos < len;) {
      auto char_render_width = irs::utf8_utils::CharRenderWidth(buf, len, cpos);
      positions.push_back(cpos);
      render_widths.push_back(char_render_width);
      natural_break.push_back(StringUtil::CharacterIsOperator(buf[cpos]) ||
                              absl::ascii_isspace(buf[cpos]));
      cpos = irs::utf8_utils::NextGraphemeBoundary(buf, len, cpos);
    }
  } else {  // LCOV_EXCL_START
    // invalid utf-8, we can't do much at this point
    // we just assume every character is a character, and every character has a
    // render width of 1
    for (idx_t cpos = 0; cpos < len; cpos++) {
      positions.push_back(cpos);
      render_widths.push_back(1);
      natural_break.push_back(StringUtil::CharacterIsOperator(buf[cpos]) ||
                              absl::ascii_isspace(buf[cpos]));
    }
  }  // LCOV_EXCL_STOP
  // now we want to find the (unicode aware) start and end position
  idx_t epos = 0;
  // start by finding the error location inside the array
  for (idx_t i = 0; i < positions.size(); i++) {
    if (positions[i] >= (error_location - start_pos)) {
      epos = i;
      break;
    }
  }
  bool truncate_beginning = false;
  bool truncate_end = false;
  idx_t spos = 0;
  // now we iterate backwards from the error location
  // we show max 60 render width before the error location
  idx_t error_line_start = start_pos;
  idx_t current_render_width = 0;
  for (idx_t i = epos; i > 0; i--) {
    current_render_width += render_widths[i];
    if (current_render_width >= MAX_LINE_RENDER_WIDTH / 2) {
      // we're exceeding the render width - truncate the beginning
      // try to break at a "nice" point (i.e. a space, bracket, etc)
      // try to find a natural break that is within 4 bytes of here
      idx_t start_scan = i > 4 ? i - 4 : 0;
      idx_t end_scan = std::min<idx_t>(i + 4, epos);
      for (idx_t k = start_scan; k < end_scan; k++) {
        if (natural_break[k]) {
          i = k;
          break;
        }
      }
      truncate_beginning = true;
      start_pos += positions[i];
      spos = i;
      break;
    }
  }
  // now do the same, but going forward
  current_render_width = 0;
  for (idx_t i = epos; i < positions.size(); i++) {
    current_render_width += render_widths[i];
    if (current_render_width >= MAX_LINE_RENDER_WIDTH / 2) {
      // we're exceeding the render width - truncate the end
      // try to break at a "nice" point (i.e. a space, bracket, etc)
      // try to find a natural break that is within 4 bytes of here
      idx_t start_scan = i > epos + 4 ? i - 4 : epos;
      idx_t end_scan = std::min<idx_t>(i + 4, positions.size());
      for (idx_t k = start_scan; k < end_scan; k++) {
        if (natural_break[k]) {
          i = k;
          break;
        }
      }
      truncate_end = true;
      end_pos = error_line_start + positions[i];
      break;
    }
  }
  std::string line_indicator;
  if (add_line_indicator) {
    line_indicator = absl::StrCat("LINE ", line_number, ": ");
  }
  const std::string_view begin_trunc = truncate_beginning ? "..." : "";
  const std::string_view end_trunc = truncate_end ? "..." : "";

  // get the render width of the error indicator (i.e. how many spaces we need
  // to insert before the ^)
  idx_t error_render_width = 0;
  for (idx_t i = spos; i < epos; i++) {
    error_render_width += render_widths[i];
  }
  error_render_width += line_indicator.size() + begin_trunc.size();

  // get the render width of the caret indicator, covering the full location
  // length (clamped to the visible line)
  idx_t caret_width = 0;
  idx_t error_end_in_line = (error_location - error_line_start) + error_length;
  idx_t display_end_in_line = end_pos - error_line_start;
  for (idx_t i = epos; i < positions.size(); i++) {
    if (positions[i] >= error_end_in_line ||
        positions[i] >= display_end_in_line) {
      break;
    }
    caret_width += render_widths[i];
  }
  if (caret_width == 0) {
    // always render at least one caret
    caret_width = 1;
  }

  // now first print the error message plus the current line (or a subset of the
  // line) print arrows pointing at the error location
  return absl::StrCat(error_message, "\n\n", line_indicator, begin_trunc,
                      query.substr(start_pos, end_pos - start_pos), end_trunc,
                      "\n", std::string(error_render_width, ' '),
                      std::string(caret_width, '^'));
}

}  // namespace duckdb
