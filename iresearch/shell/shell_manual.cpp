////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/shell/shell_manual.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <functional>
#include <ranges>

#include "iresearch/common/string_util.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/utf8_grapheme.hpp"

namespace duckdb_shell {

using duckdb::StringUtil;

namespace {

//----------------------------------------------------------------------------------------------------------------------
// Render-width + word-wrap helpers (UTF8-aware, ported from text_tree_renderer)
//----------------------------------------------------------------------------------------------------------------------

//! Visible display width, skipping ANSI escape sequences (ESC [ ... m) so that
//! syntax-highlighted text measures by its rendered width rather than its byte
//! content.
idx_t RenderLength(std::string_view str) {
  if (str.find('\033') == std::string_view::npos) {
    return irs::utf8_utils::RenderWidth(str);
  }
  std::string visible;
  visible.reserve(str.size());
  for (idx_t i = 0; i < str.size();) {
    if (str[i] == '\033' && i + 1 < str.size() && str[i + 1] == '[') {
      i += 2;
      while (i < str.size() && str[i] != 'm') {
        i++;
      }
      if (i < str.size()) {
        i++;  // skip the terminating 'm'
      }
      continue;
    }
    visible += str[i++];
  }
  return irs::utf8_utils::RenderWidth(visible);
}

std::string TruncateText(std::string_view text, idx_t max_width) {
  if (RenderLength(text) <= max_width) {
    return std::string(text);
  }
  if (max_width <= 1) {
    return "\xE2\x80\xA6";  // "..."
  }
  idx_t width = 0;
  idx_t end = 0;
  while (end < text.size()) {
    idx_t next = end + 1;
    while (next < text.size() && irs::utf8_utils::IsContinuation(text[next])) {
      next++;
    }
    auto char_width = RenderLength(text.substr(end, next - end));
    if (width + char_width > max_width - 1) {
      break;
    }
    width += char_width;
    end = next;
  }
  return absl::StrCat(text.substr(0, end), "\xE2\x80\xA6");
}

//! Word-wrap a single string across lines of `budget` display columns, breaking
//! at spaces.
std::vector<std::string> WordWrap(std::string_view text, idx_t budget) {
  if (budget < 2) {
    budget = 2;
  }
  std::vector<std::string> lines;
  std::string line;
  idx_t line_width = 0;
  std::string truncated;
  for (idx_t i = 0; i < text.size();) {
    idx_t j = i;
    while (j < text.size() && text[j] != ' ') {
      j++;
    }
    auto word = text.substr(i, j - i);
    i = j < text.size() ? j + 1 : j;
    if (word.empty()) {
      continue;
    }
    if (RenderLength(word) > budget) {
      truncated = TruncateText(word, budget);
      word = truncated;
    }
    idx_t word_width = RenderLength(word);
    idx_t needed = word_width + (line.empty() ? 0 : 1);
    if (line_width + needed <= budget) {
      absl::StrAppend(&line, line.empty() ? "" : " ", word);
      line_width += needed;
    } else {
      if (!line.empty()) {
        lines.push_back(std::move(line));
      }
      line = word;
      line_width = word_width;
    }
  }
  if (!line.empty() || lines.empty()) {
    lines.push_back(std::move(line));
  }
  return lines;
}

// Each indentation level is two spaces; content sits at one level.
constexpr idx_t INDENT = 2;

//----------------------------------------------------------------------------------------------------------------------
// Canvas
//----------------------------------------------------------------------------------------------------------------------

//! Accumulates the space-indented lines of the manual page (bodies word-wrapped
//! to `width`).
class Canvas {
 public:
  Canvas(idx_t width, ManualHighlighter highlight)
    : width(width), highlight(std::move(highlight)) {}

  //! A blank line.
  void Blank() { lines.emplace_back(); }

  //! A verbatim line indented `level` levels (section headings, schema-path
  //! labels).
  void Line(idx_t level, const std::string& text) {
    lines.push_back(absl::StrCat(std::string(level * INDENT, ' '), text));
  }

  //! A line centered within the span [indent, width]; widths ignore ANSI codes.
  void Centered(idx_t indent, const std::string& text) {
    idx_t avail = width > indent ? width - indent : 0;
    idx_t text_width = RenderLength(text);
    idx_t pad = avail > text_width ? (avail - text_width) / 2 : 0;
    lines.push_back(absl::StrCat(std::string(indent + pad, ' '), text));
  }

  //! A header row within [indent, width]: `left` flush-left, `center` centered,
  //! `right` flush-right, with at least `min_gap` spaces between segments.
  //! Emits + returns true when it fits.
  bool TryHeaderRow(idx_t indent, const std::string& left,
                    const std::string& center, const std::string& right,
                    idx_t min_gap) {
    idx_t avail = width > indent ? width - indent : 0;
    idx_t lw = RenderLength(left), cw = RenderLength(center),
          rw = RenderLength(right);
    if (cw >= avail || rw >= avail) {
      return false;
    }
    idx_t center_start = (avail - cw) / 2;
    idx_t right_start = avail - rw;
    if (center_start < lw + min_gap ||
        right_start < center_start + cw + min_gap) {
      return false;
    }
    lines.push_back(absl::StrCat(
      std::string(indent, ' '), left, std::string(center_start - lw, ' '),
      center, std::string(right_start - (center_start + cw), ' '), right));
    return true;
  }

  //! A word-wrapped body block, every line indented `level` levels.
  void Body(idx_t level, const std::string& text) {
    idx_t indent = level * INDENT;
    auto wrapped = WordWrap(text, Budget(indent));
    const std::string pad(indent, ' ');
    if (wrapped.empty()) {
      lines.push_back(pad);
      return;
    }
    irs::containers::ReserveMore(lines, wrapped.size());
    for (auto& chunk : wrapped) {
      lines.push_back(absl::StrCat(pad, chunk));
    }
  }

  //! A word-wrapped entry whose `marker` sits in the indent gap on the first
  //! line, with the text aligned at `level`; continuation lines are indented to
  //! `level`.
  void Item(idx_t level, const std::string& marker, const std::string& text) {
    idx_t indent = level * INDENT;
    auto wrapped = WordWrap(text, Budget(indent));
    if (wrapped.empty()) {
      wrapped.emplace_back();
    }
    lines.push_back(absl::StrCat(MarkerPrefix(level, marker), wrapped[0]));
    const std::string pad(indent, ' ');
    irs::containers::ReserveMore(lines, wrapped.size() - 1);
    for (idx_t i = 1; i < wrapped.size(); i++) {
      lines.push_back(absl::StrCat(pad, wrapped[i]));
    }
  }

  //! A line of syntax-highlighted content indented `level` levels, emitted
  //! verbatim (no wrapping) so it stays copy-pasteable.
  void Highlighted(idx_t level, std::string_view text) {
    if (highlight) {
      lines.push_back(absl::StrCat(std::string(level * INDENT, ' '),
                                   highlight(std::string(text))));
    } else {
      lines.push_back(absl::StrCat(std::string(level * INDENT, ' '), text));
    }
  }

  //! Highlighted content whose `marker` sits in the indent gap, with the text
  //! aligned at `level`.
  void HighlightedItem(idx_t level, std::string_view marker,
                       std::string_view text) {
    if (highlight) {
      lines.push_back(absl::StrCat(MarkerPrefix(level, marker),
                                   highlight(std::string(text))));
    } else {
      lines.push_back(absl::StrCat(MarkerPrefix(level, marker), text));
    }
  }

  //! Render the accumulated lines.
  std::string Render() const {
    return absl::StrJoin(lines, "",
                         [](std::string* out, const std::string& line) {
                           absl::StrAppend(out, line, "\n");
                         });
  }

 private:
  //! The first-line prefix for a marked entry: `marker` placed in the indent
  //! gap so the following text starts at `level` columns (short markers are
  //! padded, over-long markers push the text right).
  std::string MarkerPrefix(idx_t level, std::string_view marker) const {
    idx_t indent = level * INDENT;
    idx_t marker_indent = level >= 2 ? (level - 2) * INDENT : 0;
    const auto prefix_width = marker_indent + RenderLength(marker);
    return absl::StrCat(
      std::string(marker_indent, ' '), marker,
      std::string(prefix_width < indent ? indent - prefix_width : 0, ' '));
  }

  //! Word-wrap budget for content sitting at `indent` columns.
  idx_t Budget(idx_t indent) const {
    return width > indent + 4 ? width - indent : 4;
  }

 private:
  idx_t width;
  ManualHighlighter highlight;
  std::vector<std::string> lines;
};

//----------------------------------------------------------------------------------------------------------------------
// Grouping / deduplication
//----------------------------------------------------------------------------------------------------------------------

//! An item paired with the sequential number assigned to it (after grouping by
//! function type).
struct NumberedItem {
  idx_t number;
  const ManualItem& item;

  NumberedItem(idx_t number, const ManualItem& item)
    : number(number), item(item) {}
};

//! An ordered group of items that share identical content.
struct ContentGroup {
  //! signature numbers sharing this content, in ascending order
  std::vector<idx_t> numbers;
  //! the grouping key the members share
  std::string key;
  //! the group's first member, carrying the shared content
  //! (description/examples)
  const ManualItem& content;
};

//! Format a group's reference list, e.g. "1. 2. 3.". Runs of more than 5
//! consecutive numbers collapse to a "first-last." range. Each piece is a
//! space-separated, independently colored (via `colorize`) token so the list
//! can be word-wrapped safely.
std::string FormatRefs(
  const std::vector<idx_t>& numbers,
  const std::function<std::string(const std::string&)>& colorize) {
  std::string result;
  std::string_view separator;
  auto add_piece = [&](const std::string& piece) {
    if (colorize) {
      absl::StrAppend(&result, separator, colorize(piece));
    } else {
      absl::StrAppend(&result, separator, piece);
    }
    separator = " ";
  };
  for (idx_t i = 0; i < numbers.size();) {
    idx_t j = i;
    while (j + 1 < numbers.size() && numbers[j + 1] == numbers[j] + 1) {
      j++;
    }
    if (j - i + 1 > 5) {
      add_piece(absl::StrCat(numbers[i], "-", numbers[j], "."));
    } else {
      for (idx_t k = i; k <= j; k++) {
        add_piece(absl::StrCat(numbers[k], "."));
      }
    }
    i = j + 1;
  }
  return result;
}

//! Bucket items into content groups, preserving first-appearance order. `key`
//! returns the grouping key for an item (empty to skip it); the group's first
//! member carries the shared content.
std::vector<ContentGroup> GroupBy(
  const std::vector<NumberedItem>& items,
  const std::function<std::string(const ManualItem&)>& key) {
  std::vector<ContentGroup> groups;
  for (auto& entry : items) {
    std::string group_key = key(entry.item);
    if (group_key.empty()) {
      continue;
    }
    bool found = false;
    for (auto& group : groups) {
      if (group.key == group_key) {
        group.numbers.push_back(entry.number);
        found = true;
        break;
      }
    }
    if (!found) {
      groups.push_back({{entry.number}, std::move(group_key), entry.item});
    }
  }
  return groups;
}

//! Group items by their (identical) description text.
std::vector<ContentGroup> GroupByDescription(
  const std::vector<NumberedItem>& items) {
  return GroupBy(items,
                 [](const ManualItem& item) { return item.description; });
}

//! Group items by their (identical) example list, keyed on the joined examples.
std::vector<ContentGroup> GroupByExamples(
  const std::vector<NumberedItem>& items) {
  return GroupBy(items, [](const ManualItem& item) {
    // join with a separator that cannot appear inside a single example to key
    // the group
    return absl::StrJoin(item.examples, "\n\x01\n");
  });
}

//! Banner label for a raw function type, e.g. "scalar" -> "scalar function",
//! "table_macro" -> "table macro function".
std::string EntryTypeLabel(const std::string& function_type) {
  auto label =
    absl::StrReplaceAll(absl::StripSuffix(function_type, "_"), {{"_", " "}});
  if (label.empty()) {
    return "function";
  }
  label += " function";
  return label;
}

//! Build the printable signature string "name(a INTEGER, b VARCHAR, ...) ->
//! RETURN", coloring parameter names and (parameter/vararg/return) types with
//! the style's signature colors.
std::string BuildSignature(const ManualItem& item, const ManualStyle& style) {
  // color each whitespace-separated token independently so that word-wrapping a
  // multi-word type (e.g. "TIMESTAMP WITH TIME ZONE") keeps every wrapped
  // fragment self-contained
  auto colorize = [](std::string_view text, const std::string& color_on,
                     const std::string& color_off) -> std::string {
    if (color_on.empty() || text.empty()) {
      return std::string(text);
    }
    std::vector<std::string_view> tokens = absl::StrSplit(text, ' ');
    if (tokens.back().empty()) {
      tokens.pop_back();
    }
    return absl::StrJoin(tokens, " ",
                         [&](std::string* out, std::string_view token) {
                           absl::StrAppend(out, color_on, token, color_off);
                         });
  };

  const auto parameters = absl::StrJoin(
    std::views::iota(size_t{0}, item.parameter_types.size()), ", ",
    [&](std::string* out, size_t i) {
      const bool named =
        i < item.parameters.size() && !item.parameters[i].empty();
      // macros have no declared parameter types, so only append a type when one
      // is present
      const bool typed = !item.parameter_types[i].empty();
      absl::StrAppend(
        out,
        named
          ? colorize(item.parameters[i], style.param_on, style.param_off)
          : colorize(absl::StrCat("col", i), style.param_on, style.param_off),
        typed ? " " : "",
        typed ? colorize(item.parameter_types[i], style.type_on, style.type_off)
              : std::string());
    });
  const bool has_varargs = !item.varargs.empty();
  const bool has_return = !item.return_type.empty();
  return absl::StrCat(
    item.function_name, "(", parameters,
    has_varargs && !item.parameter_types.empty() ? ", " : "",
    has_varargs ? colorize(item.varargs, style.type_on, style.type_off)
                : std::string(),
    has_varargs ? "..." : "", ")", has_return ? " -> " : "",
    has_return ? colorize(item.return_type, style.type_on, style.type_off)
               : std::string());
}

}  // namespace

std::string RenderManualPage(const std::vector<ManualItem>& items,
                             idx_t content_width, const ManualStyle& style,
                             const ManualHighlighter& highlighter) {
  if (content_width < 24) {
    content_width = 24;
  }
  Canvas canvas(content_width, highlighter);

  // reference markers, rules and the counter are colored with the (gray) layout
  // color
  auto color_ref = [&](std::string_view text) -> std::string {
    return style.layout_on.empty()
             ? std::string(text)
             : absl::StrCat(style.layout_on, text, style.layout_off);
  };
  // a signature/reference marker "n." (gray); MarkerPrefix pads the following
  // content into alignment, leaving room for multi-digit numbers
  auto marker = [&](idx_t n) { return color_ref(absl::StrCat(n, ".")); };
  // section headings are upper-cased and emphasized (white + bold)
  auto heading = [&](std::string_view text) -> std::string {
    if (style.heading_on.empty()) {
      return absl::AsciiStrToUpper(text);
    }
    return absl::StrCat(style.heading_on, absl::AsciiStrToUpper(text),
                        style.heading_off);
  };
  // the banner entry name is emphasized (white + bold) but kept in its real
  // case
  auto title = [&](std::string_view text) -> std::string {
    return style.heading_on.empty()
             ? std::string(text)
             : absl::StrCat(style.heading_on, text, style.heading_off);
  };
  // header schema path / entry type styling (white)
  auto path_label = [&](std::string_view text) -> std::string {
    return style.path_on.empty()
             ? std::string(text)
             : absl::StrCat(style.path_on, text, style.path_off);
  };

  // header rules and content are inset one level
  idx_t rule_indent = INDENT;
  idx_t rule_width =
    content_width > rule_indent ? content_width - rule_indent : 0;

  // split the items into frames, one per distinct (name, schema path, function
  // type), in first- appearance order; each frame is rendered as its own
  // self-contained manual entry
  struct Frame {
    std::string function_name;
    std::string schema_path;
    std::string function_type;
    std::vector<std::reference_wrapper<const ManualItem>> items;
  };
  std::vector<Frame> frames;
  for (auto& item : items) {
    Frame* target = nullptr;
    for (auto& frame : frames) {
      if (frame.function_name == item.function_name &&
          frame.schema_path == item.schema_path &&
          frame.function_type == item.function_type) {
        target = &frame;
        break;
      }
    }
    if (!target) {
      frames.push_back(
        {item.function_name, item.schema_path, item.function_type, {}});
      target = &frames.back();
    }
    target->items.emplace_back(item);
  }

  // each frame opens with a full-width "─" rule that, when several entries are
  // shown, embeds a centered "n / total" position counter
  bool multiple = frames.size() > 1;
  auto frame_rule = [&](idx_t index) {
    const std::string counter =
      multiple ? absl::StrCat(" ", index + 1, " / ", frames.size(), " ")
               : std::string();
    if (!counter.empty() && counter.size() + 2 <= rule_width) {
      idx_t left = (rule_width - counter.size()) / 2;
      idx_t right = rule_width - counter.size() - left;
      return absl::StrCat(std::string(rule_indent, ' '),
                          color_ref(absl::StrCat(
                            StringUtil::Repeat("\xE2\x94\x80", left), counter,
                            StringUtil::Repeat("\xE2\x94\x80", right))));
    }
    return absl::StrCat(
      std::string(rule_indent, ' '),
      color_ref(StringUtil::Repeat("\xE2\x94\x80", rule_width)));
  };

  for (idx_t f = 0; f < frames.size(); f++) {
    auto& frame = frames[f];

    // frame header: a rule (with a "n / total" counter when several entries are
    // shown) above the schema path (left), entry name (centered) and entry type
    // (right); stacked+centered if too wide
    std::string header_path = path_label(frame.schema_path);
    std::string header_name = title(frame.function_name);
    std::string header_type = path_label(EntryTypeLabel(frame.function_type));
    canvas.Line(0, frame_rule(f));
    if (!canvas.TryHeaderRow(rule_indent, header_path, header_name, header_type,
                             4)) {
      canvas.Centered(rule_indent, header_path);
      canvas.Centered(rule_indent, header_name);
      canvas.Centered(rule_indent, header_type);
    }
    canvas.Blank();

    // number this frame's items; group descriptions/examples so numbering can
    // react to them
    std::vector<NumberedItem> numbered;
    numbered.reserve(frame.items.size());
    for (const auto& item : frame.items) {
      numbered.emplace_back(numbered.size() + 1, item);
    }
    auto description_groups = GroupByDescription(numbered);
    auto example_groups = GroupByExamples(numbered);
    // a single group covering every item applies to all of them, so its
    // reference is redundant
    auto covers_all = [&](const std::vector<ContentGroup>& groups) {
      return groups.size() == 1 && groups[0].numbers.size() == numbered.size();
    };
    bool description_refs =
      !description_groups.empty() && !covers_all(description_groups);
    bool example_refs = !example_groups.empty() && !covers_all(example_groups);
    // the "n." markers only earn their place when a description/example
    // references specific items
    bool show_numbers =
      numbered.size() > 1 && (description_refs || example_refs);

    // the "n." marker sits at level 2 (4 cols) and content aligns at level 4 (8
    // cols); a multi- reference group lists its numbers on their own line (also
    // level 2), aligned with the marker

    // Signatures; the "n." marker sits in the indent gap on the first line
    canvas.Line(1, heading("Signature"));
    canvas.Blank();
    for (auto& entry : numbered) {
      // the signature is already colored structurally by BuildSignature; do not
      // re-highlight it
      auto signature = BuildSignature(entry.item, style);
      if (show_numbers) {
        canvas.Item(4, marker(entry.number), signature);
      } else {
        canvas.Body(4, signature);
      }
      canvas.Blank();
    }

    // Descriptions: a single-reference group carries its "n." marker inline;
    // multiple references are listed on their own line above the body
    if (!description_groups.empty()) {
      canvas.Line(1, heading("Description"));
      canvas.Blank();
      for (auto& group : description_groups) {
        auto& description = group.content.description;
        if (!description_refs) {
          canvas.Body(4, description);
        } else if (group.numbers.size() == 1) {
          canvas.Item(4, marker(group.numbers[0]), description);
        } else {
          canvas.Body(2, FormatRefs(group.numbers, color_ref));
          canvas.Blank();
          canvas.Body(4, description);
        }
        canvas.Blank();
      }
    }

    // Examples: same referencing, over verbatim (syntax-highlighted) SQL that
    // stays copy-pasteable
    if (!example_groups.empty()) {
      canvas.Line(1, heading("Examples"));
      canvas.Blank();
      for (auto& group : example_groups) {
        auto& examples = group.content.examples;
        bool inline_ref = example_refs && group.numbers.size() == 1;
        if (example_refs && group.numbers.size() > 1) {
          canvas.Body(2, FormatRefs(group.numbers, color_ref));
          canvas.Blank();
        }
        bool first_line = true;
        for (idx_t e = 0; e < examples.size(); e++) {
          if (e > 0) {
            canvas.Blank();
          }
          std::vector<std::string_view> physical_lines =
            absl::StrSplit(examples[e], '\n');
          if (physical_lines.back().empty()) {
            physical_lines.pop_back();
          }
          for (auto physical : physical_lines) {
            if (inline_ref && first_line) {
              canvas.HighlightedItem(4, marker(group.numbers[0]), physical);
            } else {
              canvas.Highlighted(4, physical);
            }
            first_line = false;
          }
        }
        canvas.Blank();
      }
    }
  }

  return canvas.Render();
}

}  // namespace duckdb_shell
