////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2024-2026 Teague Sterling
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb-markdown/LICENSE
///
/// Copyright holder is Teague Sterling
////////////////////////////////////////////////////////////////////////////////

#include "server/function/scalar/markdown/block_functions.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/str_split.h"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/formats/markdown/document.hpp"
#include "server/formats/markdown/types.hpp"
#include "server/formats/markdown/vector_writer.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/markdown/block_vocabulary.hpp"

namespace duckdb {

static const JSONNode* ReadJson(JSONTreeParser& parser,
                                std::string_view content) {
  if (content.empty()) {
    return nullptr;
  }
  JSONParseError error;
  return parser.ParseBorrowed(content.data(), content.size(), error);
}

static void AppendBlockquote(std::string& result, std::string_view text) {
  if (text.empty()) {
    result += ">\n";
  }
  std::string_view line;
  size_t line_position = 0;
  while (markdown_utils::NextLine(text, line_position, line)) {
    absl::StrAppend(&result, line.empty() ? ">" : "> ", line, "\n");
  }
  result += '\n';
}

// Claims in this file about ANOTHER repository's behaviour carry a date and,
// where they came from someone else, the label RELAYED. A reason has no expiry
// and no attribution unless it is given one: two comments here were true when
// written and wrong within the day -- one measured and then outlived by a spec
// change, one accurately reported and then restated without its provenance.
// Neither was careless, so "be more careful" would not have prevented either.
// A date and a source are actionable; a better sentence is not.

// The md_block vocabulary, consumed from md_block_utils as a submodule.
// Spelling these as constants rather than string literals is what makes a
// renamed or removed element type a compile error here instead of output that
// silently stops matching.
using Vocab = MdBlockVocabulary;

// Maximum Pandoc inline-nesting depth walked by ExtractPandocTextFromVal.
// Guards against unbounded recursion (stack overflow) on adversarially nested
// JSON. Sized so the guard is REACHABLE, which at 1000 it was not.
static constexpr int MAX_PANDOC_DEPTH = 200;

//===--------------------------------------------------------------------===//
// Helper Functions
//===--------------------------------------------------------------------===//

static int ParseIntAttribute(const char* name, std::string_view value) {
  int32_t result;
  const char* end = value.data() + value.size();
  if (!FastInteger(value.data(), value.size(), end, result)) {
    throw InvalidInputException("md_block attribute %s is not an integer: '%s'",
                                name, value);
  }
  return result;
}

std::string_view MdBlockFunctions::GetAttribute(
  const MdBlockAttributes& attributes, std::string_view key) {
  for (idx_t i = 0; i < attributes.count; i++) {
    if (attributes.entries[i].first == key) {
      return attributes.entries[i].second;
    }
  }
  return {};
}

static int32_t HeadingLevel(const MdBlockAttributes& attributes,
                            int32_t level) {
  const auto attribute =
    MdBlockFunctions::GetAttribute(attributes, Vocab::ATTR_HEADING_LEVEL);
  if (!attribute.empty()) {
    level = ParseIntAttribute(Vocab::ATTR_HEADING_LEVEL, attribute);
  } else if (level <= 0 || level > 6) {
    level = 1;
  }
  return std::min(std::max(level, 1), 6);
}

static std::string_view ViewOf(const string_t& value) {
  return std::string_view(value.GetData(), value.GetSize());
}

MdBlockLists::MdBlockLists(const Vector& lists)
  : blocks(ListVector::GetChild(lists), ListVector::GetListSize(lists)) {
  lists.ToUnifiedFormat(format);
}

MdBlockReader::MdBlockReader(const Vector& blocks, idx_t count) : views(count) {
  if (count == 0 ||
      StructType::GetChildCount(blocks.GetType()) <= Vocab::ELEMENT_ORDER_IDX) {
    return;
  }
  RecursiveUnifiedVectorFormat format;
  Vector::RecursiveToUnifiedFormat(blocks, format);
  auto& fields = format.children;
  auto field_text = [&](idx_t field, idx_t row, std::string_view& out) {
    auto& data = fields[field].unified;
    const auto idx = data.sel->get_index(row);
    if (data.validity.RowIsValid(idx)) {
      out = ViewOf(UnifiedVectorFormat::GetData<string_t>(data)[idx]);
      return true;
    }
    return false;
  };
  auto& map = fields[Vocab::ATTRIBUTES_IDX];
  const bool has_map =
    map.children.size() == 1 && map.children[0].children.size() == 2;
  if (has_map) {
    idx_t total = 0;
    for (idx_t row = 0; row < count; row++) {
      const auto idx = map.unified.sel->get_index(row);
      if (map.unified.validity.RowIsValid(idx)) {
        total +=
          UnifiedVectorFormat::GetData<list_entry_t>(map.unified)[idx].length;
      }
    }
    attributes.reserve(total);
  }
  for (idx_t row = 0; row < count; row++) {
    auto& view = views[row];
    const auto idx = format.unified.sel->get_index(row);
    if (!format.unified.validity.RowIsValid(idx)) {
      continue;
    }
    view.valid = true;
    field_text(Vocab::KIND_IDX, row, view.kind);
    field_text(Vocab::ELEMENT_TYPE_IDX, row, view.element_type);
    field_text(Vocab::CONTENT_IDX, row, view.content);
    if (!field_text(Vocab::ENCODING_IDX, row, view.encoding)) {
      view.encoding = Vocab::ENCODING_TEXT;
    }
    auto& levels = fields[Vocab::LEVEL_IDX].unified;
    const auto level_idx = levels.sel->get_index(row);
    if (levels.validity.RowIsValid(level_idx)) {
      view.level = UnifiedVectorFormat::GetData<int32_t>(levels)[level_idx];
      view.has_level = true;
    }
    if (!has_map) {
      continue;
    }
    const auto begin = attributes.size();
    ForEachMdBlockAttribute(map, row,
                            [&](std::string_view key, std::string_view value) {
                              attributes.emplace_back(key, value);
                            });
    view.attributes.entries = attributes.data() + begin;
    view.attributes.count = attributes.size() - begin;
  }
}

std::vector<std::string> MdBlockFunctions::ParseJsonListItems(
  const JSONNode* root) {
  std::vector<std::string> items;
  if (!root) {
    return items;
  }
  if (root->type == JSONValueType::ARRAY) {
    for (auto& val : root->Elements()) {
      if (val.type == JSONValueType::STRING) {
        items.emplace_back(val.GetString());
      }
    }
  }
  return items;
}

void MdBlockFunctions::ParseJsonTable(
  const JSONNode* root, std::vector<std::string>& headers,
  std::vector<std::vector<std::string>>& rows) {
  if (!root) {
    return;
  }
  if (root->type == JSONValueType::OBJECT) {
    auto headers_val = root->Get("headers");
    if (!headers_val || headers_val->type != JSONValueType::ARRAY) {
      return;
    }
    for (auto& val : headers_val->Elements()) {
      if (val.type == JSONValueType::STRING) {
        headers.emplace_back(val.GetString());
      }
    }

    auto rows_val = root->Get("rows");
    if (rows_val && rows_val->type == JSONValueType::ARRAY) {
      for (auto& row_val : rows_val->Elements()) {
        if (row_val.type == JSONValueType::ARRAY) {
          std::vector<std::string> row;
          for (auto& cell_val : row_val.Elements()) {
            if (cell_val.type == JSONValueType::STRING) {
              row.emplace_back(cell_val.GetString());
            }
          }
          if (!row.empty()) {
            rows.push_back(std::move(row));
          }
        }
      }
    }
  }
}

static void AppendPandocText(std::string& out, const JSONNode* val, int depth) {
  if (!val) {
    return;
  }
  if (depth > MAX_PANDOC_DEPTH) {
    throw InvalidInputException(
      "Pandoc inline nesting exceeds maximum supported depth (%d)",
      MAX_PANDOC_DEPTH);
  }
  if (val->type == JSONValueType::STRING) {
    out += val->GetString();
    return;
  }
  if (val->type == JSONValueType::ARRAY) {
    for (auto& item : val->Elements()) {
      // Counts toward depth like every other recursion. It did not used to,
      // which meant nested ARRAYS added stack frames the guard never saw: no
      // value of MAX_PANDOC_DEPTH could bound them, and deep-enough array
      // nesting crashed the process instead of throwing (measured: 100000
      // levels segfaulted on an 8 MB stack while the same depth in objects
      // threw cleanly).
      AppendPandocText(out, &item, depth + 1);
    }
    return;
  }
  if (val->type != JSONValueType::OBJECT) {
    return;
  }
  auto t_val = val->Get("t");
  if (!t_val || t_val->type != JSONValueType::STRING) {
    return;
  }
  auto t = t_val->GetString();
  t = t.substr(0, t.find('\0'));
  auto c_val = val->Get("c");

  auto wrap = [&](std::string_view marker) {
    out += marker;
    AppendPandocText(out, c_val, depth + 1);
    out += marker;
  };
  auto second_string = [&]() -> const JSONNode* {
    if (c_val && c_val->type == JSONValueType::ARRAY && c_val->size >= 2) {
      auto str = c_val->Get(1);
      if (str && str->type == JSONValueType::STRING) {
        return str;
      }
    }
    return nullptr;
  };
  if (t == "Str") {
    if (c_val && c_val->type == JSONValueType::STRING) {
      out += markdown_utils::EscapeMarkdownText(
        c_val->GetString(), out.empty() || out.back() == '\n');
    }
  } else if (t == "Space" || t == "SoftBreak") {
    out += " ";
  } else if (t == "LineBreak") {
    out += "\n";
  } else if (t == "Strong") {
    wrap("**");
  } else if (t == "Emph") {
    wrap("*");
  } else if (t == "Strikeout") {
    wrap("~~");
  } else if (t == "Superscript") {
    wrap("^");
  } else if (t == "Subscript") {
    wrap("~");
  } else if (t == "Code") {
    if (auto code_str = second_string()) {
      markdown_utils::AppendCodeSpan(out, code_str->GetString());
    }
  } else if (t == "Math") {
    if (auto math_str = second_string()) {
      absl::StrAppend(&out, "$", math_str->GetString(), "$");
    }
  } else if (t == "Link" || t == "Image") {
    if (c_val && c_val->type == JSONValueType::ARRAY && c_val->size >= 3) {
      auto target = c_val->Get(2);
      auto target_string = [&](idx_t at) -> std::string_view {
        if (!target || target->type != JSONValueType::ARRAY ||
            at >= target->size) {
          return {};
        }
        auto str = target->Get(at);
        return str && str->type == JSONValueType::STRING ? str->GetString()
                                                         : std::string_view();
      };
      std::string label;
      AppendPandocText(label, c_val->Get(1), depth + 1);
      if (t == "Image") {
        markdown_utils::AppendImage(out, label, target_string(0),
                                    target_string(1));
      } else {
        markdown_utils::AppendLink(out, label, target_string(0),
                                   target_string(1));
      }
    }
  } else if (t == "Span") {
    if (c_val && c_val->type == JSONValueType::ARRAY && c_val->size >= 2) {
      AppendPandocText(out, c_val->Get(1), depth + 1);
    }
  } else if (t == "Plain" || t == "Para" || t == "SmallCaps" || t == "Quoted" ||
             t == "Cite") {
    AppendPandocText(out, c_val, depth + 1);
  }
}

static std::string ExtractPandocTextFromVal(const JSONNode* val, int depth) {
  std::string result;
  AppendPandocText(result, val, depth);
  return result;
}

// Pandoc list JSON. BulletList is [[block,...], ...]; OrderedList wraps the
// same item array in [[start, style, delim], [...]]. Neither is the ["a", "b"]
// shape ParseJsonListItems reads, so a real producer's list parsed to nothing
// and the items were dropped without a trace. Sets `start` only for the ordered
// form, so an explicit start attribute keeps precedence for the legacy shape.
static bool ParsePandocListItems(const JSONNode* root,
                                 std::vector<std::string>& items, int& start,
                                 bool start_from_attribute) {
  if (!root) {
    return false;
  }
  auto item_array = root;
  if (root->type == JSONValueType::ARRAY && root->size == 2) {
    auto first = root->Get(0);
    auto second = root->Get(1);
    // The ordered form is distinguishable because its leading triple starts
    // with the list's first number; a bullet list's first item is an array of
    // block objects.
    if (first->type == JSONValueType::ARRAY && first->size == 3 &&
        first->Get(0)->IsInteger() && second->type == JSONValueType::ARRAY) {
      if (!start_from_attribute) {
        start = static_cast<int>(first->Get(0)->signed_integer);
      }
      item_array = second;
    }
  }
  if (item_array->type == JSONValueType::ARRAY) {
    for (auto& item : item_array->Elements()) {
      std::string text = ExtractPandocTextFromVal(&item, 0);
      if (!text.empty()) {
        items.push_back(std::move(text));
      }
    }
  }
  return !items.empty();
}

// Flatten a Pandoc block array to text, keeping paragraph breaks between the
// top-level blocks. Returns "" when the content is not a Pandoc block array, so
// callers can fall back rather than replace real content with nothing.
static std::string ExtractPandocBlocksText(JSONTreeParser& parser,
                                           std::string_view content) {
  if (content.empty()) {
    return "";
  }
  auto root = ReadJson(parser, content);
  if (!root) {
    return "";
  }
  std::string result;
  if (root->type == JSONValueType::ARRAY) {
    for (auto& block : root->Elements()) {
      std::string text = ExtractPandocTextFromVal(&block, 0);
      if (text.empty()) {
        continue;
      }
      absl::StrAppend(&result, result.empty() ? "" : "\n\n", text);
    }
  }
  return result;
}

// Pandoc DefinitionList JSON: [ [ [term inlines], [ [def blocks], ... ] ], ...
// ]. Definitions are lists of blocks; ExtractPandocTextFromVal already flattens
// Para and Plain, so a multi-block definition concatenates rather than being
// lost.
static bool ParseDefinitionList(
  JSONTreeParser& parser, std::string_view content,
  std::vector<std::pair<std::string, std::vector<std::string>>>& entries) {
  if (content.empty()) {
    return false;
  }
  auto root = ReadJson(parser, content);
  if (!root) {
    return false;
  }
  if (root->type == JSONValueType::ARRAY) {
    for (auto& entry : root->Elements()) {
      if (entry.type != JSONValueType::ARRAY || entry.size < 2) {
        continue;
      }
      std::string term = ExtractPandocTextFromVal(entry.Get(0), 0);
      std::vector<std::string> definitions;
      auto def_list = entry.Get(1);
      if (def_list->type == JSONValueType::ARRAY) {
        for (auto& def : def_list->Elements()) {
          std::string text = ExtractPandocTextFromVal(&def, 0);
          if (!text.empty()) {
            definitions.push_back(std::move(text));
          }
        }
      }
      entries.emplace_back(std::move(term), std::move(definitions));
    }
  }
  return !entries.empty();
}

// Make a string safe to sit inside an HTML comment: "--" terminates one early,
// so a source_type from an untrusted document must not be able to close it.
static std::string SanitizeForHtmlComment(std::string_view text) {
  std::string safe;
  safe.reserve(text.size());
  for (char c : text) {
    if (c == '\n' || c == '\r') {
      safe += ' ';
    } else if (c == '-' && !safe.empty() && safe.back() == '-') {
      continue;
    } else {
      safe += c;
    }
  }
  return safe;
}

bool MdBlockFunctions::IsPandocTableFormat(const JSONNode* root) {
  if (!root) {
    return false;
  }
  bool is_table = false;
  if (root->type == JSONValueType::ARRAY) {
    size_t sz = root->size;
    if (sz == 5 || sz == 6) {
      auto e1 = root->Get(1);
      if (e1 && e1->type == JSONValueType::ARRAY && e1->size > 0) {
        auto first = e1->Get(0);
        if (first && first->type == JSONValueType::OBJECT) {
          auto t = first->Get("t");
          if (t && t->type == JSONValueType::STRING &&
              absl::StartsWith(t->GetString(), "Align")) {
            is_table = true;
          }
        }
      }
      if (!is_table && sz == 6) {
        auto e2 = root->Get(2);
        if (e2 && e2->type == JSONValueType::ARRAY) {
          is_table = true;
        }
      }
    }
  }
  return is_table;
}

static std::string ExtractPandocCellText(const JSONNode* cell_val) {
  if (!cell_val) {
    return "";
  }
  return ExtractPandocTextFromVal(cell_val, 0);
}

void MdBlockFunctions::ParsePandocTable(
  const JSONNode* root, std::vector<std::string>& headers,
  std::vector<std::vector<std::string>>& rows) {
  if (!root) {
    return;
  }
  if (root->type != JSONValueType::ARRAY) {
    return;
  }

  size_t root_size = root->size;

  if (root_size == 5) {
    // Legacy format: [caption, alignments, widths, headers, rows]
    auto headers_arr = root->Get(3);
    if (headers_arr && headers_arr->type == JSONValueType::ARRAY) {
      irs::containers::ReserveMore(headers, headers_arr->size);
      for (auto& cell : headers_arr->Elements()) {
        headers.push_back(ExtractPandocCellText(&cell));
      }
    }

    auto rows_arr = root->Get(4);
    if (rows_arr && rows_arr->type == JSONValueType::ARRAY) {
      while (rows_arr->size == 1) {
        auto first_row = rows_arr->Get(0);
        if (!first_row || first_row->type != JSONValueType::ARRAY) {
          break;
        }
        auto first_elem = first_row->Get(0);
        if (!first_elem || first_elem->type != JSONValueType::ARRAY) {
          break;
        }
        auto first_inner = first_elem->Get(0);
        if (!first_inner || first_inner->type != JSONValueType::ARRAY) {
          break;
        }
        rows_arr = first_row;
      }

      for (auto& row : rows_arr->Elements()) {
        if (row.type == JSONValueType::ARRAY) {
          std::vector<std::string> r;
          r.reserve(row.size);
          for (auto& cell : row.Elements()) {
            r.push_back(ExtractPandocCellText(&cell));
          }
          if (!r.empty()) {
            rows.push_back(std::move(r));
          }
        }
      }
    }
  } else if (root_size >= 6) {
    // Modern format: [attr, caption, colspec, tableHead, tableBodies,
    // tableFoot]
    auto table_head = root->Get(3);
    if (table_head && table_head->type == JSONValueType::ARRAY &&
        table_head->size >= 2) {
      auto head_rows = table_head->Get(1);
      if (head_rows && head_rows->type == JSONValueType::ARRAY) {
        for (auto& head_row : head_rows->Elements()) {
          if (head_row.type == JSONValueType::ARRAY && head_row.size >= 2) {
            auto cells = head_row.Get(1);
            if (cells && cells->type == JSONValueType::ARRAY) {
              for (auto& cell : cells->Elements()) {
                if (cell.type == JSONValueType::ARRAY && cell.size >= 5) {
                  auto blocks = cell.Get(4);
                  headers.push_back(ExtractPandocCellText(blocks));
                } else {
                  headers.push_back(ExtractPandocCellText(&cell));
                }
              }
            }
          }
        }
      }
    }

    auto table_bodies = root->Get(4);
    if (table_bodies && table_bodies->type == JSONValueType::ARRAY) {
      for (auto& body : table_bodies->Elements()) {
        if (body.type == JSONValueType::ARRAY && body.size >= 4) {
          auto body_rows = body.Get(3);
          if (body_rows && body_rows->type == JSONValueType::ARRAY) {
            for (auto& row : body_rows->Elements()) {
              if (row.type == JSONValueType::ARRAY && row.size >= 2) {
                auto cells = row.Get(1);
                if (cells && cells->type == JSONValueType::ARRAY) {
                  std::vector<std::string> r;
                  for (auto& cell : cells->Elements()) {
                    if (cell.type == JSONValueType::ARRAY && cell.size >= 5) {
                      auto blocks = cell.Get(4);
                      r.push_back(ExtractPandocCellText(blocks));
                    } else {
                      r.push_back(ExtractPandocCellText(&cell));
                    }
                  }
                  if (!r.empty()) {
                    rows.push_back(std::move(r));
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  if (headers.empty() && !rows.empty()) {
    headers = rows[0];
    rows.erase(rows.begin());
  }
}

//===--------------------------------------------------------------------===//
// RenderInlineElementToMarkdown (helper for inline elements)
//===--------------------------------------------------------------------===//

// Escape the characters that would otherwise be re-parsed as markup.
//
// cmark DECODES backslash escapes into plain text -- `\\#` becomes a text node
// holding `#` -- so a writer that emits text verbatim loses the escape and the
// document changes meaning on the next parse:
//
//   \\# not a heading   pass 1: paragraph      pass 2: HEADING
//   a \\*x\\* b          pass 1: 0 italics     pass 2: 1 italic
//
// Only characters that can BEGIN a construct are escaped, and `#` only where a
// heading could actually start. Escaping more would be safe for meaning and
// worse for the bytes: prose containing an ordinary `*` would grow a backslash
// that was never in the source.

namespace {

std::string_view OwnTextToMarkdown(const MdBlockView& block, bool line_start,
                                   std::string& escaped) {
  const bool is_text = block.element_type == Vocab::INLINE_TEXT;
  const bool holds_text = is_text ||
                          block.element_type == Vocab::INLINE_IMAGE ||
                          block.element_type == Vocab::TYPE_HEADING;
  if (!holds_text ||
      (!block.encoding.empty() && block.encoding != Vocab::ENCODING_TEXT) ||
      markdown_utils::IsPlainMarkdown(block.content, is_text && line_start)) {
    return block.content;
  }
  escaped = block.element_type == Vocab::INLINE_IMAGE
              ? markdown_utils::EscapeMarkdownLabel(block.content)
              : markdown_utils::EscapeMarkdownText(block.content,
                                                   is_text && line_start);
  return escaped;
}

idx_t EmphasisWidth(std::string_view element_type) {
  if (element_type == Vocab::INLINE_BOLD || element_type == "strong") {
    return 2;
  }
  return element_type == Vocab::INLINE_ITALIC || element_type == "emphasis" ||
             element_type == "em"
           ? 1
           : 0;
}

bool IsHardBreak(std::string_view element_type) {
  return element_type == Vocab::INLINE_LINEBREAK || element_type == "br";
}

bool IsBlankInline(const MdBlockView& element) {
  return element.kind == Vocab::KIND_INLINE &&
         (IsHardBreak(element.element_type) ||
          element.element_type == Vocab::INLINE_SOFTBREAK ||
          element.element_type == Vocab::INLINE_SPACE);
}

bool HasItalicEdge(std::string_view content) {
  const auto text_begin = content.find_first_not_of('*');
  if (text_begin == std::string_view::npos) {
    return false;
  }
  const auto text_end = content.find_last_not_of('*');
  const auto after_text =
    content.size() - text_end - 1 - idx_t(content[text_end] == '\\');
  return text_begin % 2 == 1 ||
         (text_end + 1 < content.size() && after_text % 2 == 1);
}

bool CanUseUnderscores(std::string_view before, MdBlockSpan after) {
  const auto is_word_byte = [](char c) {
    return absl::ascii_isalnum(c) || !absl::ascii_isascii(c);
  };
  if (!before.empty() && is_word_byte(before.back())) {
    return false;
  }
  if (after.empty() || after.front().element_type != Vocab::INLINE_TEXT ||
      after.front().content.empty()) {
    return true;
  }
  return !is_word_byte(after.front().content.front());
}

void UseUnderscores(std::string& out, idx_t at, idx_t width) {
  out.replace(at, width, width, '_');
  out.replace(out.size() - width, width, width, '_');
}

}  // namespace

void MdBlockFunctions::RenderInlineElementToMarkdown(
  std::string& out, std::string_view element_type, std::string_view content,
  const MdBlockAttributes& attributes) {
  if (element_type == Vocab::INLINE_LINK) {
    // [text](href "title")
    markdown_utils::AppendLink(out, content, GetAttribute(attributes, "href"),
                               GetAttribute(attributes, "title"));
  } else if (element_type == Vocab::INLINE_IMAGE) {
    // ![alt](src "title")
    markdown_utils::AppendImage(out, content, GetAttribute(attributes, "src"),
                                GetAttribute(attributes, "title"));
  } else if (const auto width = EmphasisWidth(element_type)) {
    // *text* or **text**
    const auto marker =
      std::string_view("**").substr(0, content.empty() ? 0 : width);
    absl::StrAppend(&out, marker, content, marker);
  } else if (element_type == Vocab::INLINE_CODE) {
    // `text` - inline code
    markdown_utils::AppendCodeSpan(out, content);
  } else if (element_type == Vocab::INLINE_TEXT) {
    out += content;
  } else if (element_type == Vocab::INLINE_SPACE) {
    // Word separator
    out += " ";
  } else if (element_type == Vocab::INLINE_SOFTBREAK) {
    // Soft line break
    out += "\n";
  } else if (IsHardBreak(element_type)) {
    // Hard line break
    out += "  \n";
  } else if (element_type == Vocab::INLINE_STRIKETHROUGH ||
             element_type == "del") {
    // ~~text~~
    absl::StrAppend(&out, "~~", content, "~~");
  } else if (element_type == Vocab::INLINE_SUPERSCRIPT ||
             element_type == "sup") {
    // ^text^
    absl::StrAppend(&out, "^", content, "^");
  } else if (element_type == Vocab::INLINE_SUBSCRIPT || element_type == "sub") {
    // ~text~
    absl::StrAppend(&out, "~", content, "~");
  } else if (element_type == Vocab::INLINE_UNDERLINE) {
    // <u>text</u> (no standard markdown, use HTML)
    absl::StrAppend(&out, "<u>", content, "</u>");
  } else if (element_type == Vocab::INLINE_SMALLCAPS) {
    // No standard markdown for small caps, use span with style
    absl::StrAppend(&out, "<span style=\"font-variant: small-caps\">", content,
                    "</span>");
  } else if (element_type == Vocab::INLINE_MATH) {
    // $text$ for inline, $$text$$ for display
    const std::string_view mark =
      GetAttribute(attributes, "display") == "block" ? "$$" : "$";
    absl::StrAppend(&out, mark, content, mark);
  } else if (element_type == Vocab::INLINE_RAW) {
    // Raw content as-is
    out += content;
  } else if (element_type == Vocab::INLINE_QUOTED) {
    // Quoted text
    const std::string_view quote =
      GetAttribute(attributes, "quote_type") == "single" ? "'" : "\"";
    absl::StrAppend(&out, quote, content, quote);
  } else if (element_type == Vocab::INLINE_CITE) {
    // Citation [@key]
    const auto key = GetAttribute(attributes, "key");
    if (key.empty()) {
      out += content;
    } else {
      absl::StrAppend(&out, "[@", key, "]");
    }
  } else if (element_type == Vocab::INLINE_NOTE) {
    // Footnote [^note]
    absl::StrAppend(&out, "[^", content, "]");
  } else if (element_type == Vocab::INLINE_SPAN) {
    // Generic span - just output content
    out += content;
  } else if (element_type == Vocab::INLINE_GENERIC) {
    // The inline backstop for a construct outside this vocabulary. Unlike its
    // block counterpart it carries no content of its own -- the text is in its
    // children, which reach us as `content` -- so passing it through loses only
    // the wrapper identity, not the words. A comment would interrupt the prose
    // it sits inside, so this is deliberately quieter than the block case.
    out += content;
  } else {
    // Unknown inline type - output as plain text
    out += content;
  }
}

//===--------------------------------------------------------------------===//
// RenderBlockElementToMarkdown (helper for block elements)
//===--------------------------------------------------------------------===//

// Several branches below accept an HTML-flavoured alias beside the canonical
// vocabulary name -- "em"/"emphasis" for italic, "strong" for bold, "del" for
// strikethrough, and so on.
//
// MEASURED 2026-08-31 against md_block_utils spec 6.1, because this was
// previously described here and to other consumers
// as "legacy names this extension's own parser emits", and that is false: it
// emits none of them. Nor does md_block_utils, nor webbed -- webbed MAPS the
// HTML tags `em`/`strong`/`del` onto the canonical names and carries the same
// accepting aliases in its own writer, so two consumers hold identical
// leniency that no observed producer exercises.
//
// Kept rather than deleted: accepting an alias costs nothing and removing one
// can only break a producer nobody here has looked at. But it is defensive
// acceptance, not compatibility with anything known, and the difference
// matters if someone later reasons from its presence.

void MdBlockFunctions::RenderBlockElementToMarkdown(
  std::string& out, JSONTreeParser& parser, std::string_view element_type,
  std::string_view content, int32_t level, std::string_view encoding,
  const MdBlockAttributes& attributes) {
  if (element_type == "frontmatter" || element_type == Vocab::TYPE_METADATA) {
    // The FENCE follows the encoding: `+++` for TOML, `---` otherwise. Writing
    // `---` around a TOML body is a worse failure than not recognising TOML at
    // all -- the bytes then parse cleanly as the wrong format instead of
    // failing loudly, and the round-trip silently relabels a Hugo document.
    const std::string_view fence =
      (encoding == Vocab::ENCODING_TOML) ? "+++" : "---";
    absl::StrAppend(&out, fence, "\n", content, "\n", fence, "\n\n");
  } else if (element_type == Vocab::TYPE_HEADING) {
    markdown_utils::AppendHeading(
      out, NumericCast<idx_t>(HeadingLevel(attributes, level)), content);
  } else if (element_type == Vocab::TYPE_PLAIN) {
    // Pandoc's Plain: a text run with NO paragraph semantics, so no blank line
    // after it. That single newline is the entire difference between a tight
    // list item and a loose one on the way out (#60) -- a `plain` followed by a
    // sublist renders `- a\n  - b`, while a `paragraph` in the same position
    // renders `- a\n\n  - b`, which is a loose list.
    //
    // Spacing is NOT where tightness lives. A `plain` renders with the same
    // blank line as a paragraph, because at top level or beside a caption it
    // must not merge with what follows -- `x\nnext` is one paragraph in
    // CommonMark. Tightness is decided in the LIST ITEM below, which is the
    // only place that knows whether the run and its sibling belong to a tight
    // list.
    //
    // The first attempt put the single newline here and guarded the merge in
    // the range renderer. That guard could not work: several branches emit and
    // `continue` before reaching it, and the caption branch is one of them.
    absl::StrAppend(&out, content, "\n\n");
  } else if (element_type == Vocab::TYPE_PARAGRAPH) {
    // Plain paragraph
    absl::StrAppend(&out, content, "\n\n");
  } else if (element_type == Vocab::TYPE_CODE) {
    auto info = GetAttribute(attributes, "info_string");
    if (info.empty()) {
      info = GetAttribute(attributes, "language");
    }
    markdown_utils::AppendCodeBlock(out, info, content);
  } else if (element_type == Vocab::TYPE_BLOCKQUOTE) {
    // Block quote - add > prefix to each line.
    // Producers emit the quote's blocks as a Pandoc array rather than as text
    // (the released md_block_utils and its main both do), and prefixing that
    // verbatim put raw AST into the document behind a '>'.
    std::string_view source = content;
    std::string extracted;
    if (encoding == Vocab::ENCODING_JSON) {
      extracted = ExtractPandocBlocksText(parser, content);
      if (!extracted.empty()) {
        source = extracted;
      }
    }
    AppendBlockquote(out, source);
  } else if (element_type == Vocab::TYPE_LIST) {
    // List - content is JSON encoded
    if (encoding == "json" && content.length() > 2 && content[0] == '[') {
      // `list_type` is CANONICAL for orderedness; `ordered` is a legacy
      // alias. A boolean cannot grow, and the type set already wants values
      // -- definition and navigation lists -- that `ordered=false` can only
      // say a list is not. Both producers emit both names, so this decides
      // only which one wins when they disagree.
      const auto list_type = GetAttribute(attributes, Vocab::ATTR_LIST_TYPE);
      const bool ordered =
        !list_type.empty()
          ? (list_type == Vocab::LIST_TYPE_ORDERED)
          : (GetAttribute(attributes, Vocab::ATTR_ORDERED_LEGACY) == "true");
      int start = 1;
      const auto start_str = GetAttribute(attributes, "start");
      const bool start_from_attribute = !start_str.empty();
      if (start_from_attribute) {
        start = ParseIntAttribute("start", start_str);
      }

      const auto root = ReadJson(parser, content);
      auto items = ParseJsonListItems(root);
      if (items.empty()) {
        ParsePandocListItems(root, items, start, start_from_attribute);
      }
      int item_num = start;
      for (const auto& item : items) {
        absl::StrAppend(&out, ordered ? absl::StrCat(item_num++) : "-",
                        ordered ? ". " : " ", item, "\n");
      }
      out += "\n";
    } else {
      absl::StrAppend(&out, content, "\n\n");
    }
  } else if (element_type == Vocab::TYPE_TABLE) {
    // Table - content is JSON encoded
    std::vector<std::string> headers;
    std::vector<std::vector<std::string>> rows;
    bool parsed = false;

    if (encoding == "json") {
      const auto root = ReadJson(parser, content);
      // Try standard {"headers": [...], "rows": [...]} format first
      if (content.find("\"headers\"") != std::string_view::npos) {
        ParseJsonTable(root, headers, rows);
        parsed = !headers.empty() || !rows.empty();
      }
      // Try Pandoc table format if standard format didn't work
      if (!parsed && IsPandocTableFormat(root)) {
        ParsePandocTable(root, headers, rows);
        parsed = !headers.empty() || !rows.empty();
      }
    }

    if (parsed && (!headers.empty() || !rows.empty())) {
      for (const auto& row : rows) {
        headers.resize(std::max(headers.size(), row.size()));
      }
      std::vector<std::string> alignments;
      markdown_utils::RestoreTableFormatting(
        GetAttribute(attributes, markdown_utils::kTableMarkdown), headers, rows,
        alignments);
      if (const auto alignment =
            GetAttribute(attributes, markdown_utils::kTableAlignment);
          !alignment.empty()) {
        alignments = absl::StrSplit(alignment, ',');
      }
      absl::StrAppend(
        &out, markdown_utils::TableToMarkdown(headers, rows, alignments), "\n");
    } else {
      absl::StrAppend(&out, content, "\n\n");
    }
  } else if (element_type == Vocab::TYPE_HR) {
    out += "---\n\n";
  } else if (element_type == Vocab::TYPE_LIST_ITEM) {
    // List item - render with bullet prefix
    // Check if ordered from attributes
    bool ordered =
      GetAttribute(attributes, Vocab::ATTR_ORDERED_LEGACY) == "true";
    const auto item_num = GetAttribute(attributes, "item_number");
    if (ordered && !item_num.empty()) {
      absl::StrAppend(&out, item_num, ". ", content, "\n");
    } else {
      absl::StrAppend(&out, "- ", content, "\n");
    }
  } else if (element_type == Vocab::TYPE_IMAGE) {
    // Image: ![alt](src "title")
    // Fall back to content as alt text if alt attribute is empty
    const auto alt =
      markdown_utils::EscapeMarkdownLabel(GetAttribute(attributes, "alt"));
    markdown_utils::AppendImage(
      out, alt.empty() ? content : std::string_view(alt),
      GetAttribute(attributes, "src"), GetAttribute(attributes, "title"));
    out += "\n\n";
  } else if (element_type == Vocab::TYPE_RAW || element_type == "html" ||
             element_type == "md:html_block") {
    // Raw content - output as-is
    absl::StrAppend(&out, content, "\n\n");
  } else if (element_type == Vocab::TYPE_DIV ||
             element_type == Vocab::TYPE_SECTION ||
             element_type == Vocab::TYPE_FIGURE ||
             element_type == Vocab::TYPE_CAPTION) {
    // A container's children are usually its content, and they render
    // themselves -- so the marker emits nothing and no stray blank line.
    //
    // But a container whose only child is a text run carries that text in its
    // OWN content (spec 6.0), so dropping content unconditionally lost it. The
    // same rule had list_item dropping the text of every tight item; fixing it
    // only there left this in four more places, which is why the sentinel
    // sweep found them and a round trip never could.
    if (content.empty()) {
      return;
    }
    if (element_type == Vocab::TYPE_CAPTION) {
      // Marked as a caption, as the scoped form is.
      absl::StrAppend(&out, "*", content, "*\n\n");
    } else {
      absl::StrAppend(&out, content, "\n\n");
    }
  } else if (element_type == Vocab::TYPE_LINEBLOCK) {
    // Preserved line breaks. Markdown has no line-block syntax, and a bare
    // newline inside a paragraph is a soft break that collapses to a space --
    // so terminate each line with a hard break instead.
    std::string_view line;
    size_t line_position = 0;
    std::string breaks;
    while (markdown_utils::NextLine(content, line_position, line)) {
      // Trailing whitespace is stripped before the break is re-added: a rich
      // line block arrives as a rendered inline run whose `linebreak`
      // children have ALREADY emitted "  \n", and joining that again gave
      // four trailing spaces. A plain-text one has none to strip, so it is
      // unaffected.
      while (!line.empty() && (line.back() == ' ' || line.back() == '\t')) {
        line.remove_suffix(1);
      }
      const bool is_blank = line.empty() || line == "\\";
      if (!is_blank) {
        absl::StrAppend(&out, breaks, line);
        breaks.clear();
      }
      breaks += is_blank ? "\\\n" : "  \n";
    }
    out += "\n\n";
  } else if (element_type == Vocab::TYPE_DEFLIST) {
    // Definition list (Markdown Extra / Pandoc syntax).
    //
    // GATED ON encoding, like blockquote, list and table. It was not, and that
    // made deflist the one block type whose content was reinterpreted as Pandoc
    // JSON whatever the producer declared -- so a deflist saying
    // encoding='text' whose text happened to parse as [[[term],[defs]],...] was
    // silently replaced by the extracted text instead of emitted as written
    // (#77).
    //
    // The gate matches the PRODUCER's own contract rather than being our
    // invention: md_block_utils checks the same thing before treating a deflist
    // as Pandoc (pandoc_block_convert.cpp:1941-42 and :2484-85, both
    // `... == BlockTypes::TYPE_DEFLIST && GetElementStringField(...) ==
    // BlockTypes::ENCODING_JSON`). So nothing a real producer emits stops being
    // interpreted; only content that was never claimed to be JSON does.
    //
    // Nothing OUR reader emits is affected: cmark does not parse definition
    // lists, so TYPE_DEFLIST only ever arrives from an external producer --
    // verified, we have exactly one mention of it and it is this consuming
    // branch.
    std::vector<std::pair<std::string, std::vector<std::string>>> entries;
    if (encoding == Vocab::ENCODING_JSON &&
        ParseDefinitionList(parser, content, entries)) {
      for (const auto& [term, definitions] : entries) {
        absl::StrAppend(&out, term, "\n");
        for (const auto& definition : definitions) {
          absl::StrAppend(&out, ": ", definition, "\n");
        }
        out += "\n";
      }
    } else {
      absl::StrAppend(&out, content, "\n\n");
    }
  } else if (element_type == Vocab::TYPE_PAGE) {
    // A physical pagination boundary, carrying no content. Markdown has no
    // page-break syntax, and a `---` here would read as a thematic break (or,
    // at the top of a document, as frontmatter delimiters), so leave the same
    // kind of greppable trace `generic` does rather than lose the boundary.
    const std::string page_number =
      SanitizeForHtmlComment(GetAttribute(attributes, "page_number"));
    if (page_number.empty()) {
      out += "<!-- page break -->\n\n";
    } else {
      absl::StrAppend(&out, "<!-- page break: ", page_number, " -->\n\n");
    }
  } else if (element_type == Vocab::TYPE_GENERIC) {
    // "Structurally valid, type not in this vocabulary." The content is a
    // verbatim source fragment that would be noise in a markdown document, but
    // dropping it silently is what `generic` exists to prevent -- so name the
    // construct and leave a trace a reader can grep for.
    const std::string source_type =
      SanitizeForHtmlComment(GetAttribute(attributes, Vocab::ATTR_SOURCE_TYPE));
    if (source_type.empty()) {
      out += "<!-- unsupported block -->\n\n";
    } else {
      absl::StrAppend(&out, "<!-- unsupported block: ", source_type,
                      " -->\n\n");
    }
  } else {
    // Unknown block type - output content as paragraph
    absl::StrAppend(&out, content, "\n\n");
  }
}

//===--------------------------------------------------------------------===//
// RenderMdBlockToMarkdown (unified block/inline rendering)
//===--------------------------------------------------------------------===//

void MdBlockFunctions::RenderMdBlockToMarkdown(
  std::string& out, JSONTreeParser& parser, std::string_view kind,
  std::string_view element_type, std::string_view content, int32_t level,
  std::string_view encoding, const MdBlockAttributes& attributes) {
  if (kind == Vocab::KIND_BLOCK) {
    // Delegate to block rendering
    RenderBlockElementToMarkdown(out, parser, element_type, content, level,
                                 encoding, attributes);
  } else if (kind == Vocab::KIND_INLINE) {
    // Use inline rendering
    RenderInlineElementToMarkdown(out, element_type, content, attributes);
  } else {
    // Unknown kind - try to guess based on element_type
    // Block types
    if (element_type == Vocab::TYPE_HEADING ||
        element_type == Vocab::TYPE_PARAGRAPH ||
        element_type == Vocab::TYPE_BLOCKQUOTE ||
        element_type == Vocab::TYPE_LIST || element_type == Vocab::TYPE_TABLE ||
        element_type == Vocab::TYPE_HR ||
        element_type == Vocab::TYPE_METADATA || element_type == "frontmatter" ||
        element_type == Vocab::TYPE_CODE || element_type == Vocab::TYPE_IMAGE) {
      RenderBlockElementToMarkdown(out, parser, element_type, content, level,
                                   encoding, attributes);
      return;
    }
    // Assume inline otherwise
    RenderInlineElementToMarkdown(out, element_type, content, attributes);
  }
}

//===--------------------------------------------------------------------===//
// Kind filtering (md_block `kind` is an open discriminator)
//===--------------------------------------------------------------------===//

// Whether a block renders the content it is given. Three declared block types
// do not: `hr` and `page_break` are rules with no content slot, and `generic`
// deliberately emits a naming comment instead of a foreign-format fragment.
//
// This matters because a block ABSORBS the inline run that follows it.
// Absorbing into a type that then discards the result does not merely lose
// formatting, it DELETES the run: `hr` followed by "Section two" rendered the
// rule and dropped the sentence. The old COPY path got this right by accident,
// one element at a time, and routing it through this renderer is what surfaced
// it.
//
// Kept as an explicit set rather than derived, because "does this branch use
// its argument" is not a question the code can ask itself. The set is verified
// empirically in scripts/check_conformance.py against EVERY declared type, so a
// new content-discarding type fails there rather than silently eating a run.
static bool BlockAbsorbsInlineRun(std::string_view element_type) {
  return !(element_type == Vocab::TYPE_HR || element_type == Vocab::TYPE_PAGE ||
           element_type == Vocab::TYPE_GENERIC);
}

static std::string_view MdBlockKind(const MdBlockView& block) {
  return block.kind;
}

// `level` is structural nesting DEPTH, so a top-level element has depth 1 and
// records NULL because it is not nested. Reading NULL as 0 also makes a scope
// walk work, but it puts a top-level element one level shallower than its
// siblings that do carry a level, so an element at level 1 next to one at NULL
// reads as its child rather than its sibling.
static constexpr int32_t DUCK_BLOCK_TOP_LEVEL = 1;

static int32_t MdBlockLevel(const MdBlockView& block) {
  return block.has_level ? block.level : DUCK_BLOCK_TOP_LEVEL;
}

// `kind` gained a third value ('value', carrying document metadata) after this
// writer was written, and more may follow. Allowlist what we know how to
// render: a blocklist ("not inline, so it must be a block") turns every future
// kind into body prose, which is how document titles ended up appended to
// documents. An empty kind is legacy data and keeps its element_type-based
// guess.
static bool IsRenderableKind(std::string_view kind) {
  return kind.empty() || kind == Vocab::KIND_BLOCK ||
         kind == Vocab::KIND_INLINE;
}

// A non-renderable element's children must go with it. Metadata nests by level
// exactly as block containers do -- the scope runs from the marker to the first
// element back at its own level -- and those children are ordinary kinds:
// MetaInlines carries kind='inline' children, MetaBlocks carries kind='block'
// ones. Skipping only the marker leaves them to render as stray prose.
// Returns the index just past the scope opened at `marker_index`, never past
// `end`.
static idx_t SkipElementScope(MdBlockSpan children, idx_t marker_index,
                              idx_t end) {
  const int32_t scope_level = MdBlockLevel(children[marker_index]);
  idx_t i = marker_index + 1;
  while (i < end && MdBlockLevel(children[i]) > scope_level) {
    i++;
  }
  return i;
}

// Caption scopes are rendered by recursing into the range they open. Each level
// consumes at least one element, so depth is bounded by the list length --
// which an adversarial document controls. Past this depth a caption is treated
// as a plain container: its children still render, just without the emphasis.
static constexpr int MAX_DUCK_BLOCK_NESTING = 64;

//===--------------------------------------------------------------------===//
// RenderMdBlocksToMarkdown (list of md_blocks)
//===--------------------------------------------------------------------===//

static std::string_view MdBlockElementType(const MdBlockView& block) {
  return block.element_type;
}

// Read an element's own content, for the walk. Absent is spelled two ways --
// the builders write NULL, the Pandoc reader writes an empty string.
static std::string MdBlockContent(const MdBlockView& block) {
  return std::string(block.content);
}

static std::string_view GetAttributeOf(const MdBlockView& block
                                         ABSL_ATTRIBUTE_LIFETIME_BOUND,
                                       std::string_view key) {
  return MdBlockFunctions::GetAttribute(block.attributes, key);
}

// Ordered-list markers. Pandoc carries the style and delimiter separately from
// the number, so a list starting at iii) round-trips as iii) rather than 3.
static std::string RomanNumeral(int n, bool upper) {
  static const int values[] = {1000, 900, 500, 400, 100, 90, 50,
                               40,   10,  9,   5,   4,   1};
  static const char* lower[] = {"m",  "cm", "d",  "cd", "c",  "xc", "l",
                                "xl", "x",  "ix", "v",  "iv", "i"};
  static const char* upper_s[] = {"M",  "CM", "D",  "CD", "C",  "XC", "L",
                                  "XL", "X",  "IX", "V",  "IV", "I"};
  std::string out;
  for (size_t i = 0; i < 13 && n > 0; i++) {
    while (n >= values[i]) {
      out += upper ? upper_s[i] : lower[i];
      n -= values[i];
    }
  }
  return out;
}

static std::string AlphaNumeral(int n, bool upper) {
  std::string out;
  while (n > 0) {
    const int rem = (n - 1) % 26;
    out.insert(out.begin(), static_cast<char>((upper ? 'A' : 'a') + rem));
    n = (n - 1) / 26;
  }
  return out;
}

static std::string FormatListMarker(int number, std::string_view style,
                                    char delimiter) {
  const std::string_view suffix = delimiter == ')' ? ") " : ". ";
  const int counted = std::max(number, 1);
  if (style == "LowerRoman") {
    return absl::StrCat(RomanNumeral(counted, false), suffix);
  } else if (style == "UpperRoman") {
    return absl::StrCat(RomanNumeral(counted, true), suffix);
  } else if (style == "LowerAlpha") {
    return absl::StrCat(AlphaNumeral(counted, false), suffix);
  } else if (style == "UpperAlpha") {
    return absl::StrCat(AlphaNumeral(counted, true), suffix);
  }
  // Decimal, Example, DefaultStyle, and anything this build does not know.
  return absl::StrCat(std::max(number, 0), suffix);
}

namespace {

bool NeedsBlankLine(std::string_view previous_type, const MdBlockView& block) {
  const auto type = block.element_type;
  if (previous_type == "html" || previous_type == Vocab::TYPE_RAW) {
    return true;
  }
  if (type == Vocab::TYPE_PLAIN) {
    return previous_type != Vocab::TYPE_HEADING &&
           previous_type != Vocab::TYPE_CODE && previous_type != Vocab::TYPE_HR;
  }
  if (type == Vocab::TYPE_LIST) {
    const auto start = GetAttributeOf(block, "start");
    return previous_type == Vocab::TYPE_LIST ||
           (!start.empty() && start != "1");
  }
  return previous_type == type &&
         (type == Vocab::TYPE_BLOCKQUOTE || type == Vocab::TYPE_TABLE);
}

}  // namespace

// Prefix the first line with `marker` and indent the rest to line up under it.
// Blank lines stay genuinely blank rather than becoming trailing whitespace.
static std::string IndentContinuation(std::string_view text,
                                      std::string_view marker) {
  const std::string pad(marker.size(), ' ');
  std::string out;
  std::string_view line;
  size_t line_position = 0;
  bool first = true;
  while (markdown_utils::NextLine(text, line_position, line)) {
    const std::string_view line_prefix = first          ? marker
                                         : line.empty() ? std::string_view{}
                                                        : pad;
    first = false;
    absl::StrAppend(&out, line_prefix, line, "\n");
  }
  if (first) {
    // Nothing to indent; still emit the marker so the item is not lost.
    absl::StrAppend(&out, marker, "\n");
  }
  return out;
}

enum class MdBlockPlace : uint8_t {
  Page,
  TightItem,
  Line,
};

// Render [begin, end) of a md_block list. Recursive, because a `caption` has to
// be rendered as a unit before it can be decorated -- markdown has no caption
// syntax, so the alternative is prose no reader can tell from body text.
static std::string RenderMdBlockRange(JSONTreeParser& parser,
                                      MdBlockSpan list_children, idx_t begin,
                                      idx_t end, int depth,
                                      MdBlockPlace place = MdBlockPlace::Page) {
  static constexpr idx_t MARKUP_SIZE = 4;
  idx_t size = 0;
  for (const auto& block : list_children.subspan(begin, end - begin)) {
    size += block.content.size() + MARKUP_SIZE;
  }
  std::string result;
  result.reserve(size);
  std::string_view previous_type;
  idx_t previous_list_end = end;
  char previous_list_marker = '\0';
  bool last_was_inline = false;
  bool after_asterisks = false;
  idx_t next_text = begin;
  const auto text_follows = [&](idx_t from) {
    next_text = std::max(next_text, from);
    while (next_text < end && IsBlankInline(list_children[next_text])) {
      next_text++;
    }
    return next_text < end &&
           MdBlockKind(list_children[next_text]) == Vocab::KIND_INLINE;
  };

  for (idx_t i = begin; i < end;) {
    const auto& block_value = list_children[i];
    if (!block_value.valid) {
      i++;
      continue;
    }

    const std::string_view kind = block_value.kind;

    // Metadata and any future kind are not document content; drop the whole
    // scope.
    if (!IsRenderableKind(kind)) {
      i = SkipElementScope(list_children, i, end);
      continue;
    }
    const std::string_view element_type = block_value.element_type;
    std::string_view content = block_value.content;
    std::string rendered;
    const int32_t level = block_value.level;
    const std::string_view encoding = block_value.encoding;
    const auto& attributes = block_value.attributes;
    if (place == MdBlockPlace::TightItem && kind == Vocab::KIND_BLOCK &&
        result.ends_with("\n\n") &&
        !NeedsBlankLine(previous_type, block_value)) {
      result.pop_back();
    }
    previous_type = element_type;

    // Spec 1.2 made `list` and `blockquote` structural: the container carries
    // no content of its own and its blocks follow as children by level. The
    // older shape packed the whole thing into JSON content and is still what
    // released producers emit, so the block renderer keeps handling that and
    // these paths only take over when there is no content to render.
    if (kind == Vocab::KIND_BLOCK && content.empty() &&
        depth < MAX_DUCK_BLOCK_NESTING) {
      if (element_type == Vocab::TYPE_LIST) {
        const idx_t scope_end = SkipElementScope(list_children, i, end);
        if (scope_end > i + 1) {
          // Canonical `list_type` first, then the legacy `ordered` alias.
          const auto list_type =
            GetAttributeOf(block_value, Vocab::ATTR_LIST_TYPE);
          const bool ordered =
            !list_type.empty()
              ? (list_type == Vocab::LIST_TYPE_ORDERED)
              : (GetAttributeOf(block_value, Vocab::ATTR_ORDERED_LEGACY) ==
                 "true");
          const auto number_style = GetAttributeOf(block_value, "number_style");
          const auto number_delim = GetAttributeOf(block_value, "number_delim");
          int number = 1;
          const auto start_attr = GetAttributeOf(block_value, "start");
          if (!start_attr.empty()) {
            number = ParseIntAttribute("start", start_attr);
          }
          const int32_t item_level = MdBlockLevel(list_children[i]) + 1;
          if (last_was_inline) {
            result += "\n\n";
          }

          // A definition list is a `list` whose items are terms and
          // definitions as SIBLINGS at one level, paired by order: a term
          // owns the role='definition' items following it until the next
          // term. One term may own several definitions, which is distinct
          // from one definition of several blocks -- many items versus one
          // item with children. Measured 2026-08-31 off the live producer
          // (md_block_utils spec 6.1) rather than
          // taken from its description.
          if (list_type == Vocab::LIST_TYPE_DEFINITION) {
            bool first_term = true;
            for (idx_t j = i + 1; j < scope_end;) {
              if (MdBlockLevel(list_children[j]) != item_level) {
                const idx_t stray_end =
                  SkipElementScope(list_children, j, scope_end);
                result += RenderMdBlockRange(parser, list_children, j,
                                             stray_end, depth + 1);
                j = stray_end;
                continue;
              }
              const idx_t item_end =
                SkipElementScope(list_children, j, scope_end);
              std::string text =
                item_end > j + 1
                  ? RenderMdBlockRange(parser, list_children, j + 1, item_end,
                                       depth + 1)
                  : MdBlockContent(list_children[j]);
              absl::StripAsciiWhitespace(&text);
              // Anything not marked a definition is a label: an item whose
              // role is missing reads as a term rather than disappearing.
              if (GetAttributeOf(list_children[j], Vocab::ATTR_ROLE) ==
                  Vocab::ROLE_DEFINITION) {
                // ":" plus three spaces, so a continuation block lands at
                // four. Two was not enough: a reader takes a 2-space block
                // as a new top-level paragraph, which splits the list in
                // half and strands the block between the pieces. This is
                // also Pandoc's own output width, so marker and pad agree.
                result += IndentContinuation(text, ":   ");
              } else {
                absl::StrAppend(&result, first_term ? "" : "\n", text, "\n");
                first_term = false;
              }
              j = item_end;
            }
            result += "\n";
            last_was_inline = false;
            i = scope_end;
            continue;
          }

          // LOOSE OR TIGHT, decided from the encoding rather than guessed.
          // An item holding a `paragraph` is Pandoc's Para and the list is
          // loose; an item carrying its text in `content`, or holding a
          // `plain`, is tight (#60). Before the reader emitted `plain` this
          // distinction did not survive the read at all, so the writer had
          // nothing to key on and rendered every list tight -- which
          // cancelled the reader's opposite collapse and kept the round-trip
          // suite green while both halves were broken.
          bool loose = false;
          for (idx_t j = i + 1; j < scope_end && !loose; j++) {
            if (MdBlockLevel(list_children[j]) == item_level + 1 &&
                MdBlockElementType(list_children[j]) == Vocab::TYPE_PARAGRAPH) {
              loose = true;
            }
          }

          char marker =
            !ordered                                                    ? '-'
            : number_delim == "OneParen" || number_delim == "TwoParens" ? ')'
                                                                        : '.';
          if (i == previous_list_end && marker == previous_list_marker) {
            marker = !ordered ? '+' : marker == '.' ? ')' : '.';
          }
          previous_list_end = scope_end;
          previous_list_marker = marker;

          bool first_item = true;
          for (idx_t j = i + 1; j < scope_end;) {
            if (MdBlockLevel(list_children[j]) != item_level) {
              // Not an item -- a producer we do not recognise, or a
              // shape from a spec we have not seen. Render it anyway
              // rather than advancing past it: this decides whether
              // the child EXISTS, and that must not be keyed on it
              // matching a shape we know. Losing the list structure
              // costs formatting; dropping it costs the text.
              const idx_t stray_end =
                SkipElementScope(list_children, j, scope_end);
              result += RenderMdBlockRange(parser, list_children, j, stray_end,
                                           depth + 1);
              j = stray_end;
              continue;
            }
            const idx_t item_end =
              SkipElementScope(list_children, j, scope_end);
            // An item's children are its content when it has any; its own
            // content is its content when it does not. Rendering only the
            // child scope dropped the text of every item that carried it
            // directly, which is the shape the live producer emits.
            std::string inner =
              item_end > j + 1
                ? RenderMdBlockRange(
                    parser, list_children, j + 1, item_end, depth + 1,
                    loose ? MdBlockPlace::Page : MdBlockPlace::TightItem)
                : MdBlockContent(list_children[j]);
            absl::StripAsciiWhitespace(&inner);
            const std::string item_marker =
              ordered ? FormatListMarker(number++, number_style, marker)
                      : std::string{marker, ' '};
            absl::StrAppend(&result, loose && !first_item ? "\n" : "",
                            IndentContinuation(inner, item_marker));
            first_item = false;
            j = item_end;
          }
          result += "\n";
          last_was_inline = false;
          i = scope_end;
          continue;
        }
      } else if (element_type == Vocab::TYPE_LIST_ITEM) {
        // An item met without its container -- render it as a bullet rather
        // than dropping the blocks it holds.
        const idx_t scope_end = SkipElementScope(list_children, i, end);
        if (scope_end > i + 1) {
          std::string inner = RenderMdBlockRange(parser, list_children, i + 1,
                                                 scope_end, depth + 1);
          absl::StripAsciiWhitespace(&inner);
          absl::StrAppend(&result, last_was_inline ? "\n\n" : "",
                          IndentContinuation(inner, "- "), "\n");
          last_was_inline = false;
          i = scope_end;
          continue;
        }
      } else if (element_type == Vocab::TYPE_BLOCKQUOTE) {
        const idx_t scope_end = SkipElementScope(list_children, i, end);
        if (scope_end > i + 1) {
          std::string inner = RenderMdBlockRange(parser, list_children, i + 1,
                                                 scope_end, depth + 1);
          absl::StripAsciiWhitespace(&inner);
          if (last_was_inline) {
            result += "\n\n";
          }
          AppendBlockquote(result, inner);
          last_was_inline = false;
          i = scope_end;
          continue;
        }
      }
    }

    // A figure's caption is often just the image's alt text -- markdown's own
    // `![alt](src)` carries it, and a reader infers BOTH a figure and its
    // caption from a lone image. Emitting the caption separately then says it
    // twice, and re-reading that output yields the inferred caption plus a
    // stray italic paragraph, so another copy accrues on every pass.
    //
    // Suppressed only when the caption IS the alt. A caption saying something
    // the alt does not is information the image syntax cannot carry.
    if (kind == Vocab::KIND_BLOCK && element_type == Vocab::TYPE_FIGURE &&
        content.empty() && depth < MAX_DUCK_BLOCK_NESTING) {
      const idx_t scope_end = SkipElementScope(list_children, i, end);
      const int32_t child_level = MdBlockLevel(list_children[i]) + 1;
      idx_t caption_begin = scope_end, caption_end = scope_end;
      std::string_view alt;
      for (idx_t j = i + 1; j < scope_end; j++) {
        const std::string_view child_type =
          MdBlockElementType(list_children[j]);
        if (child_type == Vocab::TYPE_CAPTION &&
            MdBlockLevel(list_children[j]) == child_level &&
            caption_begin == scope_end) {
          caption_begin = j;
          caption_end = SkipElementScope(list_children, j, scope_end);
        } else if (alt.empty() && child_type == Vocab::TYPE_IMAGE) {
          alt = GetAttributeOf(list_children[j], "alt");
          if (alt.empty()) {
            alt = list_children[j].content;
          }
        }
      }
      if (caption_begin < scope_end && !alt.empty()) {
        std::string caption_text =
          caption_end > caption_begin + 1
            ? RenderMdBlockRange(parser, list_children, caption_begin + 1,
                                 caption_end, depth + 1)
            : MdBlockContent(list_children[caption_begin]);
        absl::StripAsciiWhitespace(&caption_text);
        if (caption_text == alt ||
            caption_text ==
              markdown_utils::EscapeMarkdownText(alt, /*line_start=*/true)) {
          const auto before_caption = RenderMdBlockRange(
            parser, list_children, i + 1, caption_begin, depth + 1);
          const auto after_caption = RenderMdBlockRange(
            parser, list_children, caption_end, scope_end, depth + 1);
          absl::StrAppend(&result, last_was_inline ? "\n\n" : "",
                          before_caption, after_caption);
          last_was_inline = false;
          i = scope_end;
          continue;
        }
      }
    }

    // A caption's children are its content, so render the scope it opens and
    // mark the result. Position is the producer's choice -- a figure caption
    // follows its content, a disclosure summary precedes its body -- so this
    // renders in place and imposes no order of its own.
    if (kind == Vocab::KIND_BLOCK && element_type == Vocab::TYPE_CAPTION &&
        depth < MAX_DUCK_BLOCK_NESTING) {
      idx_t scope_end = SkipElementScope(list_children, i, end);
      // Children are the caption's text when it has any; its own content is
      // its text when it does not. Without the fallback this branch consumed
      // a childless caption and emitted nothing, which also shadowed the leaf
      // renderer -- so the text was lost twice over.
      std::string inner = scope_end > i + 1
                            ? RenderMdBlockRange(parser, list_children, i + 1,
                                                 scope_end, depth + 1)
                            : MdBlockContent(list_children[i]);
      absl::StripAsciiWhitespace(&inner);
      if (!inner.empty()) {
        // Emphasis cannot span a paragraph break, so only a single-block
        // caption gets marked; a multi-block one is emitted as it stands.
        const bool single_block = inner.find("\n\n") == std::string::npos;
        absl::StrAppend(&result, last_was_inline ? "\n\n" : "",
                        single_block ? "*" : "", inner,
                        single_block ? "*\n\n" : "\n\n");
      }
      last_was_inline = false;
      i = scope_end;
      continue;
    }

    // An element with no content of its own carries it as kind='inline'
    // children -- a paragraph whose text is a run of inlines, a bold whose
    // text nests deeper. Walking those flat rendered the marker's empty
    // content as an element in its own right, which put a blank paragraph
    // ahead of the text and closed "**" around nothing.
    //
    // Blocks and inlines sit on SEPARATE level scales: the spec puts a
    // top-level inline at level 1 while a top-level block records NULL. And
    // producers disagree about where a block's inline run begins -- the
    // builders emit level 1 (MEASURED 2026-08-31, md_block_utils spec 6.1);
    // panduck reported the same of its four readers -- RELAYED 2026-08-31,
    // never verified from this side. The Pandoc path
    // emits 2. So a block takes the whole contiguous inline run that follows
    // it rather than trusting the level, which is the only rule that reads
    // both; among inlines the level IS the nesting, so a wrapper there takes
    // what is deeper than itself.
    idx_t scope_end;
    if (kind == Vocab::KIND_BLOCK && BlockAbsorbsInlineRun(element_type)) {
      scope_end = i + 1;
      while (scope_end < end &&
             MdBlockKind(list_children[scope_end]) == Vocab::KIND_INLINE) {
        scope_end++;
      }
    } else if (kind == Vocab::KIND_BLOCK) {
      // Discards its content, so it takes nothing: the run that follows is
      // rendered in its own right rather than absorbed and dropped.
      scope_end = i + 1;
    } else {
      scope_end = SkipElementScope(list_children, i, end);
    }
    bool consumed_children = false;
    // A HEADING absorbs its inline run even though it has content of its own:
    // its content is the flattened title and the children are the formatted
    // text, so the children win for rendering. Every other element treats
    // non-empty content as "this element already carries its text".
    //
    // DEEPER, not merely following. Requiring the run to be nested below the
    // heading is what separates "these inlines are my children" from "an
    // inline run happens to come after me" -- a hand-built list can put a bare
    // run after a heading, and absorbing it would render the run as the title
    // and destroy the real one. That is the `hr` defect again: taking a run
    // that is not yours and discarding your own content with it. Caught by an
    // existing COPY test rather than by reasoning, which is why this condition
    // is here and not in the first version.
    const bool heading_with_children =
      element_type == Vocab::TYPE_HEADING && i + 1 < end &&
      MdBlockLevel(list_children[i + 1]) > MdBlockLevel(list_children[i]);
    bool is_inline = (kind == Vocab::KIND_INLINE);
    const bool line_start =
      result.empty() ? place != MdBlockPlace::Line : result.back() == '\n';
    const bool is_text = is_inline && element_type == Vocab::INLINE_TEXT;
    const auto emphasis =
      is_inline && !is_text ? EmphasisWidth(element_type) : 0;
    if ((content.empty() || heading_with_children) && scope_end > i + 1 &&
        depth < MAX_DUCK_BLOCK_NESTING &&
        MdBlockKind(list_children[i + 1]) == Vocab::KIND_INLINE) {
      const bool writes_marker = is_inline
                                   ? element_type != Vocab::INLINE_SPAN &&
                                       element_type != Vocab::INLINE_GENERIC
                                   : element_type == Vocab::TYPE_HEADING;
      rendered = RenderMdBlockRange(
        parser, list_children, i + 1, scope_end, depth + 1,
        writes_marker || (is_inline && !line_start) ? MdBlockPlace::Line
                                                    : MdBlockPlace::Page);
      content = rendered;
      consumed_children = true;
    } else {
      content = OwnTextToMarkdown(block_value, line_start, rendered);
    }

    const idx_t next = consumed_children ? scope_end : i + 1;

    // Handle inline-to-block transition: add paragraph break
    if (last_was_inline && !is_inline) {
      result += "\n\n";
    }
    if (is_text) {
      result += content;
      after_asterisks = false;
    } else if (element_type == Vocab::TYPE_HR &&
               (result.empty() || place == MdBlockPlace::TightItem)) {
      result += "***\n\n";
    } else if (is_inline && line_start && IsHardBreak(element_type) &&
               text_follows(next)) {
      result += "\\\n";
      after_asterisks = false;
    } else {
      const auto at = result.size();
      MdBlockFunctions::RenderMdBlockToMarkdown(result, parser, kind,
                                                element_type, content, level,
                                                encoding, attributes);
      const bool meets_asterisk = (last_was_inline && after_asterisks) ||
                                  (emphasis == 1 && HasItalicEdge(content));
      const bool underscores =
        emphasis > 0 && result.size() > at && meets_asterisk &&
        CanUseUnderscores(std::string_view(result).substr(0, at),
                          list_children.subspan(next, end - next));
      if (underscores) {
        UseUnderscores(result, at, emphasis);
      }
      after_asterisks = emphasis > 0 && !underscores;
      if (element_type == Vocab::INLINE_LINK && at > 0 &&
          std::string_view(result).substr(at - 1, 2) == "![") {
        result.insert(at - 1, 1, '\\');
      }
    }
    last_was_inline = is_inline;
    i = next;
  }

  return result;
}

std::string markdown_utils::RenderInlinesToMarkdown(
  JSONTreeParser& parser, const std::vector<MarkdownBlock>& inlines) {
  std::vector<std::pair<std::string_view, std::string_view>> attributes;
  for (const auto& element : inlines) {
    attributes.insert(attributes.end(), element.attributes.begin(),
                      element.attributes.end());
  }
  const auto* next_attribute = attributes.data();
  std::vector<MdBlockView> views;
  views.reserve(inlines.size());
  for (const auto& element : inlines) {
    views.push_back(
      {.kind = element.kind,
       .element_type = element.block_type,
       .content = element.content,
       .encoding = element.encoding,
       .level = element.level,
       .has_level = true,
       .valid = true,
       .attributes = {next_attribute, element.attributes.size()}});
    next_attribute += element.attributes.size();
  }
  return RenderMdBlockRange(parser, views, 0, views.size(), 0,
                            MdBlockPlace::Line);
}

//===--------------------------------------------------------------------===//
// Document metadata -> YAML frontmatter
//===--------------------------------------------------------------------===//

// Every scalar is double-quoted. It costs a little noise and buys the guarantee
// that a value out of an untrusted document -- one containing a newline and a
// `---`, say -- cannot forge frontmatter structure around itself.
static std::string YamlQuote(std::string_view text) {
  std::string out = "\"";
  for (unsigned char c : text) {
    switch (c) {
      case '"':
        out += "\\\"";
        break;
      case '\\':
        out += "\\\\";
        break;
      case '\n':
        out += "\\n";
        break;
      case '\r':
        out += "\\r";
        break;
      case '\t':
        out += "\\t";
        break;
      default:
        if (c < 0x20) {
          out += ' ';
        } else {
          out += static_cast<char>(c);
        }
    }
  }
  out += "\"";
  return out;
}

static std::string YamlKey(std::string_view key) {
  if (key.empty()) {
    return YamlQuote(key);
  }
  for (size_t i = 0; i < key.size(); i++) {
    const unsigned char c = key[i];
    const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                    c == '_' ||
                    (i > 0 && ((c >= '0' && c <= '9') || c == '-' || c == '.'));
    if (!ok) {
      return YamlQuote(key);
    }
  }
  return std::string(key);
}

// A YAML literal block scalar, for metadata whose value is block content.
static std::string YamlBlockScalar(std::string_view text, int indent) {
  std::string out = "|\n";
  const std::string pad(indent + 2, ' ');
  std::string_view line;
  size_t line_position = 0;
  while (markdown_utils::NextLine(text, line_position, line)) {
    absl::StrAppend(&out, pad, line, "\n");
  }
  return out;
}

// Emit the YAML for the kind='value' scope opening at `i`, which nests by level
// exactly as block containers do. Returns the index just past that scope.
static idx_t RenderMetaValue(JSONTreeParser& parser, MdBlockSpan children,
                             idx_t i, idx_t end, int indent, bool in_sequence,
                             std::string& out) {
  const idx_t scope_end = SkipElementScope(children, i, end);
  const std::string_view element_type = MdBlockElementType(children[i]);
  const std::string_view content = children[i].content;
  const auto key = GetAttributeOf(children[i], "key");

  // The version marker deliberately carries no key, which is what keeps a
  // storage/exchange stamp out of the document's own metadata on export.
  if (element_type == Vocab::VALUE_VERSION) {
    return scope_end;
  }

  const std::string indentation(indent, ' ');
  const std::string_view sequence_marker = in_sequence ? "- " : "";
  const std::string label = key.empty() ? "" : absl::StrCat(YamlKey(key), ":");
  const std::string_view head = label.empty() ? std::string_view{"-"} : label;

  if (element_type == Vocab::VALUE_LIST || element_type == Vocab::VALUE_MAP) {
    absl::StrAppend(&out, indentation, sequence_marker, head, "\n");
    const bool children_in_sequence = (element_type == Vocab::VALUE_LIST);
    idx_t j = i + 1;
    while (j < scope_end) {
      if (MdBlockKind(children[j]) != Vocab::KIND_VALUE) {
        j++;
        continue;
      }
      j = RenderMetaValue(parser, children, j, scope_end, indent + 2,
                          children_in_sequence, out);
    }
    return scope_end;
  }

  std::string scalar;
  if (element_type == Vocab::VALUE_BOOL) {
    // The one value type emitted bare rather than quoted.
    scalar = (content == "true") ? "true" : "false";
  } else if (element_type == Vocab::VALUE_INLINES) {
    std::string rendered =
      RenderMdBlockRange(parser, children, i + 1, scope_end, 0);
    absl::StripAsciiWhitespace(&rendered);
    scalar = YamlQuote(rendered);
  } else if (element_type == Vocab::VALUE_BLOCKS) {
    std::string rendered =
      RenderMdBlockRange(parser, children, i + 1, scope_end, 0);
    absl::StripAsciiWhitespace(&rendered);
    absl::StrAppend(&out, indentation, sequence_marker, head, " ",
                    YamlBlockScalar(rendered, indent));
    return scope_end;
  } else {
    // string, generic, and any value type this build does not know: the content
    // is the value verbatim.
    scalar = YamlQuote(content);
  }

  if (label.empty()) {
    absl::StrAppend(&out, indentation, sequence_marker, scalar, "\n");
  } else {
    absl::StrAppend(&out, indentation, sequence_marker, label, " ", scalar,
                    "\n");
  }
  return scope_end;
}

// Build the frontmatter for a document's kind='value' elements. Empty when the
// document has no metadata.
static std::string RenderDocumentFrontmatter(JSONTreeParser& parser,
                                             MdBlockSpan children) {
  std::string body;
  for (idx_t i = 0; i < children.size();) {
    if (MdBlockKind(children[i]) != Vocab::KIND_VALUE) {
      i++;
      continue;
    }
    i = RenderMetaValue(parser, children, i, children.size(), 0, false, body);
  }
  if (body.empty()) {
    return "";
  }
  return absl::StrCat("---\n", body, "---\n\n");
}

// True when the list already carries frontmatter of its own, in which case
// synthesising a second block would produce a document with two.
static bool HasFrontmatterBlock(MdBlockSpan children) {
  for (const auto& child : children) {
    if (child.kind != Vocab::KIND_BLOCK) {
      continue;
    }
    const auto element_type = child.element_type;
    if (element_type == Vocab::TYPE_METADATA || element_type == "frontmatter") {
      return true;
    }
  }
  return false;
}

std::string MdBlockFunctions::RenderMdBlocksToMarkdown(
  JSONTreeParser& parser, MdBlockSpan raw_children) {
  // METADATA IS TAILMATTER in md_blocks: both metadata homes sit AFTER every
  // body block, and there is no frontmatter position in the vocabulary (ruled
  // 2026-09-02). Markdown is the one output format with a place to put it, and
  // that place is the TOP of the file -- so the block is found by TYPE and
  // hoisted, never by where it sits in the list.
  //
  // Rendering it in list order produced a document that was not merely
  // misordered but destroyed: `# T\n\nBody\n\n---\ntitle: T\n---` re-parses
  // as heading, paragraph, HR, heading. The fence at the bottom of a file is a
  // thematic break, not frontmatter, so the metadata came back as structural
  // noise and the round trip lost it entirely.
  std::vector<MdBlockView> reordered;
  idx_t metadata_at = raw_children.size();
  for (idx_t i = 0; i < raw_children.size(); i++) {
    const auto type = raw_children[i].element_type;
    if (metadata_at == raw_children.size() &&
        raw_children[i].kind == Vocab::KIND_BLOCK &&
        (type == Vocab::TYPE_METADATA || type == "frontmatter")) {
      metadata_at = i;
    }
  }
  if (metadata_at < raw_children.size()) {
    reordered.reserve(raw_children.size());
    reordered.push_back(raw_children[metadata_at]);
    for (idx_t i = 0; i < raw_children.size(); i++) {
      if (i != metadata_at) {
        reordered.push_back(raw_children[i]);
      }
    }
  }
  const MdBlockSpan list_children =
    reordered.empty() ? raw_children : MdBlockSpan(reordered);

  std::string result;
  // Metadata is not body content, but markdown -- alone among the output
  // formats this vocabulary targets -- has somewhere to put it, so it
  // round-trips as frontmatter instead of being dropped.
  if (!HasFrontmatterBlock(list_children)) {
    result = RenderDocumentFrontmatter(parser, list_children);
  }
  result +=
    RenderMdBlockRange(parser, list_children, 0, list_children.size(), 0);
  return result;
}

void MdBlockFunctions::RenderMdBlockLists(const Vector& lists_vector,
                                          Vector& result, idx_t count) {
  JSONTreeParser parser;
  const MdBlockLists lists(lists_vector);
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto out = FlatVector::Writer<string_t>(result, count);
  for (idx_t i = 0; i < count; i++) {
    if (!lists.Valid(i)) {
      out.WriteNull();
      continue;
    }
    const std::string markdown =
      RenderMdBlocksToMarkdown(parser, lists.Blocks(i));
    out.WriteValue(
      string_t(markdown.data(), UnsafeNumericCast<uint32_t>(markdown.size())));
  }
}

//===--------------------------------------------------------------------===//
// md_block_to_md - Single md_block to Markdown
//===--------------------------------------------------------------------===//

void MdBlockFunctions::RegisterMdBlockToMdFunction(BuiltinFunctions& loader) {
  auto md_block_type = MarkdownTypes::MdBlockType();
  auto markdown_type = MarkdownTypes::MarkdownType();

  // md_block_to_md(block) -> MARKDOWN
  ScalarFunction md_block_to_md(
    "md_block_to_md", {md_block_type}, markdown_type,
    [](DataChunk& args, ExpressionState& state, Vector& result) {
      const idx_t count = args.size();
      JSONTreeParser parser;
      const MdBlockReader blocks(args.data[0], count);
      result.SetVectorType(VectorType::FLAT_VECTOR);
      auto out = FlatVector::Writer<string_t>(result, count);
      for (idx_t i = 0; i < count; i++) {
        const auto& block = blocks[i];
        if (!block.valid) {
          out.WriteNull();
          continue;
        }
        std::string escaped;
        std::string markdown;
        RenderMdBlockToMarkdown(
          markdown, parser, block.kind, block.element_type,
          OwnTextToMarkdown(block, /*line_start=*/true, escaped), block.level,
          block.encoding, block.attributes);
        out.WriteValue(string_t(markdown.data(),
                                UnsafeNumericCast<uint32_t>(markdown.size())));
      }
    });

  // Reaches a throwing depth guard, so v2.0 requires it to declare fallibility
  // or the clean InvalidInputException becomes an InternalException -- which
  // would defeat the guard, whose whole purpose is to turn unbounded recursion
  // into a readable message. Found by following the throwing HELPERS, not the
  // literal throws: the guard is two files away from every one of these.
  md_block_to_md.SetFallible();
  loader.AddFunction(std::move(md_block_to_md))
    .descriptions.push_back({
      .description = "Convert a single md_block struct to Markdown text.",
      .examples = {"md_block_to_md({'kind': 'container', 'element_type': "
                   "'paragraph', 'content': 'hello', "
                   "'level': 0, 'encoding': 'text', 'attributes': map(), "
                   "'element_order': 0})"},
      .categories = {"markdown"},
    });
}

//===--------------------------------------------------------------------===//
// md_blocks_to_md - List of md_blocks to Markdown
//===--------------------------------------------------------------------===//

void MdBlockFunctions::RegisterMdBlocksToMdFunction(BuiltinFunctions& loader) {
  auto md_block_type = MarkdownTypes::MdBlockType();
  auto md_block_list_type = LogicalType::LIST(md_block_type);
  auto markdown_type = MarkdownTypes::MarkdownType();

  // md_blocks_to_md(blocks LIST) -> MARKDOWN
  ScalarFunction md_blocks_to_md(
    "md_blocks_to_md", {md_block_list_type}, markdown_type,
    [](DataChunk& args, ExpressionState& state, Vector& result) {
      RenderMdBlockLists(args.data[0], result, args.size());
    });

  md_blocks_to_md.SetFallible();
  loader.AddFunction(std::move(md_blocks_to_md))
    .descriptions.push_back({
      .description = "Convert a list of md_blocks to Markdown text.",
      .examples = {"md_blocks_to_md([])"},
      .categories = {"markdown"},
    });
}

//===--------------------------------------------------------------------===//
// md_blocks_to_sections - Convert md_blocks to sections format
//===--------------------------------------------------------------------===//

void MdBlockFunctions::RegisterMdBlocksToSectionsFunction(
  BuiltinFunctions& loader) {
  auto md_block_type = MarkdownTypes::MdBlockType();
  auto md_block_list_type = LogicalType::LIST(md_block_type);
  auto markdown_type = MarkdownTypes::MarkdownType();

  // Section struct type: (section_id, level, title, content)
  child_list_t<LogicalType> section_struct_types;
  section_struct_types.push_back(
    std::make_pair("section_id", LogicalType::VARCHAR));
  section_struct_types.push_back(
    std::make_pair("section_path", LogicalType::VARCHAR));
  section_struct_types.push_back(std::make_pair("level", LogicalType::INTEGER));
  section_struct_types.push_back(std::make_pair("title", LogicalType::VARCHAR));
  section_struct_types.push_back(std::make_pair("content", markdown_type));

  auto section_struct_type = LogicalType::STRUCT(section_struct_types);
  auto section_list_type = LogicalType::LIST(section_struct_type);

  // md_blocks_to_sections(blocks LIST) -> LIST(section)
  ScalarFunction md_blocks_to_sections(
    "md_blocks_to_sections", {md_block_list_type}, section_list_type,
    [](DataChunk& args, ExpressionState& state, Vector& result) {
      const MdBlockLists lists(args.data[0]);
      JSONTreeParser parser;
      result.SetVectorType(VectorType::FLAT_VECTOR);
      struct Section {
        std::string id;
        std::string path;
        int32_t level;
        std::string title;
        std::string content;
      };
      std::vector<Section> sections;
      markdown_utils::SectionIdCounts id_counts;

      for (idx_t row_idx = 0; row_idx < args.size(); row_idx++) {
        if (!lists.Valid(row_idx)) {
          markdown_writer::WriteNull(result, row_idx);
          continue;
        }

        const auto list_children = lists.Blocks(row_idx);
        sections.clear();
        id_counts.clear();

        // Track current section
        std::string current_title;
        int32_t current_level = 0;
        std::string current_section_id;
        std::vector<std::string> section_path_parts;

        // Render a section's content through the SHARED range renderer rather
        // than element by element. The two walks over a block list have to
        // agree about how structure renders, and every structural rule --
        // list items, blockquote nesting, caption emphasis, a block's inline
        // children -- lives in that renderer. Walking elements individually
        // here produced a bullet with no text followed by loose prose, while
        // md_blocks_to_md produced "- LISTWORD" from the same input.
        idx_t content_begin = 0;
        auto render_range = [&](idx_t begin, idx_t end) -> std::string {
          return end > begin
                   ? RenderMdBlockRange(parser, list_children, begin, end, 0)
                   : std::string();
        };

        auto flush_section = [&](std::string body) {
          if (!current_title.empty() || !body.empty()) {
            sections.push_back({current_section_id,
                                absl::StrJoin(section_path_parts, " > "),
                                current_level, current_title, std::move(body)});
          }
        };

        for (idx_t i = 0; i < list_children.size();) {
          const auto& block = list_children[i];
          if (!block.valid) {
            i++;
            continue;
          }

          // Metadata and any future kind are not section content.
          if (!IsRenderableKind(block.kind)) {
            i = SkipElementScope(list_children, i, list_children.size());
            continue;
          }
          const auto element_type = block.element_type;
          const std::string_view content = block.content;
          const auto& attributes = block.attributes;

          if (element_type == Vocab::TYPE_HEADING) {
            flush_section(render_range(content_begin, i));

            const int32_t heading_level = HeadingLevel(attributes, block.level);
            while (section_path_parts.size() >= (size_t)heading_level) {
              section_path_parts.pop_back();
            }
            section_path_parts.emplace_back(content);

            current_title.assign(content);
            current_level = heading_level;
            current_section_id = GetAttribute(attributes, "id");
            if (current_section_id.empty()) {
              current_section_id =
                markdown_utils::GenerateSectionId(content, id_counts);
            } else {
              id_counts.emplace(current_section_id, 0);
            }
            content_begin = i + 1;
          } else if (element_type == Vocab::TYPE_METADATA ||
                     element_type == "frontmatter") {
            // Metadata becomes level 0 section
            flush_section(render_range(content_begin, i));
            current_title.clear();
            current_level = 0;
            current_section_id = "frontmatter";
            flush_section(std::string(content));
            current_section_id.clear();
            content_begin = i + 1;
          }
          // Anything else is section content, rendered as a range when the
          // section is flushed rather than one element at a time.
          i++;
        }

        // Flush final section
        flush_section(render_range(content_begin, list_children.size()));

        markdown_writer::WriteStructList(
          result, row_idx, sections,
          [](Vector& entry, idx_t row, const Section& section) {
            auto& fields = StructVector::GetEntries(entry);
            markdown_writer::WriteCheckedString(fields[0], row, section.id);
            markdown_writer::WriteCheckedString(fields[1], row, section.path);
            markdown_writer::WriteNumber(fields[2], row, section.level);
            markdown_writer::WriteCheckedString(fields[3], row, section.title);
            markdown_writer::WriteCheckedString(fields[4], row,
                                                section.content);
          });
      }
    });

  md_blocks_to_sections.SetFallible();
  loader.AddFunction(std::move(md_blocks_to_sections))
    .descriptions.push_back({
      .description = "Convert a list of md_blocks into structured sections.",
      .examples = {"md_blocks_to_sections([])"},
      .categories = {"markdown"},
    });
}

//===--------------------------------------------------------------------===//
// Register All Functions
//===--------------------------------------------------------------------===//

// parse_markdown_to_md_blocks(md VARCHAR) -> LIST(md_block)
// Scalar counterpart of read_markdown_blocks that emits the canonical
// structured representation: rich text as kind='inline' children, not
// markdown-in-content.
static void RegisterParseMarkdownToMdBlocks(BuiltinFunctions& loader) {
  auto md_block_type = MarkdownTypes::MdBlockType();
  auto md_block_list_type = LogicalType::LIST(md_block_type);

  ScalarFunction fn(
    "parse_markdown_to_md_blocks", {LogicalType::VARCHAR}, md_block_list_type,
    [](DataChunk& args, ExpressionState& state, Vector& result) {
      const idx_t count = args.size();
      UnifiedVectorFormat input;
      args.data[0].ToUnifiedFormat(input);
      const auto texts = UnifiedVectorFormat::GetData<string_t>(input);
      result.SetVectorType(VectorType::FLAT_VECTOR);
      for (idx_t i = 0; i < count; i++) {
        const auto idx = input.sel->get_index(i);
        if (!input.validity.RowIsValid(idx)) {
          markdown_writer::WriteNull(result, i);
          continue;
        }
        const auto blocks = markdown_utils::ParseBlocks(texts[idx].AsView());
        const auto offset =
          markdown_writer::WriteList(result, i, blocks.size());
        auto& fields =
          StructVector::GetEntries(ListVector::GetChildMutable(result));
        for (idx_t b = 0; b < blocks.size(); b++) {
          for (idx_t field = 0; field < fields.size(); field++) {
            markdown_writer::WriteBlockField(fields[field], offset + b,
                                             blocks[b], field);
          }
        }
      }
    });
  fn.SetFallible();
  loader.AddFunction(std::move(fn))
    .descriptions.push_back({
      .description =
        "Parse Markdown text into a list of canonical md_block structs.",
      .examples = {"parse_markdown_to_md_blocks('# Hello')"},
      .categories = {"markdown"},
    });
}

void MdBlockFunctions::Register(BuiltinFunctions& loader) {
  RegisterMdBlockToMdFunction(loader);
  RegisterMdBlocksToMdFunction(loader);
  RegisterMdBlocksToSectionsFunction(loader);
  RegisterParseMarkdownToMdBlocks(loader);
}

}  // namespace duckdb
