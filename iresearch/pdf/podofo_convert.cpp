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

#include "iresearch/pdf/podofo_convert.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_format.h>
#include <podofo/main/PdfError.h>
#include <podofo/main/PdfMath.h>
#include <podofo/main/PdfPageCollection.h>

#include <algorithm>
#include <cmath>
#include <memory>
#include <numeric>
#include <string>
#include <vector>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/pdf/podofo_document.hpp"
#include "iresearch/pdf/podofo_layout.hpp"
#include "iresearch/pdf/podofo_text.hpp"

namespace duckdb::pdf {

PageText ExtractPage(ClientContext& context, const PoDoFo::PdfPage& page,
                     bool raw) {
  PageText result;
  PoDoFo::PdfTextExtractParams params;
  params.Flags = PoDoFo::PdfTextExtractFlags::ComputeBoundingBox;
  params.Flags =
    ::operator|(params.Flags, PoDoFo::PdfTextExtractFlags::ComputeFontInfo);
  params.Flags =
    ::operator|(params.Flags, PoDoFo::PdfTextExtractFlags::RawCoordinates);
  if (!raw) {
    params.Flags =
      ::operator|(params.Flags, PoDoFo::PdfTextExtractFlags::TokenizeWords);
  }
  params.AbortCheck = [&](const PoDoFo::AbortCheckInfo&) {
    context.InterruptCheck();
    return false;
  };
  page.ExtractTextTo(result.entries, params);
  std::erase_if(result.entries, [](const auto& entry) {
    return absl::StripAsciiWhitespace(entry.Text).empty();
  });
  const auto raw_rect = page.GetCropBoxRaw().GetNormalized();
  const auto rotation =
    PoDoFo::GetFrameRotationTransform(raw_rect, page.GetRotationRadians());
  const auto rect = raw_rect * rotation;
  result.width = rect.Width;
  result.height = rect.Height;
  result.words.reserve(result.entries.size());
  for (const auto& entry : result.entries) {
    const auto box =
      (entry.BoundingBox ? *entry.BoundingBox
                         : PoDoFo::Rect(entry.X, entry.Y, entry.Length, 1)) *
      rotation;
    if (!std::isfinite(box.X) || !std::isfinite(box.Y) ||
        !std::isfinite(box.Width) || !std::isfinite(box.Height) ||
        !std::isfinite(entry.FontSize)) {
      throw InvalidInputException("PDF contains non-finite text geometry");
    }
    result.words.push_back({box.X - rect.X, rect.GetTop() - box.GetTop(),
                            box.GetRight() - rect.X, rect.GetTop() - box.Y,
                            entry.Text});
  }
  return result;
}

std::vector<std::vector<size_t>> TextRows(const PageText& page) {
  std::vector<size_t> order(page.words.size());
  std::iota(order.begin(), order.end(), 0);
  std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    return page.words[a].top < page.words[b].top;
  });
  std::vector<std::vector<size_t>> rows;
  for (size_t index : order) {
    const auto& word = page.words[index];
    if (rows.empty()) {
      rows.push_back({index});
      continue;
    }
    const auto& first = page.words[rows.back().front()];
    const double overlap =
      std::min(first.bottom, word.bottom) - std::max(first.top, word.top);
    if (overlap <
        0.5 * std::min(first.bottom - first.top, word.bottom - word.top)) {
      rows.emplace_back();
    }
    rows.back().push_back(index);
  }
  for (auto& row : rows) {
    std::stable_sort(row.begin(), row.end(), [&](size_t a, size_t b) {
      return page.words[a].left < page.words[b].left;
    });
  }
  return rows;
}

namespace {

enum class Conversion : uint8_t {
  Text,
  Markdown,
  Html,
  Xml,
};

std::string EscapeMarkup(std::string_view input, bool markdown = false) {
  std::string output;
  for (char c : input) {
    if (markdown) {
      if (std::string_view("\\`*_{}[]<>#|!").find(c) !=
          std::string_view::npos) {
        output += '\\';
      }
      output += c;
    } else {
      switch (c) {
        case '&':
          output += "&amp;";
          break;
        case '<':
          output += "&lt;";
          break;
        case '>':
          output += "&gt;";
          break;
        case '"':
          output += "&quot;";
          break;
        case '\'':
          output += "&apos;";
          break;
        default:
          output += c;
          break;
      }
    }
  }
  return output;
}

std::string PhysicalText(const PageText& page) {
  std::string result;
  double left = page.width;
  for (const auto& word : page.words) {
    left = std::min(left, word.left);
  }
  for (const auto& row : TextRows(page)) {
    if (!result.empty()) {
      result += '\n';
    }
    double previous_right = left;
    for (size_t i = 0; i < row.size(); ++i) {
      const auto& word = page.words[row[i]];
      if (i || word.left > left) {
        const double unit = std::max(1.0, page.entries[row[i]].FontSize * 0.5);
        const auto spaces = static_cast<size_t>(
          std::clamp(std::round((word.left - previous_right) / unit),
                     i ? 1.0 : 0.0, 10000.0));
        result.append(spaces, ' ');
      }
      result += word.text;
      previous_right = word.right;
    }
  }
  return result;
}

std::string MarkdownSpan(const PageText& page,
                         std::span<const size_t> indices) {
  std::string result;
  bool bold = false;
  for (size_t i = 0; i < indices.size(); ++i) {
    const auto& entry = page.entries[indices[i]];
    const bool next_bold =
      absl::AsciiStrToLower(entry.FontName).find("bold") != std::string::npos;
    if (bold && !next_bold) {
      result += "**";
    }
    if (i) {
      result += ' ';
    }
    if (!bold && next_bold) {
      result += "**";
    }
    result += EscapeMarkup(entry.Text, true);
    bold = next_bold;
  }
  if (bold) {
    result += "**";
  }
  return result;
}

std::vector<std::vector<size_t>> Cells(const PageText& page,
                                       const std::vector<size_t>& row) {
  std::vector<std::vector<size_t>> cells;
  double right = 0;
  for (size_t index : row) {
    const auto& word = page.words[index];
    if (cells.empty() || word.left - right >
                           std::max(12.0, page.entries[index].FontSize * 1.5)) {
      cells.emplace_back();
    }
    cells.back().push_back(index);
    right = word.right;
  }
  return cells;
}

bool Aligned(const PageText& page, const std::vector<std::vector<size_t>>& a,
             const std::vector<std::vector<size_t>>& b) {
  if (a.size() < 2 || a.size() != b.size()) {
    return false;
  }
  for (size_t i = 0; i < a.size(); ++i) {
    if (std::abs(page.words[a[i].front()].left -
                 page.words[b[i].front()].left) > 3) {
      return false;
    }
  }
  return true;
}

}  // namespace

std::string ListMarker(std::string_view text) {
  while (text.starts_with("\xE2\x80\x8B")) {
    text.remove_prefix(3);
  }
  while (text.ends_with("\xE2\x80\x8B")) {
    text.remove_suffix(3);
  }
  for (std::string_view marker :
       {"-", "*", "•", "\u2013", "▪", "●", "○", "◦", "∙", "‣", "⁃", "·", "▸"}) {
    if (text == marker) {
      return "-";
    }
  }
  if (text.size() > 1 && (text.back() == '.' || text.back() == ')') &&
      std::all_of(text.begin(), text.end() - 1,
                  [](char c) { return c >= '0' && c <= '9'; })) {
    return std::string(text.substr(0, text.size() - 1)) + '.';
  }
  return {};
}

namespace {

std::string Markdown(const PageText& page) {
  const auto rows = TextRows(page);
  if (rows.empty()) {
    return {};
  }
  std::vector<double> sizes;
  for (const auto& entry : page.entries) {
    sizes.push_back(entry.FontSize);
  }
  std::sort(sizes.begin(), sizes.end());
  const double body = sizes[sizes.size() / 2];
  std::vector<double> headings;
  for (double size : sizes) {
    if (size >= 1.15 * body &&
        (headings.empty() || std::abs(headings.back() - size) > 0.1)) {
      headings.push_back(size);
    }
  }
  std::reverse(headings.begin(), headings.end());
  std::string result;
  bool paragraph = false;
  double previous_left = 0;
  double previous_bottom = 0;
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto& row = rows[i];
    auto cells = Cells(page, row);
    if (i + 1 < rows.size() && Aligned(page, cells, Cells(page, rows[i + 1]))) {
      if (!result.empty()) {
        result += "\n\n";
      }
      auto append_row = [&](const auto& values) {
        result += '|';
        for (const auto& cell : values) {
          result += ' ';
          result += MarkdownSpan(page, cell);
          result += " |";
        }
      };
      append_row(cells);
      result += '\n';
      result += '|';
      for (size_t col = 0; col < cells.size(); ++col) {
        result += " --- |";
      }
      while (i + 1 < rows.size()) {
        auto next = Cells(page, rows[i + 1]);
        if (!Aligned(page, cells, next)) {
          break;
        }
        result += '\n';
        append_row(next);
        ++i;
      }
      paragraph = false;
      continue;
    }
    const auto& first = page.words[row.front()];
    double size = 0;
    for (size_t index : row) {
      size = std::max(size, page.entries[index].FontSize);
    }
    const auto heading = std::find_if(
      headings.begin(), headings.end(),
      [&](double candidate) { return std::abs(candidate - size) <= 0.1; });
    const auto marker = ListMarker(first.text);
    const bool is_paragraph = heading == headings.end() && marker.empty();
    if (!result.empty()) {
      if (paragraph && is_paragraph &&
          std::abs(first.left - previous_left) < 3 &&
          first.top - previous_bottom < 1.5 * std::max(1.0, body)) {
        result += ' ';
      } else {
        result += "\n\n";
      }
    }
    if (heading != headings.end()) {
      result.append(std::min<size_t>(6, heading - headings.begin() + 1), '#');
      result += ' ';
    } else if (!marker.empty()) {
      result += marker;
      result += ' ';
    }
    result +=
      MarkdownSpan(page, std::span(row).subspan(marker.empty() ? 0 : 1));
    paragraph = is_paragraph;
    previous_left = first.left;
    previous_bottom = first.bottom;
  }
  return result;
}

template<Conversion conversion>
std::string Convert(ClientContext& context, PoDoFo::PdfMemDocument& document,
                    std::string_view layout) {
  std::string result;
  if constexpr (conversion == Conversion::Html) {
    result =
      "<!DOCTYPE html>\n<html><head><meta charset=\"utf-8\"></head><body>\n";
  } else if constexpr (conversion == Conversion::Xml) {
    result = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<pdf2xml>\n";
  }
  for (unsigned i = 0; i < document.GetPages().GetCount(); ++i) {
    context.InterruptCheck();
    const auto page =
      ExtractPage(context, document.GetPages().GetPageAt(i),
                  conversion == Conversion::Text && layout == "raw");
    if constexpr (conversion == Conversion::Text ||
                  conversion == Conversion::Markdown) {
      if (i) {
        result += "\n\n";
      }
      if constexpr (conversion == Conversion::Markdown) {
        result += Markdown(page);
      } else {
        result += PageTextContent(page, layout);
      }
    } else {
      if constexpr (conversion == Conversion::Html) {
        result += absl::StrFormat(
          "<div class=\"page\" id=\"page%u\" "
          "style=\"position:relative;width:%.2fpt;height:%.2fpt\">\n",
          i + 1, page.width, page.height);
      } else {
        result += absl::StrFormat(
          "<page number=\"%u\" width=\"%.2f\" height=\"%.2f\">\n", i + 1,
          page.width, page.height);
      }
      for (size_t j = 0; j < page.words.size(); ++j) {
        const auto& word = page.words[j];
        const auto escaped = EscapeMarkup(word.text);
        if constexpr (conversion == Conversion::Html) {
          result += absl::StrFormat(
            "<span "
            "style=\"position:absolute;left:%.2fpt;top:%.2fpt;font-size:%."
            "2fpt\">%s</span>\n",
            word.left, word.top, page.entries[j].FontSize, escaped);
        } else {
          result += absl::StrFormat(
            "<text top=\"%.2f\" left=\"%.2f\" width=\"%.2f\" "
            "height=\"%.2f\">%s</text>\n",
            word.top, word.left, word.right - word.left, word.bottom - word.top,
            escaped);
        }
      }
      result += conversion == Conversion::Html ? "</div>\n" : "</page>\n";
    }
  }
  if constexpr (conversion == Conversion::Html) {
    result += "</body></html>";
  } else if constexpr (conversion == Conversion::Xml) {
    result += "</pdf2xml>";
  }
  return result;
}

template<Conversion conversion>
void ConvertScalar(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& context = state.GetContext();
  UnifiedVectorFormat input;
  args.data[0].ToUnifiedFormat(input);
  UnifiedVectorFormat options;
  const bool has_options = args.ColumnCount() == 2;
  if (has_options) {
    args.data[1].ToUnifiedFormat(options);
  }
  const bool blob = args.data[0].GetType().id() == LogicalTypeId::BLOB;
  auto output = FlatVector::GetDataMutable<string_t>(result);
  for (idx_t row = 0; row < args.size(); ++row) {
    const auto index = input.sel->get_index(row);
    const auto option_index = has_options ? options.sel->get_index(row) : 0;
    if (!input.validity.RowIsValid(index) ||
        (has_options && !options.validity.RowIsValid(option_index))) {
      FlatVector::ValidityMutable(result).SetInvalid(row);
      continue;
    }
    std::string layout = "reading";
    if (has_options) {
      const auto option =
        UnifiedVectorFormat::GetData<string_t>(options)[option_index];
      layout = absl::AsciiStrToLower(
        std::string_view(option.GetData(), option.GetSize()));
      if (layout != "reading" && layout != "physical" && layout != "raw") {
        throw InvalidInputException(
          "pdf_to_text: layout must be reading, physical, or raw");
      }
    }
    context.InterruptCheck();
    const auto value = UnifiedVectorFormat::GetData<string_t>(input)[index];
    try {
      std::string bytes;
      std::unique_ptr<PoDoFo::PdfMemDocument> document;
      if (blob) {
        document = std::make_unique<PoDoFo::PdfMemDocument>();
        document->LoadFromBuffer(
          PoDoFo::bufferview{value.GetData(), value.GetSize()});
      } else {
        document = OpenDocument(context, OpenFileInfo(value.GetString()), {},
                                bytes, "PDF conversion");
      }
      output[row] = StringVector::AddString(
        result, Convert<conversion>(context, *document, layout));
    } catch (const PoDoFo::PdfError& error) {
      if (error.GetCode() == PoDoFo::PdfErrorCode::InvalidPassword) {
        throw InvalidInputException(
          "PDF conversion: PDF is encrypted; a password is required");
      }
      throw InvalidInputException("PDF conversion: could not convert PDF: %s",
                                  error.what());
    }
  }
}

template<Conversion conversion>
void RegisterConversion(ExtensionLoader& loader, const char* name) {
  ScalarFunctionSet functions(name);
  for (auto type : {LogicalType::VARCHAR, LogicalType::BLOB}) {
    if constexpr (conversion == Conversion::Markdown) {
      if (type == LogicalType::BLOB) {
        continue;
      }
    }
    ScalarFunction function({type}, LogicalType::VARCHAR,
                            ConvertScalar<conversion>);
    function.SetFallible();
    function.SetStability(type == LogicalType::VARCHAR
                            ? FunctionStability::VOLATILE
                            : FunctionStability::CONSISTENT);
    functions.AddFunction(function);
    if constexpr (conversion == Conversion::Text) {
      ScalarFunction layout_function({type, LogicalType::VARCHAR},
                                     LogicalType::VARCHAR,
                                     ConvertScalar<conversion>);
      layout_function.SetFallible();
      layout_function.SetStability(type == LogicalType::VARCHAR
                                     ? FunctionStability::VOLATILE
                                     : FunctionStability::CONSISTENT);
      functions.AddFunction(layout_function);
    }
  }
  loader.RegisterFunction(functions);
}

}  // namespace

std::string PageTextContent(const PageText& page, std::string_view layout) {
  if (layout == "reading" || layout == "auto") {
    return GetReadingOrderText(page.words, page.width);
  }
  if (layout == "physical") {
    return PhysicalText(page);
  }
  std::string result;
  for (const auto& entry : page.entries) {
    if (!result.empty()) {
      result += '\n';
    }
    result += entry.Text;
  }
  return result;
}

void LoadConversionFunctions(ExtensionLoader& loader) {
  RegisterConversion<Conversion::Text>(loader, "pdf_to_text");
  RegisterConversion<Conversion::Markdown>(loader, "pdf_to_markdown");
  RegisterConversion<Conversion::Html>(loader, "pdf_to_html");
  RegisterConversion<Conversion::Xml>(loader, "pdf_to_xml");
}

}  // namespace duckdb::pdf
