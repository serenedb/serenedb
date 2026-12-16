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

#include "iresearch/pdf/podofo_elements.hpp"

#include <absl/strings/ascii.h>
#include <podofo/main/PdfError.h>
#include <podofo/main/PdfPageCollection.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <limits>
#include <memory>
#include <numeric>
#include <string>
#include <utf8proc.hpp>
#include <vector>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/multi_file/table_function_multi_file.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/pdf/podofo_document.hpp"
#include "iresearch/pdf/podofo_text.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb::pdf {
namespace {

struct Element {
  uint32_t page;
  int32_t index;
  std::string type;
  std::string text;
  std::string font;
  double size;
  double left;
  double top;
  double right;
  double bottom;
  bool margin;
};

struct Chunk {
  std::string text;
  std::optional<std::string> heading;
  uint32_t first;
  uint32_t last;
};

struct ElementBind final : TableFunctionData {
  OpenFileInfo file;
  std::string password;
  uint32_t first = 1;
  uint32_t last = std::numeric_limits<int32_t>::max();
  size_t chunk_size = 1200;
  size_t overlap = 150;
  bool chunks = false;
  std::vector<LogicalType> types;
};

struct ElementGlobal final : GlobalTableFunctionState {
  std::atomic<bool> claimed{false};
};

struct ElementState final : LocalTableFunctionState {
  std::vector<Element> elements;
  std::vector<Chunk> chunks;
  size_t row = 0;
  bool loaded = false;
  std::vector<idx_t> columns;
  DataChunk rows;
};

size_t CharacterCount(std::string_view text) {
  return std::count_if(text.begin(), text.end(),
                       [](unsigned char c) { return (c & 0xc0) != 0x80; });
}

size_t CharacterOffset(std::string_view text, size_t count) {
  size_t offset = 0;
  while (offset < text.size() && count) {
    ++offset;
    while (offset < text.size() &&
           (static_cast<unsigned char>(text[offset]) & 0xc0) == 0x80) {
      ++offset;
    }
    --count;
  }
  return offset;
}

bool Uppercase(std::string_view text) {
  bool letter = false;
  while (!text.empty()) {
    utf8proc_int32_t code;
    const auto bytes =
      utf8proc_iterate(reinterpret_cast<const utf8proc_uint8_t*>(text.data()),
                       text.size(), &code);
    if (bytes <= 0) {
      return false;
    }
    const auto category = utf8proc_get_property(code)->category;
    if (category == UTF8PROC_CATEGORY_LL) {
      return false;
    }
    letter |= category == UTF8PROC_CATEGORY_LU;
    text.remove_prefix(bytes);
  }
  return letter;
}

std::vector<Element> PageElements(ClientContext& context, const PageText& page,
                                  uint32_t number) {
  std::vector<int32_t> lines, columns;
  GroupWords(page, lines, columns);
  std::vector<size_t> order(page.words.size());
  std::iota(order.begin(), order.end(), 0);
  std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    return lines[a] == lines[b] ? page.words[a].left < page.words[b].left
                                : lines[a] < lines[b];
  });
  std::vector<double> sizes, heights;
  for (size_t index : order) {
    sizes.push_back(page.entries[index].FontSize);
    heights.push_back(page.words[index].bottom - page.words[index].top);
  }
  if (order.empty()) {
    return {};
  }
  std::sort(sizes.begin(), sizes.end());
  std::sort(heights.begin(), heights.end());
  const double body = sizes[sizes.size() / 2];
  const double height = heights[heights.size() / 2];
  std::vector<Element> result;
  std::vector<size_t> block;
  int32_t block_column = -1;
  bool block_list = false;
  double previous_bottom = 0;
  double previous_size = 0;
  auto finish = [&] {
    if (block.empty()) {
      return;
    }
    Element element{number,
                    static_cast<int32_t>(result.size() + 1),
                    {},
                    {},
                    {},
                    0,
                    page.words[block.front()].left,
                    page.words[block.front()].top,
                    page.words[block.front()].right,
                    page.words[block.front()].bottom,
                    false};
    irs::containers::FlatHashMap<std::string, size_t> font_counts;
    std::vector<double> block_sizes;
    std::vector<TextWord> words;
    for (size_t index : block) {
      const auto& word = page.words[index];
      element.left = std::min(element.left, word.left);
      element.top = std::min(element.top, word.top);
      element.right = std::max(element.right, word.right);
      element.bottom = std::max(element.bottom, word.bottom);
      block_sizes.push_back(page.entries[index].FontSize);
      ++font_counts[page.entries[index].FontName];
      words.push_back(word);
    }
    std::sort(block_sizes.begin(), block_sizes.end());
    element.size = block_sizes[block_sizes.size() / 2];
    size_t best_count = 0;
    for (const auto& [font, count] : font_counts) {
      if (count > best_count || (count == best_count && font < element.font)) {
        element.font = font;
        best_count = count;
      }
    }
    element.text = GetReadingOrderText(words, page.width);
    std::replace(element.text.begin(), element.text.end(), '\n', ' ');
    const bool short_text = CharacterCount(element.text) < 200;
    element.type =
      block_list ? "list_item"
      : short_text && (element.size >= 1.15 * body || Uppercase(element.text))
        ? "heading"
      : block.size() >= 3 ? "paragraph"
                          : "other";
    element.margin =
      element.top < page.height * 0.12 || element.bottom > page.height * 0.88;
    result.push_back(std::move(element));
    block.clear();
  };
  for (size_t start = 0; start < order.size();) {
    context.InterruptCheck();
    size_t end = start + 1;
    while (end < order.size() && lines[order[end]] == lines[order[start]]) {
      ++end;
    }
    const auto first = order[start];
    const auto& word = page.words[first];
    const auto size = page.entries[first].FontSize;
    const bool list = !ListMarker(word.text).empty();
    if (!block.empty() && (columns[first] != block_column ||
                           word.top - previous_bottom > 0.6 * height ||
                           std::abs(size - previous_size) >
                             0.15 * std::max(size, previous_size) ||
                           list)) {
      finish();
    }
    if (block.empty()) {
      block_column = columns[first];
      block_list = list;
    }
    previous_bottom = word.bottom;
    for (size_t i = start; i < end; ++i) {
      block.push_back(order[i]);
      previous_bottom = std::max(previous_bottom, page.words[order[i]].bottom);
    }
    previous_size = size;
    start = end;
  }
  finish();
  return result;
}

void BuildChunks(ClientContext& context, const ElementBind& bind,
                 ElementState& state) {
  struct Part {
    size_t end;
    uint32_t page;
  };
  std::vector<Part> parts;
  Chunk current;
  std::optional<std::string> heading;
  std::string pending_heading;
  uint32_t heading_page = 0;
  bool has_new_content = false;
  size_t core_chars = 0;
  auto append = [&](std::string_view text, uint32_t page) {
    if (text.empty()) {
      return;
    }
    if (current.text.empty()) {
      current.first = page;
      current.heading = heading;
    } else {
      current.text += "\n\n";
    }
    current.text += text;
    core_chars += CharacterCount(text) + (core_chars ? 2 : 0);
    current.last = page;
    parts.push_back({current.text.size(), page});
  };
  auto flush = [&] {
    if (!has_new_content) {
      return;
    }
    state.chunks.push_back(current);
    std::string overlap;
    uint32_t first = current.last;
    if (bind.overlap && !current.text.empty()) {
      const size_t characters = CharacterCount(current.text);
      size_t begin = CharacterOffset(current.text, characters > bind.overlap
                                                     ? characters - bind.overlap
                                                     : 0);
      if (begin && !absl::ascii_isspace(current.text[begin - 1])) {
        while (begin < current.text.size() &&
               !absl::ascii_isspace(current.text[begin])) {
          ++begin;
        }
      }
      while (begin < current.text.size() &&
             absl::ascii_isspace(current.text[begin])) {
        ++begin;
      }
      overlap = current.text.substr(begin);
      for (const auto& part : parts) {
        if (part.end > begin) {
          first = part.page;
          break;
        }
      }
    }
    current = Chunk{std::move(overlap), heading, first, current.last};
    parts.clear();
    if (!current.text.empty()) {
      parts.push_back({current.text.size(), current.last});
    }
    has_new_content = false;
    core_chars = 0;
  };
  for (const auto& element : state.elements) {
    context.InterruptCheck();
    if (element.type == "heading") {
      if (!pending_heading.empty()) {
        pending_heading += "\n\n";
      } else {
        heading_page = element.page;
      }
      pending_heading += element.text;
      heading = element.text;
      continue;
    }
    std::string_view remaining = element.text;
    while (!remaining.empty()) {
      context.InterruptCheck();
      const size_t heading_chars = CharacterCount(pending_heading);
      const size_t required =
        CharacterCount(remaining) + heading_chars + (heading_chars ? 2 : 0);
      if (has_new_content && core_chars + required + 2 > bind.chunk_size) {
        flush();
      }
      if (!pending_heading.empty()) {
        append(pending_heading, heading_page);
        if (!has_new_content) {
          current.heading = heading;
        }
        pending_heading.clear();
      }
      const size_t used = core_chars + (core_chars ? 2 : 0);
      const size_t available =
        used < bind.chunk_size ? bind.chunk_size - used : bind.chunk_size;
      size_t end = CharacterOffset(remaining, available);
      if (end < remaining.size()) {
        const auto whitespace =
          remaining.substr(0, end).find_last_of(" \t\r\n");
        if (whitespace != std::string_view::npos && whitespace) {
          end = whitespace;
        }
      }
      append(remaining.substr(0, end), element.page);
      has_new_content = true;
      remaining.remove_prefix(end);
      while (!remaining.empty() && absl::ascii_isspace(remaining.front())) {
        remaining.remove_prefix(1);
      }
      if (!remaining.empty()) {
        flush();
      }
    }
  }
  if (!pending_heading.empty()) {
    std::string_view remaining = pending_heading;
    while (!remaining.empty()) {
      context.InterruptCheck();
      if (has_new_content &&
          core_chars + CharacterCount(remaining) + 2 > bind.chunk_size) {
        flush();
      }
      const auto used = core_chars + (core_chars ? 2 : 0);
      const auto available =
        used < bind.chunk_size ? bind.chunk_size - used : bind.chunk_size;
      auto end = CharacterOffset(remaining, available);
      if (end < remaining.size()) {
        const auto space = remaining.substr(0, end).find_last_of(" \t\r\n");
        if (space != std::string_view::npos && space) {
          end = space;
        }
      }
      append(remaining.substr(0, end), heading_page);
      has_new_content = true;
      remaining.remove_prefix(end);
      while (!remaining.empty() && absl::ascii_isspace(remaining.front())) {
        remaining.remove_prefix(1);
      }
      if (!remaining.empty()) {
        flush();
      }
    }
  }
  if (has_new_content) {
    state.chunks.push_back(std::move(current));
  }
}

void LoadElements(ClientContext& context, const ElementBind& bind,
                  ElementState& state) {
  std::string bytes;
  const auto document =
    OpenDocument(context, bind.file, bind.password, bytes, "PDF elements");
  const auto count = std::min(document->GetPages().GetCount(), bind.last);
  irs::containers::FlatHashMap<std::string, std::vector<uint32_t>> margin_pages;
  for (uint32_t page = bind.first - 1; page < count; ++page) {
    context.InterruptCheck();
    const auto text =
      ExtractPage(context, document->GetPages().GetPageAt(page), false);
    auto elements = PageElements(context, text, page + 1);
    for (auto& element : elements) {
      if (element.margin && element.type == "heading") {
        auto& pages = margin_pages[element.text];
        if (pages.empty() || pages.back() != page) {
          pages.push_back(page);
        }
      }
      state.elements.push_back(std::move(element));
    }
  }
  for (auto& element : state.elements) {
    if (element.margin && element.type == "heading" &&
        margin_pages[element.text].size() >= 5) {
      element.type = "other";
    }
  }
  if (bind.chunks) {
    BuildChunks(context, bind, state);
    state.elements.clear();
  }
  state.loaded = true;
}

std::unique_ptr<FunctionData> BindElements(ClientContext& context,
                                           TableFunctionBindInput& input,
                                           std::vector<LogicalType>& types,
                                           std::vector<Identifier>& names) {
  auto bind = std::make_unique<ElementBind>();
  bind->file = TableFunctionFileBindInput::GetFile(context, input);
  bind->chunks = input.table_function.GetName() == "pdf_chunks";
  for (const auto& [key, value] : input.named_parameters) {
    if (value.IsNull()) {
      throw InvalidInputException("PDF elements: options must not be NULL");
    }
    if (key == "password") {
      bind->password = StringValue::Get(value);
    } else if (key == "ocr" || key == "auto_ocr") {
      if (value.GetValue<bool>()) {
        throw InvalidInputException(
          "PDF elements: OCR is not supported by the PoDoFo backend");
      }
    } else {
      const auto number = value.GetValue<int64_t>();
      if (number < (key == "overlap" ? 0 : 1) ||
          number > std::numeric_limits<int32_t>::max()) {
        throw InvalidInputException("PDF elements: invalid page or chunk size");
      }
      if (key == "first_page") {
        bind->first = number;
      } else if (key == "last_page") {
        bind->last = number;
      } else if (key == "chunk_size") {
        bind->chunk_size = number;
      } else if (key == "overlap") {
        bind->overlap = number;
      }
    }
  }
  if (bind->first > bind->last) {
    throw InvalidInputException(
      "PDF elements: first_page must not exceed last_page");
  }
  if (bind->chunks && bind->overlap >= bind->chunk_size) {
    throw InvalidInputException(
      "pdf_chunks: overlap must be smaller than chunk_size");
  }
  if (bind->chunks) {
    names = {"file",     "chunk_idx", "text",   "page_start",
             "page_end", "n_chars",   "heading"};
    types = {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::VARCHAR,
             LogicalType::INTEGER, LogicalType::INTEGER, LogicalType::INTEGER,
             LogicalType::VARCHAR};
  } else {
    names = {"file",    "page_number", "element_idx", "element_type",
             "text",    "font_size",   "bbox_x0",     "bbox_y0",
             "bbox_x1", "bbox_y1",     "font_name"};
    types = {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::INTEGER,
             LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::DOUBLE,
             LogicalType::DOUBLE,  LogicalType::DOUBLE,  LogicalType::DOUBLE,
             LogicalType::DOUBLE,  LogicalType::VARCHAR};
  }
  bind->types = types;
  return bind;
}

std::unique_ptr<LocalTableFunctionState> InitElements(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState*) {
  auto state = std::make_unique<ElementState>();
  const auto& bind = input.bind_data->Cast<ElementBind>();
  const auto& file = TableFunctionFileInitInput::Get(input);
  for (const auto& column : input.column_indexes) {
    auto index = column.GetPrimaryIndex();
    if (file.virtual_columns) {
      const auto found = file.virtual_columns->find(index);
      if (found != file.virtual_columns->end()) {
        index = found->second;
      }
    }
    if (index == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
      index = bind.types.size();
    } else if (index >= bind.types.size()) {
      throw InternalException("PDF elements: unexpected projected column");
    }
    state->columns.push_back(index);
  }
  auto types = bind.types;
  types.push_back(LogicalType::BIGINT);
  state->rows.Initialize(context.client, types);
  return state;
}

void EmitElement(const ElementBind& bind, ElementState& state, idx_t row,
                 idx_t output) {
  for (const auto column : state.columns) {
    auto& out = state.rows.data[column];
    auto string = [&](std::string_view value) {
      FlatVector::GetDataMutable<string_t>(out)[output] =
        StringVector::AddString(out, value);
    };
    auto integer = [&](int32_t value) {
      FlatVector::GetDataMutable<int32_t>(out)[output] = value;
    };
    auto real = [&](double value) {
      FlatVector::GetDataMutable<double>(out)[output] = value;
    };
    if (column == bind.types.size()) {
      FlatVector::GetDataMutable<int64_t>(out)[output] = row;
    } else if (column == 0) {
      string(bind.file.path);
    } else if (bind.chunks) {
      const auto& chunk = state.chunks[row];
      switch (column) {
        case 1:
          integer(row + 1);
          break;
        case 2:
          string(chunk.text);
          break;
        case 3:
          integer(chunk.first);
          break;
        case 4:
          integer(chunk.last);
          break;
        case 5:
          integer(CharacterCount(chunk.text));
          break;
        case 6:
          if (chunk.heading) {
            string(*chunk.heading);
          } else {
            FlatVector::ValidityMutable(out).SetInvalid(output);
          }
          break;
      }
    } else {
      const auto& element = state.elements[row];
      switch (column) {
        case 1:
          integer(element.page);
          break;
        case 2:
          integer(element.index);
          break;
        case 3:
          string(element.type);
          break;
        case 4:
          string(element.text);
          break;
        case 5:
          real(element.size);
          break;
        case 6:
          real(element.left);
          break;
        case 7:
          real(element.top);
          break;
        case 8:
          real(element.right);
          break;
        case 9:
          real(element.bottom);
          break;
        case 10:
          string(element.font);
          break;
      }
    }
  }
}

template<bool lookup>
void ScanElements(ClientContext& context, TableFunctionInput& input,
                  DataChunk& output) {
  const auto& bind = input.bind_data->Cast<ElementBind>();
  auto& state = input.local_state->Cast<ElementState>();
  state.rows.Reset();
  if (!state.loaded) {
    try {
      LoadElements(context, bind, state);
    } catch (const PoDoFo::PdfError& error) {
      if (error.GetCode() == PoDoFo::PdfErrorCode::InvalidPassword) {
        throw InvalidInputException(
          "PDF elements: PDF is encrypted; supply the correct password");
      }
      throw InvalidInputException(
        "PDF elements: could not extract elements: %s", error.GetName());
    }
  }
  const size_t size = bind.chunks ? state.chunks.size() : state.elements.size();
  idx_t count = 0;
  if constexpr (lookup) {
    for (idx_t i = 0; i < input.pk_lookups.size(); ++i) {
      context.InterruptCheck();
      const auto key = input.pk_lookups[i];
      if (key >= 0 && static_cast<uint64_t>(key) < size) {
        EmitElement(bind, state, key, count);
        input.pk_survivors[count++] = i;
      }
    }
  } else {
    while (count < STANDARD_VECTOR_SIZE && state.row < size) {
      context.InterruptCheck();
      EmitElement(bind, state, state.row++, count++);
    }
  }
  state.rows.SetChildCardinality(count);
  for (idx_t i = 0; i < state.columns.size(); ++i) {
    output.data[i].Reference(state.rows.data[state.columns[i]]);
  }
  output.SetChildCardinality(count);
}

}  // namespace

void LoadElementFunctions(ExtensionLoader& loader) {
  for (const auto name : {"read_pdf_elements", "pdf_chunks"}) {
    FunctionSignature signature;
    signature.AddPositionalOnly("path", LogicalType::VARCHAR)
      .WithTypedKwargs("options", [name](TypedKwargs& options) {
        options.Add("password", LogicalType::VARCHAR)
          .Add("first_page", LogicalType::BIGINT)
          .Add("last_page", LogicalType::BIGINT)
          .Add("ocr", LogicalType::BOOLEAN)
          .Add("auto_ocr", LogicalType::BOOLEAN);
        if (std::string_view(name) == "pdf_chunks") {
          options.Add("chunk_size", LogicalType::INTEGER)
            .Add("overlap", LogicalType::INTEGER);
        }
      });
    TableFunction function{
      name,
      std::move(signature),
      ScanElements<false>,
      BindElements,
      [](ClientContext&,
         TableFunctionInitInput&) -> std::unique_ptr<GlobalTableFunctionState> {
        return std::make_unique<ElementGlobal>();
      },
      InitElements};
    function.projection_pushdown = true;
    function.get_virtual_columns = [](ClientContext&,
                                      optional_ptr<FunctionData>) {
      virtual_column_map_t columns;
      columns.emplace(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER,
                      TableColumn("file_row_number", LogicalType::BIGINT));
      return columns;
    };
    TableFunctionMultiFileSettings settings;
    settings.reader_type = "PDF";
    settings.claim_batch = [](ClientContext&, TableFunctionInput& input) {
      return !input.global_state->Cast<ElementGlobal>().claimed.exchange(true);
    };
    settings.lookup = ScanElements<true>;
    settings.row_id_names = {"file_index", "file_row_number"};
    loader.RegisterFunction(TableFunctionMultiFileWrapper::CreateFunctionSet(
      std::move(function), name, std::move(settings)));
  }
}

}  // namespace duckdb::pdf
