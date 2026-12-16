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

#include "iresearch/pdf/podofo_text.hpp"

#include <absl/strings/ascii.h>
#include <podofo/main/PdfArray.h>
#include <podofo/main/PdfCatalog.h>
#include <podofo/main/PdfDictionary.h>
#include <podofo/main/PdfError.h>
#include <podofo/main/PdfPageCollection.h>

#include <algorithm>
#include <atomic>
#include <limits>
#include <memory>
#include <string>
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
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb::pdf {

std::optional<std::string> PageLabel(ClientContext& context,
                                     const PoDoFo::PdfMemDocument& document,
                                     unsigned page) {
  const auto root = document.GetCatalog().GetDictionary().FindKey("PageLabels");
  if (!root) {
    return std::nullopt;
  }
  std::vector<const PoDoFo::PdfObject*> pending{root};
  irs::containers::FlatHashSet<const PoDoFo::PdfObject*> visited;
  const PoDoFo::PdfObject* selected = nullptr;
  int64_t start = -1;
  while (!pending.empty()) {
    context.InterruptCheck();
    const auto node = pending.back();
    pending.pop_back();
    if (!visited.insert(node).second || visited.size() > 100000) {
      throw InvalidInputException("PDF: cyclic or oversized page label tree");
    }
    const auto& dictionary = node->GetDictionary();
    if (const auto children = dictionary.FindKey("Kids")) {
      const auto& array = children->GetArray();
      if (array.GetSize() > 100000 - pending.size()) {
        throw InvalidInputException("PDF: oversized page label tree");
      }
      for (size_t i = 0; i < array.GetSize(); ++i) {
        pending.push_back(&array.MustFindAt(i));
      }
    }
    if (const auto numbers = dictionary.FindKey("Nums")) {
      const auto& array = numbers->GetArray();
      if (array.GetSize() % 2) {
        throw InvalidInputException("PDF: odd page label number array");
      }
      for (size_t i = 0; i < array.GetSize(); i += 2) {
        const auto key = array.MustFindAt(i).GetNumber();
        if (key >= 0 && key <= page && key > start) {
          start = key;
          selected = &array.MustFindAt(i + 1);
        }
      }
    }
  }
  if (!selected) {
    return std::nullopt;
  }
  const auto& dictionary = selected->GetDictionary();
  const auto prefix = dictionary.FindKey("P");
  std::string label =
    prefix ? std::string(prefix->GetString().GetString()) : std::string{};
  const auto style = dictionary.FindKey("S");
  if (!style) {
    return label;
  }
  const auto initial = dictionary.FindKey("St");
  const auto first = initial ? initial->GetNumber() : 1;
  if (first < 1 ||
      first > std::numeric_limits<int32_t>::max() - (page - start)) {
    throw InvalidInputException("PDF: page label number out of range");
  }
  int64_t number = first + page - start;
  const auto name = style->GetName().GetString();
  if (name == "D") {
    label += std::to_string(number);
  } else if (name == "A" || name == "a") {
    const auto count = (number - 1) / 26 + 1;
    if (count > 100000) {
      throw InvalidInputException("PDF: oversized alphabetic page label");
    }
    label.append(
      count, static_cast<char>((name == "A" ? 'A' : 'a') + (number - 1) % 26));
  } else if (name == "R" || name == "r") {
    if (number > 100000) {
      throw InvalidInputException("PDF: oversized Roman page label");
    }
    std::string roman;
    for (const auto& [value, digits] : {std::pair{1000, "M"},
                                        {900, "CM"},
                                        {500, "D"},
                                        {400, "CD"},
                                        {100, "C"},
                                        {90, "XC"},
                                        {50, "L"},
                                        {40, "XL"},
                                        {10, "X"},
                                        {9, "IX"},
                                        {5, "V"},
                                        {4, "IV"},
                                        {1, "I"}}) {
      while (number >= value) {
        roman += digits;
        number -= value;
      }
    }
    label += name == "r" ? absl::AsciiStrToLower(roman) : roman;
  } else {
    throw InvalidInputException("PDF: invalid page label numbering style");
  }
  return label;
}

namespace {

struct TextBind final : TableFunctionData {
  OpenFileInfo file;
  std::string password;
  std::string layout = "reading";
  uint32_t first = 1;
  uint32_t last = std::numeric_limits<int32_t>::max();
  bool lines = false;
  std::vector<LogicalType> types;
};

struct TextGlobal final : GlobalTableFunctionState {
  std::atomic<bool> claimed{false};
};

struct TextLocal final : LocalTableFunctionState {
  std::string bytes;
  std::unique_ptr<PoDoFo::PdfMemDocument> document;
  PageText text;
  std::string content;
  std::vector<std::string_view> lines;
  std::vector<int32_t> line_ids;
  std::vector<int32_t> column_ids;
  std::optional<std::string> label;
  uint32_t page = 0;
  uint32_t end = 0;
  size_t row = 0;
  bool loaded = false;
  std::vector<idx_t> columns;
  DataChunk rows;
};

std::unique_ptr<FunctionData> BindText(ClientContext& context,
                                       TableFunctionBindInput& input,
                                       std::vector<LogicalType>& types,
                                       std::vector<Identifier>& names) {
  auto bind = std::make_unique<TextBind>();
  bind->file = TableFunctionFileBindInput::GetFile(context, input);
  bind->lines = input.table_function.GetName() == "read_pdf_lines";
  bool physical = false;
  for (const auto& [key, value] : input.named_parameters) {
    if (value.IsNull()) {
      throw InvalidInputException("PDF text: options must not be NULL");
    }
    if (key == "password") {
      bind->password = StringValue::Get(value);
    } else if (key == "layout") {
      bind->layout = absl::AsciiStrToLower(StringValue::Get(value));
      if (bind->layout != "reading" && bind->layout != "auto" &&
          bind->layout != "physical" && bind->layout != "raw") {
        throw InvalidInputException(
          "PDF text: layout must be reading, physical, raw, or auto");
      }
    } else if (key == "parse_tables") {
      physical = value.GetValue<bool>();
    } else if (key == "ocr" || key == "auto_ocr") {
      if (value.GetValue<bool>()) {
        throw InvalidInputException(
          "PDF text: OCR is not supported by the PoDoFo backend");
      }
    } else {
      const auto number = value.GetValue<int64_t>();
      if (number < 1 || number > std::numeric_limits<int32_t>::max()) {
        throw InvalidInputException(
          "PDF text: page numbers must be between 1 and 2147483647");
      }
      (key == "first_page" ? bind->first : bind->last) = number;
    }
  }
  if (bind->first > bind->last) {
    throw InvalidInputException(
      "PDF text: first_page must not exceed last_page");
  }
  if (physical) {
    bind->layout = "physical";
  }
  if (bind->lines) {
    names = {"filename", "page", "line", "text", "label"};
    types = {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::INTEGER,
             LogicalType::VARCHAR, LogicalType::VARCHAR};
  } else {
    names = {"filename",     "page",       "word",        "x0",
             "y0",           "x1",         "y1",          "font_name",
             "font_size",    "source",     "confidence",  "line",
             "column_index", "page_width", "page_height", "label"};
    types = {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::VARCHAR,
             LogicalType::DOUBLE,  LogicalType::DOUBLE,  LogicalType::DOUBLE,
             LogicalType::DOUBLE,  LogicalType::VARCHAR, LogicalType::DOUBLE,
             LogicalType::VARCHAR, LogicalType::DOUBLE,  LogicalType::INTEGER,
             LogicalType::INTEGER, LogicalType::DOUBLE,  LogicalType::DOUBLE,
             LogicalType::VARCHAR};
  }
  bind->types = types;
  return bind;
}

std::unique_ptr<GlobalTableFunctionState> InitText(ClientContext&,
                                                   TableFunctionInitInput&) {
  return std::make_unique<TextGlobal>();
}

std::unique_ptr<LocalTableFunctionState> InitTextLocal(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState*) {
  auto state = std::make_unique<TextLocal>();
  const auto& bind = input.bind_data->Cast<TextBind>();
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
      throw InternalException("PDF text: unexpected projected column");
    }
    state->columns.push_back(index);
  }
  auto types = bind.types;
  types.push_back(LogicalType::BIGINT);
  state->rows.Initialize(context.client, types);
  return state;
}

void OpenText(ClientContext& context, const TextBind& bind, TextLocal& state) {
  state.document =
    OpenDocument(context, bind.file, bind.password, state.bytes, "PDF text");
  const auto count = state.document->GetPages().GetCount();
  if (count > std::numeric_limits<int32_t>::max()) {
    throw InvalidInputException("PDF text: too many pages");
  }
  state.page = std::min(bind.first - 1, count);
  state.end = std::min(bind.last, count);
}

}  // namespace

void GroupWords(const PageText& page, std::vector<int32_t>& line_ids,
                std::vector<int32_t>& column_ids) {
  const auto rows = TextRows(page);
  struct Gap {
    double left;
    double right;
    size_t count;
  };
  std::vector<Gap> gaps;
  for (const auto& row : rows) {
    for (size_t i = 1; i < row.size(); ++i) {
      const auto left = page.words[row[i - 1]].right;
      const auto right = page.words[row[i]].left;
      if (right - left < page.width * 0.15) {
        continue;
      }
      auto existing =
        std::find_if(gaps.begin(), gaps.end(), [&](const Gap& gap) {
          return std::min(gap.right, right) - std::max(gap.left, left) >=
                 page.width * 0.1;
        });
      if (existing == gaps.end()) {
        gaps.push_back({left, right, 1});
      } else {
        existing->left = std::max(existing->left, left);
        existing->right = std::min(existing->right, right);
        ++existing->count;
      }
    }
  }
  std::vector<double> boundaries;
  for (const auto& gap : gaps) {
    if (gap.count * 2 >= rows.size()) {
      boundaries.push_back((gap.left + gap.right) / 2);
    }
  }
  std::sort(boundaries.begin(), boundaries.end());
  line_ids.assign(page.words.size(), 0);
  column_ids.resize(page.words.size());
  for (size_t i = 0; i < page.words.size(); ++i) {
    const double center = (page.words[i].left + page.words[i].right) / 2;
    column_ids[i] =
      std::upper_bound(boundaries.begin(), boundaries.end(), center) -
      boundaries.begin();
  }
  int32_t line = 0;
  for (size_t column = 0; column <= boundaries.size(); ++column) {
    for (const auto& row : rows) {
      bool nonempty = false;
      for (size_t index : row) {
        if (static_cast<size_t>(column_ids[index]) != column) {
          continue;
        }
        if (!nonempty) {
          ++line;
          nonempty = true;
        }
        line_ids[index] = line;
      }
    }
  }
}

namespace {

void LoadTextPage(ClientContext& context, const TextBind& bind,
                  TextLocal& state) {
  state.text =
    ExtractPage(context, state.document->GetPages().GetPageAt(state.page),
                bind.lines && bind.layout == "raw");
  state.row = 0;
  state.label = PageLabel(context, *state.document, state.page);
  if (bind.lines) {
    state.content = PageTextContent(state.text, bind.layout);
    state.lines.clear();
    std::string_view rest = state.content;
    while (!rest.empty()) {
      const auto newline = rest.find('\n');
      state.lines.push_back(rest.substr(0, newline));
      if (newline == std::string_view::npos) {
        break;
      }
      rest.remove_prefix(newline + 1);
    }
  } else {
    GroupWords(state.text, state.line_ids, state.column_ids);
  }
  if ((bind.lines ? state.lines.size() : state.text.words.size()) >
      std::numeric_limits<int32_t>::max()) {
    throw InvalidInputException("PDF text: too many rows on a page");
  }
  state.loaded = true;
}

void PutString(Vector& out, idx_t row, std::string_view text) {
  FlatVector::GetDataMutable<string_t>(out)[row] =
    StringVector::AddString(out, text);
}

void EmitText(const TextBind& bind, TextLocal& state, idx_t output_row) {
  const auto index = state.row;
  for (const auto column : state.columns) {
    auto& out = state.rows.data[column];
    if (column == bind.types.size()) {
      FlatVector::GetDataMutable<int64_t>(out)[output_row] =
        (static_cast<int64_t>(state.page) << 32) | index;
    } else if (column == 0) {
      PutString(out, output_row, bind.file.path);
    } else if (column == 1) {
      FlatVector::GetDataMutable<int32_t>(out)[output_row] = state.page + 1;
    } else if (column == (bind.lines ? 4 : 15)) {
      if (state.label) {
        PutString(out, output_row, *state.label);
      } else {
        FlatVector::ValidityMutable(out).SetInvalid(output_row);
      }
    } else if (bind.lines) {
      if (column == 2) {
        FlatVector::GetDataMutable<int32_t>(out)[output_row] = index + 1;
      } else {
        PutString(out, output_row, state.lines[index]);
      }
    } else {
      const auto& word = state.text.words[index];
      const auto& entry = state.text.entries[index];
      switch (column) {
        case 2:
          PutString(out, output_row, word.text);
          break;
        case 3:
          FlatVector::GetDataMutable<double>(out)[output_row] = word.left;
          break;
        case 4:
          FlatVector::GetDataMutable<double>(out)[output_row] = word.top;
          break;
        case 5:
          FlatVector::GetDataMutable<double>(out)[output_row] = word.right;
          break;
        case 6:
          FlatVector::GetDataMutable<double>(out)[output_row] = word.bottom;
          break;
        case 7:
          PutString(out, output_row, entry.FontName);
          break;
        case 8:
          FlatVector::GetDataMutable<double>(out)[output_row] = entry.FontSize;
          break;
        case 9:
          PutString(out, output_row, "text");
          break;
        case 10:
          FlatVector::ValidityMutable(out).SetInvalid(output_row);
          break;
        case 11:
          FlatVector::GetDataMutable<int32_t>(out)[output_row] =
            state.line_ids[index];
          break;
        case 12:
          FlatVector::GetDataMutable<int32_t>(out)[output_row] =
            state.column_ids[index];
          break;
        case 13:
          FlatVector::GetDataMutable<double>(out)[output_row] =
            state.text.width;
          break;
        case 14:
          FlatVector::GetDataMutable<double>(out)[output_row] =
            state.text.height;
          break;
      }
    }
  }
}

void ProjectText(TextLocal& state, DataChunk& output, idx_t count) {
  state.rows.SetChildCardinality(count);
  for (idx_t i = 0; i < state.columns.size(); ++i) {
    output.data[i].Reference(state.rows.data[state.columns[i]]);
  }
  output.SetChildCardinality(count);
}

template<bool lookup>
void ScanText(ClientContext& context, TableFunctionInput& input,
              DataChunk& output) {
  const auto& bind = input.bind_data->Cast<TextBind>();
  auto& state = input.local_state->Cast<TextLocal>();
  state.rows.Reset();
  idx_t count = 0;
  try {
    if (!state.document) {
      OpenText(context, bind, state);
    }
    if constexpr (lookup) {
      for (idx_t i = 0; i < input.pk_lookups.size(); ++i) {
        context.InterruptCheck();
        const auto key = input.pk_lookups[i];
        if (key < 0) {
          continue;
        }
        const auto page = static_cast<uint64_t>(key) >> 32;
        const auto row = static_cast<uint32_t>(key);
        if (page < bind.first - 1 || page >= state.end) {
          continue;
        }
        if (!state.loaded || state.page != page) {
          state.page = page;
          LoadTextPage(context, bind, state);
        }
        if (row >=
            (bind.lines ? state.lines.size() : state.text.words.size())) {
          continue;
        }
        state.row = row;
        EmitText(bind, state, count);
        input.pk_survivors[count++] = i;
      }
    } else {
      while (count < STANDARD_VECTOR_SIZE && state.page < state.end) {
        context.InterruptCheck();
        if (!state.loaded) {
          LoadTextPage(context, bind, state);
        }
        if (state.row ==
            (bind.lines ? state.lines.size() : state.text.words.size())) {
          ++state.page;
          state.loaded = false;
          continue;
        }
        EmitText(bind, state, count++);
        ++state.row;
      }
    }
  } catch (const PoDoFo::PdfError& error) {
    if (error.GetCode() == PoDoFo::PdfErrorCode::InvalidPassword) {
      throw InvalidInputException(
        "PDF text: PDF is encrypted; supply the correct password");
    }
    throw InvalidInputException("PDF text: could not extract text: %s",
                                error.GetName());
  }
  ProjectText(state, output, count);
}

}  // namespace

void LoadTextFunctions(ExtensionLoader& loader) {
  for (const auto name :
       {"read_pdf_lines", "read_pdf_words", "read_pdf_layout"}) {
    FunctionSignature signature;
    signature.AddPositionalOnly("path", LogicalType::VARCHAR)
      .WithTypedKwargs("options", [](TypedKwargs& options) {
        options.Add("password", LogicalType::VARCHAR)
          .Add("first_page", LogicalType::BIGINT)
          .Add("last_page", LogicalType::BIGINT)
          .Add("layout", LogicalType::VARCHAR)
          .Add("parse_tables", LogicalType::BOOLEAN)
          .Add("ocr", LogicalType::BOOLEAN)
          .Add("auto_ocr", LogicalType::BOOLEAN);
      });
    TableFunction function{
      name,     std::move(signature), ScanText<false>, BindText,
      InitText, InitTextLocal};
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
      return !input.global_state->Cast<TextGlobal>().claimed.exchange(true);
    };
    settings.lookup = ScanText<true>;
    settings.row_id_names = {"file_index", "file_row_number"};
    loader.RegisterFunction(TableFunctionMultiFileWrapper::CreateFunctionSet(
      std::move(function), name, std::move(settings)));
  }
}

}  // namespace duckdb::pdf
