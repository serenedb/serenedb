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

#include "iresearch/pdf/podofo_reader.hpp"

#include <absl/strings/ascii.h>
#include <podofo/main/PdfError.h>
#include <podofo/main/PdfMath.h>
#include <podofo/main/PdfMemDocument.h>
#include <podofo/main/PdfPage.h>
#include <podofo/main/PdfPageCollection.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/multi_file/table_function_multi_file.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/extension/extension_loader.hpp"
#include "iresearch/pdf/podofo_convert.hpp"
#include "iresearch/pdf/podofo_document.hpp"
#include "iresearch/pdf/podofo_elements.hpp"
#include "iresearch/pdf/podofo_info.hpp"
#include "iresearch/pdf/podofo_inventory.hpp"
#include "iresearch/pdf/podofo_layout.hpp"
#include "iresearch/pdf/podofo_mutate.hpp"
#include "iresearch/pdf/podofo_stamp.hpp"
#include "iresearch/pdf/podofo_tables.hpp"
#include "iresearch/pdf/podofo_text.hpp"
#include "iresearch/pdf/podofo_write.hpp"

namespace duckdb {
namespace {

struct PdfBindData final : TableFunctionData {
  vector<OpenFileInfo> files;
  std::string password;
  uint32_t first_page = 1;
  uint32_t last_page = std::numeric_limits<uint32_t>::max();
  bool blocks = false;
  bool tables = false;
  bool raw = false;
  vector<LogicalType> types;
};

struct PdfGlobalState final : GlobalTableFunctionState {
  atomic<bool> claimed{false};
};

struct PdfState final : LocalTableFunctionState {
  size_t file = 0;
  std::string bytes;
  std::unique_ptr<PoDoFo::PdfMemDocument> document;
  std::vector<PoDoFo::PdfTextEntry> entries;
  std::vector<pdf::Table> tables;
  size_t table = 0;
  size_t table_row = 0;
  size_t entry = 0;
  uint32_t page = 0;
  uint32_t end_page = 0;
  double width = 0;
  double height = 0;
  bool page_loaded = false;
  bool found_text = false;
  bool project_content = false;
  bool project_filename = false;
  uint32_t page_row = 0;
  vector<idx_t> columns;
  DataChunk rows;
};

unique_ptr<FunctionData> PdfBind(ClientContext& context,
                                 TableFunctionBindInput& input,
                                 vector<LogicalType>& types,
                                 vector<Identifier>& names) {
  auto data = make_uniq<PdfBindData>();
  data->blocks = input.table_function.GetName() == "read_pdf_blocks";
  data->tables = input.table_function.GetName() == "read_pdf_tables";
  for (const auto& [key, value] : input.named_parameters) {
    if (value.IsNull()) {
      throw InvalidInputException("read_pdf: options must not be NULL");
    }
    if (key == "password") {
      data->password = StringValue::Get(value);
    } else if (key == "layout") {
      const auto layout = StringUtil::Lower(StringValue::Get(value));
      if (layout != "auto" && layout != "raw") {
        throw InvalidInputException("read_pdf: layout must be 'auto' or 'raw'");
      }
      data->raw = layout == "raw";
    } else {
      const auto page = value.GetValue<int64_t>();
      if (page < 1 || page > std::numeric_limits<uint32_t>::max()) {
        throw InvalidInputException(
          "read_pdf: page numbers must be between 1 and 4294967295");
      }
      if (key == "first_page") {
        data->first_page = page;
      } else {
        data->last_page = page;
      }
    }
  }
  if (data->first_page > data->last_page) {
    throw InvalidInputException(
      "read_pdf: first_page must not exceed last_page");
  }
  data->files.push_back(TableFunctionFileBindInput::GetFile(context, input));
  names = {"filename", "page", "text", "width", "height", "has_text_layer"};
  types = {LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::VARCHAR,
           LogicalType::DOUBLE,  LogicalType::DOUBLE, LogicalType::BOOLEAN};
  if (data->blocks) {
    names = {"filename", "page", "block", "text", "x", "y", "width", "height"};
    types = {LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::BIGINT,
             LogicalType::VARCHAR, LogicalType::DOUBLE, LogicalType::DOUBLE,
             LogicalType::DOUBLE,  LogicalType::DOUBLE};
  }
  if (data->tables) {
    names = {"filename", "page", "table_index", "row_index", "cells"};
    types = {LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::BIGINT,
             LogicalType::BIGINT, LogicalType::LIST(LogicalType::VARCHAR)};
  }
  data->types = types;
  return data;
}

unique_ptr<GlobalTableFunctionState> PdfInit(ClientContext&,
                                             TableFunctionInitInput&) {
  return make_uniq<PdfGlobalState>();
}

unique_ptr<LocalTableFunctionState> PdfInitLocal(ExecutionContext& context,
                                                 TableFunctionInitInput& input,
                                                 GlobalTableFunctionState*) {
  auto state = make_uniq<PdfState>();
  const auto& bind = input.bind_data->Cast<PdfBindData>();
  const auto& file_input = TableFunctionFileInitInput::Get(input);
  for (const auto& column : input.column_indexes) {
    auto index = column.GetPrimaryIndex();
    if (file_input.virtual_columns) {
      auto entry = file_input.virtual_columns->find(index);
      if (entry != file_input.virtual_columns->end()) {
        index = entry->second;
      }
    }
    if (index == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
      index = bind.types.size();
    } else if (index >= bind.types.size()) {
      throw InternalException("read_pdf: unexpected projected column");
    }
    state->columns.push_back(index);
    state->project_filename |= index == 0;
    state->project_content |= index == (bind.tables ? 4 : bind.blocks ? 3 : 2);
  }
  auto types = bind.types;
  types.push_back(LogicalType::BIGINT);
  state->rows.Initialize(context.client, types);
  return state;
}

bool PdfClaimBatch(ClientContext&, TableFunctionInput& input) {
  return !input.global_state->Cast<PdfGlobalState>().claimed.exchange(true);
}

void OpenPdf(ClientContext& context, const PdfBindData& bind, PdfState& state) {
  const auto& path = bind.files[state.file];
  state.document =
    pdf::OpenDocument(context, path, bind.password, state.bytes, "read_pdf");
  const auto pages = state.document->GetPages().GetCount();
  if (pages == 0) {
    throw InvalidInputException("read_pdf: PDF has no pages: %s", path.path);
  }
  if (bind.first_page > pages) {
    throw InvalidInputException(
      "read_pdf: first_page exceeds the PDF page count: %s", path.path);
  }
  state.page = bind.first_page - 1;
  state.end_page = std::min(bind.last_page, pages);
  state.found_text = false;
  state.page_loaded = false;
}

std::vector<pdf::TextWord> PageWords(const PdfState& state,
                                     bool rotate = false) {
  const auto& page = state.document->GetPages().GetPageAt(state.page);
  const auto raw = page.GetRectRaw().GetNormalized();
  const auto rotation = PoDoFo::GetFrameRotationTransform(
    raw, rotate ? page.GetRotationRadians() : 0);
  const auto rect = raw * rotation;
  std::vector<pdf::TextWord> words;
  words.reserve(state.entries.size());
  for (const auto& entry : state.entries) {
    const auto box =
      (entry.BoundingBox ? *entry.BoundingBox
                         : PoDoFo::Rect(entry.X, entry.Y, entry.Length, 1.0)) *
      rotation;
    words.push_back({box.X - rect.X, rect.GetTop() - box.GetTop(),
                     box.GetRight() - rect.X, rect.GetTop() - box.Y,
                     entry.Text});
  }
  return words;
}

void LoadPdfPage(ClientContext& context, const PdfBindData& bind,
                 PdfState& state) {
  context.InterruptCheck();
  state.entries.clear();
  state.entry = 0;
  state.page_row = 0;
  auto& page = state.document->GetPages().GetPageAt(state.page);
  PoDoFo::PdfTextExtractParams params;
  params.Flags = PoDoFo::PdfTextExtractFlags::ComputeBoundingBox;
  if (!bind.blocks && !bind.raw) {
    params.Flags =
      ::operator|(params.Flags, PoDoFo::PdfTextExtractFlags::TokenizeWords);
    params.Flags =
      ::operator|(params.Flags, PoDoFo::PdfTextExtractFlags::RawCoordinates);
  }
  params.AbortCheck = [&](const PoDoFo::AbortCheckInfo&) {
    context.InterruptCheck();
    return false;
  };
  page.ExtractTextTo(state.entries, params);
  std::erase_if(state.entries, [](const auto& entry) {
    return absl::StripAsciiWhitespace(entry.Text).empty();
  });
  const auto rect = page.GetRect();
  state.width = rect.Width;
  state.height = rect.Height;
  state.found_text |= !state.entries.empty();
  if (bind.tables) {
    auto interrupt = [&] { context.InterruptCheck(); };
    state.tables = pdf::GetRuledTables(pdf::GetPageRules(page, interrupt),
                                       PageWords(state, true), interrupt);
    state.table = state.table_row = 0;
  }
  state.page_loaded = true;
}

void SetPdfString(Vector& vector, size_t row, std::string_view text) {
  FlatVector::GetDataMutable<string_t>(vector)[row] =
    StringVector::AddString(vector, text);
}

void EmitPdfRow(const PdfBindData& bind, PdfState& state, DataChunk& output,
                idx_t count) {
  const auto row_id =
    bind.blocks || bind.tables
      ? (static_cast<uint64_t>(state.page) << 32) | state.page_row
      : state.page;
  if (row_id > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
      state.page_row == std::numeric_limits<uint32_t>::max()) {
    throw InvalidInputException(
      "read_pdf: too many rows for a stable row identifier");
  }
  FlatVector::GetDataMutable<int64_t>(output.data[bind.types.size()])[count] =
    static_cast<int64_t>(row_id);
  if (state.project_filename) {
    SetPdfString(output.data[0], count, bind.files[state.file].path);
  }
  FlatVector::GetDataMutable<int64_t>(output.data[1])[count] = state.page + 1;
  if (bind.tables) {
    const auto& rows = state.tables[state.table].rows;
    FlatVector::GetDataMutable<int64_t>(output.data[2])[count] =
      state.table + 1;
    FlatVector::GetDataMutable<int64_t>(output.data[3])[count] =
      state.table_row + 1;
    if (state.project_content) {
      auto& list = output.data[4];
      const auto& cells = rows[state.table_row];
      const auto offset = ListVector::GetListSize(list);
      ListVector::Reserve(list, offset + cells.size());
      auto& child = ListVector::GetChildMutable(list);
      for (size_t i = 0; i < cells.size(); ++i) {
        SetPdfString(child, offset + i, cells[i]);
      }
      ListVector::SetListSize(list, offset + cells.size());
      FlatVector::GetDataMutable<list_entry_t>(list)[count] = {offset,
                                                               cells.size()};
    }
    if (++state.table_row == rows.size()) {
      ++state.table;
      state.table_row = 0;
    }
  } else if (bind.blocks) {
    const auto& entry = state.entries[state.entry];
    FlatVector::GetDataMutable<int64_t>(output.data[2])[count] =
      state.entry + 1;
    if (state.project_content) {
      SetPdfString(output.data[3], count, entry.Text);
    }
    FlatVector::GetDataMutable<double>(output.data[4])[count] = entry.X;
    FlatVector::GetDataMutable<double>(output.data[5])[count] = entry.Y;
    if (entry.BoundingBox) {
      FlatVector::GetDataMutable<double>(output.data[6])[count] =
        entry.BoundingBox->Width;
      FlatVector::GetDataMutable<double>(output.data[7])[count] =
        entry.BoundingBox->Height;
    } else {
      FlatVector::SetNull(output.data[6], count, true);
      FlatVector::SetNull(output.data[7], count, true);
    }
    ++state.entry;
  } else {
    if (state.project_content) {
      std::string text;
      const auto page_rect = state.document->GetPages()
                               .GetPageAt(state.page)
                               .GetRectRaw()
                               .GetNormalized();
      if (!bind.raw) {
        text = pdf::GetReadingOrderText(PageWords(state), page_rect.Width);
      } else {
        for (const auto& entry : state.entries) {
          if (!text.empty()) {
            text.push_back('\n');
          }
          text.append(entry.Text);
        }
      }
      SetPdfString(output.data[2], count, text);
    }
    FlatVector::GetDataMutable<double>(output.data[3])[count] = state.width;
    FlatVector::GetDataMutable<double>(output.data[4])[count] = state.height;
    FlatVector::GetDataMutable<bool>(output.data[5])[count] =
      !state.entries.empty();
    ++state.page;
    state.page_loaded = false;
  }
  ++state.page_row;
}

void ProjectPdfRows(PdfState& state, DataChunk& output, idx_t count) {
  state.rows.SetChildCardinality(count);
  for (idx_t column = 0; column < state.columns.size(); ++column) {
    output.data[column].Reference(state.rows.data[state.columns[column]]);
  }
  output.SetChildCardinality(count);
}

void PdfScan(ClientContext& context, TableFunctionInput& input,
             DataChunk& output) {
  const auto& bind = input.bind_data->Cast<PdfBindData>();
  auto& state = input.local_state->Cast<PdfState>();
  state.rows.Reset();
  size_t count = 0;
  try {
    while (count < STANDARD_VECTOR_SIZE && state.file < bind.files.size()) {
      context.InterruptCheck();
      if (!state.document) {
        OpenPdf(context, bind, state);
      }
      if (state.page == state.end_page) {
        if (!state.found_text) {
          throw InvalidInputException(
            "read_pdf: selected pages have no extractable text; OCR is not "
            "supported: %s",
            bind.files[state.file].path);
        }
        state.entries.clear();
        state.document.reset();
        state.bytes.clear();
        ++state.file;
        continue;
      }
      if (!state.page_loaded) {
        LoadPdfPage(context, bind, state);
      }
      if ((bind.blocks && state.entry == state.entries.size()) ||
          (bind.tables && state.table == state.tables.size())) {
        ++state.page;
        state.page_loaded = false;
        continue;
      }
      EmitPdfRow(bind, state, state.rows, count++);
    }
  } catch (const std::length_error& error) {
    throw InvalidInputException("%s", error.what());
  } catch (const PoDoFo::PdfError& error) {
    if (error.GetCode() == PoDoFo::PdfErrorCode::InvalidPassword) {
      throw InvalidInputException(
        "read_pdf: PDF is encrypted; supply the correct password");
    }
    throw InvalidInputException("read_pdf: could not extract PDF text: %s",
                                error.GetName());
  }
  ProjectPdfRows(state, output, count);
}

void PdfLookup(ClientContext& context, TableFunctionInput& input,
               DataChunk& output) {
  const auto& bind = input.bind_data->Cast<PdfBindData>();
  auto& state = input.local_state->Cast<PdfState>();
  state.rows.Reset();
  idx_t count = 0;
  try {
    if (!state.document) {
      state.file = 0;
      OpenPdf(context, bind, state);
    }
    for (idx_t row = 0; row < input.pk_lookups.size(); ++row) {
      context.InterruptCheck();
      const auto key = input.pk_lookups[row];
      if (key < 0) {
        continue;
      }
      const auto page = bind.blocks || bind.tables
                          ? static_cast<uint64_t>(key) >> 32
                          : static_cast<uint64_t>(key);
      const auto page_row =
        bind.blocks || bind.tables ? static_cast<uint32_t>(key) : 0;
      if (page < bind.first_page - 1 || page >= state.end_page) {
        continue;
      }
      if (!state.page_loaded || state.page != page) {
        state.page = static_cast<uint32_t>(page);
        LoadPdfPage(context, bind, state);
      }
      state.page_row = page_row;
      if (bind.blocks) {
        if (page_row >= state.entries.size()) {
          continue;
        }
        state.entry = page_row;
      } else if (bind.tables) {
        state.table = 0;
        state.table_row = page_row;
        while (state.table < state.tables.size() &&
               state.table_row >= state.tables[state.table].rows.size()) {
          state.table_row -= state.tables[state.table++].rows.size();
        }
        if (state.table == state.tables.size()) {
          continue;
        }
      }
      EmitPdfRow(bind, state, state.rows, count);
      input.pk_survivors[count++] = row;
    }
  } catch (const std::length_error& error) {
    throw InvalidInputException("%s", error.what());
  } catch (const PoDoFo::PdfError& error) {
    if (error.GetCode() == PoDoFo::PdfErrorCode::InvalidPassword) {
      throw InvalidInputException(
        "read_pdf: PDF is encrypted; supply the correct password");
    }
    throw InvalidInputException("read_pdf: could not extract PDF text: %s",
                                error.GetName());
  }
  ProjectPdfRows(state, output, count);
}

virtual_column_map_t PdfVirtualColumns(ClientContext&,
                                       optional_ptr<FunctionData>) {
  virtual_column_map_t columns;
  columns.emplace(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER,
                  TableColumn("file_row_number", LogicalType::BIGINT));
  return columns;
}

}  // namespace

void RegisterPdfExtension(ExtensionLoader& loader) {
  pdf::LoadConversionFunctions(loader);
  pdf::LoadWriteFunctions(loader);
  pdf::LoadMutationFunctions(loader);
  pdf::LoadTextFunctions(loader);
  pdf::LoadInfoFunctions(loader);
  pdf::LoadStampFunctions(loader);
  pdf::LoadElementFunctions(loader);
  pdf::LoadInventoryFunctions(loader);
  pdf::LoadInspectionFunctions(loader);
  for (const auto name : {"read_pdf", "read_pdf_blocks", "read_pdf_tables"}) {
    FunctionSignature signature;
    signature.AddPositionalOnly("path", LogicalType::VARCHAR)
      .WithTypedKwargs("options", [name](TypedKwargs& options) {
        options.Add("password", LogicalType::VARCHAR)
          .Add("first_page", LogicalType::BIGINT)
          .Add("last_page", LogicalType::BIGINT);
        if (std::string_view(name) == "read_pdf") {
          options.Add("layout", LogicalType::VARCHAR);
        }
      });
    TableFunction function{name,    std::move(signature), PdfScan, PdfBind,
                           PdfInit, PdfInitLocal};
    function.projection_pushdown = true;
    function.get_virtual_columns = PdfVirtualColumns;
    TableFunctionMultiFileSettings settings;
    settings.reader_type = "PDF";
    settings.claim_batch = PdfClaimBatch;
    settings.lookup = PdfLookup;
    settings.row_id_names = {"file_index", "file_row_number"};
    loader.RegisterFunction(TableFunctionMultiFileWrapper::CreateFunctionSet(
      std::move(function), name, std::move(settings)));
  }
}

}  // namespace duckdb
