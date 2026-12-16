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

#include "iresearch/pdf/podofo_mutate.hpp"

#include <absl/strings/str_format.h>
#include <fast_float/fast_float.h>
#include <podofo/main/PdfError.h>
#include <podofo/main/PdfPage.h>
#include <podofo/main/PdfPageCollection.h>

#include <filesystem>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/pdf/podofo_document.hpp"
#include "iresearch/pdf/podofo_write.hpp"

namespace duckdb::pdf {
namespace {

enum class Mutation {
  Merge,
  Rotate,
  Pages,
  Encrypt,
  Decrypt,
};

struct SplitBind final : TableFunctionData {
  std::string input;
  std::string directory;
};

struct SplitState final : GlobalTableFunctionState {
  std::string bytes;
  std::unique_ptr<PoDoFo::PdfMemDocument> document;
  uint32_t page = 0;
};

std::unique_ptr<FunctionData> BindSplit(ClientContext& context,
                                        TableFunctionBindInput& input,
                                        std::vector<LogicalType>& types,
                                        std::vector<Identifier>& names) {
  if (input.inputs[0].IsNull() || input.inputs[1].IsNull()) {
    throw BinderException("pdf_split: paths must not be NULL");
  }
  auto bind = std::make_unique<SplitBind>();
  bind->input = StringValue::Get(input.inputs[0]);
  bind->directory = StringValue::Get(input.inputs[1]);
  CheckOutputPath(context, bind->directory, {bind->input});
  names = {"page", "file"};
  types = {LogicalType::INTEGER, LogicalType::VARCHAR};
  return bind;
}

std::unique_ptr<GlobalTableFunctionState> InitSplit(ClientContext&,
                                                    TableFunctionInitInput&) {
  return std::make_unique<SplitState>();
}

void ScanSplit(ClientContext& context, TableFunctionInput& input,
               DataChunk& output) {
  const auto& bind = input.bind_data->Cast<SplitBind>();
  auto& state = input.global_state->Cast<SplitState>();
  auto& fs = FileSystem::GetFileSystem(context);
  idx_t row = 0;
  try {
    if (!state.document) {
      state.document = OpenDocument(context, OpenFileInfo(bind.input), {},
                                    state.bytes, "pdf_split");
      if (state.document->GetPages().GetCount() >
          std::numeric_limits<int32_t>::max()) {
        throw InvalidInputException(
          "pdf_split: page count exceeds INTEGER range");
      }
      fs.CreateDirectory(bind.directory);
    }
    const auto count = state.document->GetPages().GetCount();
    const auto digits = std::to_string(count).size();
    const auto stem = std::filesystem::path(bind.input).stem().string();
    while (row < STANDARD_VECTOR_SIZE && state.page < count) {
      context.InterruptCheck();
      const auto path =
        fs.JoinPath(bind.directory,
                    absl::StrFormat("%s_p%0*u.pdf", stem,
                                    static_cast<int>(digits), state.page + 1));
      CheckOutputPath(context, path, {bind.input});
      PoDoFo::PdfMemDocument part;
      part.GetPages().AppendDocumentPages(*state.document, state.page, 1);
      SaveDocument(context, part, path);
      FlatVector::GetDataMutable<int32_t>(output.data[0])[row] = ++state.page;
      FlatVector::GetDataMutable<string_t>(output.data[1])[row] =
        StringVector::AddString(output.data[1], path);
      ++row;
    }
  } catch (const PoDoFo::PdfError& error) {
    throw InvalidInputException("pdf_split: could not split PDF: %s",
                                error.GetName());
  }
  output.SetChildCardinality(row);
}

uint32_t PageNumber(std::string_view token, uint32_t count) {
  if (token == "z") {
    return count - 1;
  }
  bool reverse = token.starts_with('r');
  if (reverse) {
    token.remove_prefix(1);
  }
  uint32_t value = 0;
  const auto parsed =
    fast_float::from_chars(token.data(), token.data() + token.size(), value);
  if (parsed.ec != std::errc{} || parsed.ptr != token.data() + token.size() ||
      value == 0 || value > count) {
    throw InvalidInputException(
      "PDF: page range contains an invalid page number");
  }
  return reverse ? count - value : value - 1;
}

std::vector<uint32_t> SelectPages(std::string_view range, uint32_t count,
                                  ClientContext& context) {
  if (count == 0 || range.empty()) {
    throw InvalidInputException("PDF: page selection must not be empty");
  }
  std::vector<uint32_t> result;
  if (range == "all") {
    result.reserve(count);
    for (uint32_t page = 0; page < count; ++page) {
      context.InterruptCheck();
      result.push_back(page);
    }
    return result;
  }
  for (;;) {
    context.InterruptCheck();
    const auto comma = range.find(',');
    const auto item = range.substr(0, comma);
    const auto dash = item.find('-');
    const auto first = PageNumber(item.substr(0, dash), count);
    const auto last = dash == std::string_view::npos
                        ? first
                        : PageNumber(item.substr(dash + 1), count);
    for (auto page = first;; first <= last ? ++page : --page) {
      context.InterruptCheck();
      result.push_back(page);
      if (page == last) {
        break;
      }
    }
    if (comma == std::string_view::npos) {
      return result;
    }
    range.remove_prefix(comma + 1);
  }
}

void Mutate(DataChunk& args, ExpressionState& state, Vector& result,
            Mutation kind) {
  auto& context = state.GetContext();
  std::vector<UnifiedVectorFormat> values(args.ColumnCount());
  for (idx_t col = 0; col < values.size(); ++col) {
    args.data[col].ToUnifiedFormat(values[col]);
  }
  UnifiedVectorFormat paths;
  if (kind == Mutation::Merge) {
    ListVector::GetChild(args.data[0]).ToUnifiedFormat(paths);
  }
  result.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(result, args.size());
  for (idx_t row = 0; row < args.size(); ++row) {
    context.InterruptCheck();
    bool valid = true;
    for (const auto& column : values) {
      valid &= column.validity.RowIsValid(column.sel->get_index(row));
    }
    if (!valid) {
      FlatVector::SetNull(result, row, true);
      continue;
    }
    auto text = [&](idx_t column) {
      const auto& format = values[column];
      return format.GetData<string_t>()[format.sel->get_index(row)].GetString();
    };
    const auto output = text(1);
    std::vector<std::string> inputs;
    if (kind == Mutation::Merge) {
      const auto list =
        values[0].GetData<list_entry_t>()[values[0].sel->get_index(row)];
      if (list.length == 0) {
        throw InvalidInputException("pdf_merge: input list must not be empty");
      }
      for (idx_t i = 0; i < list.length; ++i) {
        const auto index = paths.sel->get_index(list.offset + i);
        if (!paths.validity.RowIsValid(index)) {
          throw InvalidInputException(
            "pdf_merge: input paths must not be NULL");
        }
        inputs.push_back(paths.GetData<string_t>()[index].GetString());
      }
    } else {
      inputs.push_back(text(0));
    }
    CheckOutputPath(context, output, inputs);
    try {
      std::string bytes;
      std::unique_ptr<PoDoFo::PdfMemDocument> document;
      if (kind == Mutation::Merge) {
        document = std::make_unique<PoDoFo::PdfMemDocument>();
        for (const auto& path : inputs) {
          context.InterruptCheck();
          auto source =
            OpenDocument(context, OpenFileInfo(path), {}, bytes, "pdf_merge");
          document->GetPages().AppendDocumentPages(*source);
        }
      } else {
        document =
          OpenDocument(context, OpenFileInfo(inputs[0]),
                       kind == Mutation::Decrypt ? text(2) : "", bytes, "PDF");
      }
      if (kind == Mutation::Pages) {
        auto selected = std::make_unique<PoDoFo::PdfMemDocument>();
        for (const auto page :
             SelectPages(text(2), document->GetPages().GetCount(), context)) {
          context.InterruptCheck();
          selected->GetPages().AppendDocumentPages(*document, page, 1);
        }
        document = std::move(selected);
      } else if (kind == Mutation::Rotate) {
        const auto degrees =
          values[2].GetData<int32_t>()[values[2].sel->get_index(row)];
        if (degrees % 90 != 0) {
          throw InvalidInputException(
            "pdf_rotate: degrees must be a multiple of 90");
        }
        for (const auto page :
             SelectPages(values.size() == 4 ? text(3) : "all",
                         document->GetPages().GetCount(), context)) {
          auto& target = document->GetPages().GetPageAt(page);
          target.SetRotation(
            (static_cast<int>(target.GetRotation()) + degrees % 360 + 360) %
            360);
        }
      } else if (kind == Mutation::Encrypt) {
        document->SetEncrypted(text(2), values.size() == 4 ? text(3) : text(2));
      } else if (kind == Mutation::Decrypt) {
        document->SetEncrypt(nullptr);
      }
      SaveDocument(context, *document, output);
    } catch (const PoDoFo::PdfError& error) {
      throw InvalidInputException("PDF: could not modify document: %s",
                                  error.GetName());
    }
    FlatVector::GetDataMutable<string_t>(result)[row] =
      StringVector::AddString(result, output);
  }
}

}  // namespace

void LoadMutationFunctions(BuiltinFunctions& loader) {
  loader.AddFunction(TableFunction("pdf_split",
                                   {LogicalType::VARCHAR, LogicalType::VARCHAR},
                                   ScanSplit, BindSplit, InitSplit));
  auto add = [&](const char* name, std::vector<LogicalType> types,
                 Mutation kind) {
    ScalarFunction function(
      name, std::move(types), LogicalType::VARCHAR,
      [kind](DataChunk& args, ExpressionState& state, Vector& out) {
        Mutate(args, state, out, kind);
      });
    function.SetStability(FunctionStability::VOLATILE);
    function.SetFallible();
    loader.AddFunction(function);
  };
  const auto& text = LogicalType::VARCHAR;
  add("pdf_merge", {LogicalType::LIST(text), text}, Mutation::Merge);
  add("pdf_pages", {text, text, text}, Mutation::Pages);
  add("pdf_rotate", {text, text, LogicalType::INTEGER}, Mutation::Rotate);
  add("pdf_rotate", {text, text, LogicalType::INTEGER, text}, Mutation::Rotate);
  add("pdf_encrypt", {text, text, text}, Mutation::Encrypt);
  add("pdf_encrypt", {text, text, text, text}, Mutation::Encrypt);
  add("pdf_decrypt", {text, text, text}, Mutation::Decrypt);
}

}  // namespace duckdb::pdf
