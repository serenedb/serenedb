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

#include "iresearch/pdf/podofo_inventory.hpp"

#include <podofo/main/PdfArray.h>
#include <podofo/main/PdfCatalog.h>
#include <podofo/main/PdfDictionary.h>
#include <podofo/main/PdfEncrypt.h>
#include <podofo/main/PdfError.h>
#include <podofo/main/PdfFont.h>
#include <podofo/main/PdfFontMetrics.h>
#include <podofo/main/PdfPage.h>
#include <podofo/main/PdfPageCollection.h>
#include <podofo/main/PdfTrailer.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/pdf/podofo_document.hpp"
#include "iresearch/pdf/podofo_info.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb::pdf {
namespace {

using Object = PoDoFo::PdfObject;

enum class InventoryKind {
  Permissions,
  Fonts,
  Annotations,
};

struct InventoryBind final : TableFunctionData {
  std::vector<OpenFileInfo> files;
  std::string password;
  InventoryKind kind;
};

struct InventoryState final : GlobalTableFunctionState {
  idx_t file = 0;
  unsigned page = 0;
  idx_t row = 0;
  std::vector<std::vector<Value>> rows;
  std::string bytes;
  std::unique_ptr<PoDoFo::PdfMemDocument> document;
};

const Object* Key(const Object* object, std::string_view key) {
  return object && object->IsDictionary() ? object->GetDictionary().FindKey(key)
                                          : nullptr;
}

std::string_view Name(const Object* object) {
  return object && object->IsName() ? object->GetName().GetString()
                                    : std::string_view();
}

Value Text(const Object* object) {
  return object && object->IsString() ? Value(object->GetString().GetString())
                                      : Value(LogicalType::VARCHAR);
}

Value Hex(const Object* object) {
  if (!object || !object->IsString()) {
    return Value(LogicalType::VARCHAR);
  }
  static constexpr char digits[] = "0123456789abcdef";
  std::string result;
  for (const unsigned char byte : object->GetString().GetRawData()) {
    result += digits[byte >> 4];
    result += digits[byte & 15];
  }
  return Value(result);
}

bool Javascript(ClientContext& context, const Object& catalog) {
  std::vector<const Object*> pending{&catalog};
  irs::containers::FlatHashSet<const Object*> seen;
  while (!pending.empty()) {
    context.InterruptCheck();
    const auto object = pending.back();
    pending.pop_back();
    if (!object || !seen.insert(object).second) {
      continue;
    }
    if (seen.size() > 1000000) {
      throw InvalidInputException(
        "pdf_permissions: PDF object graph exceeds inspection limit");
    }
    if (object->IsDictionary()) {
      if (Name(Key(object, "S")) == "JavaScript" ||
          Key(Key(object, "Names"), "JavaScript")) {
        return true;
      }
      for (const auto& [name, child] :
           object->GetDictionary().GetIndirectIterator()) {
        pending.push_back(child);
      }
    } else if (object->IsArray()) {
      const auto& array = object->GetArray();
      for (unsigned i = 0; i < array.GetSize(); ++i) {
        pending.push_back(array.FindAt(i));
      }
    }
  }
  return false;
}

std::string Mode(std::string_view mode, bool layout) {
  if (layout) {
    for (const auto& [pdf, sql] : {std::pair{"SinglePage", "single_page"},
                                   {"OneColumn", "one_column"},
                                   {"TwoColumnLeft", "two_column_left"},
                                   {"TwoColumnRight", "two_column_right"},
                                   {"TwoPageLeft", "two_page_left"},
                                   {"TwoPageRight", "two_page_right"}}) {
      if (mode == pdf) {
        return sql;
      }
    }
    return "no_layout";
  }
  for (const auto& [pdf, sql] : {std::pair{"UseOutlines", "use_outlines"},
                                 {"UseThumbs", "use_thumbs"},
                                 {"FullScreen", "fullscreen"},
                                 {"UseOC", "use_oc"},
                                 {"UseAttachments", "use_attach"}}) {
    if (mode == pdf) {
      return sql;
    }
  }
  return "use_none";
}

std::vector<Value> Permissions(ClientContext& context,
                               const InventoryBind& bind,
                               InventoryState& state) {
  auto& document = *state.document;
  const auto encrypt = document.GetEncrypt();
  const auto& catalog = document.GetCatalog().GetObject();
  const auto form = Key(&catalog, "AcroForm");
  const auto ids = Key(&document.GetTrailer().GetObject(), "ID");
  const auto id = [&](unsigned index) -> const Object* {
    return ids && ids->IsArray() && index < ids->GetArray().GetSize()
             ? ids->GetArray().FindAt(index)
             : nullptr;
  };
  return {Value(bind.files[state.file].path),
          Value::BOOLEAN(document.IsEncrypted()),
          Value::BOOLEAN(false),
          Value::BOOLEAN(!encrypt || encrypt->IsPrintAllowed()),
          Value::BOOLEAN(!encrypt || encrypt->IsHighPrintAllowed()),
          Value::BOOLEAN(!encrypt || encrypt->IsEditAllowed()),
          Value::BOOLEAN(!encrypt || encrypt->IsCopyAllowed()),
          Value::BOOLEAN(!encrypt || encrypt->IsEditNotesAllowed()),
          Value::BOOLEAN(!encrypt || encrypt->IsFillAndSignAllowed()),
          Value::BOOLEAN(!encrypt || encrypt->IsAccessibilityAllowed()),
          Value::BOOLEAN(!encrypt || encrypt->IsDocAssemblyAllowed()),
          Value::BOOLEAN(Javascript(context, catalog)),
          Value(!form              ? "none"
                : Key(form, "XFA") ? "xfa"
                                   : "acro"),
          Value::BOOLEAN(IsLinearized(state.bytes)),
          Value(Mode(Name(Key(&catalog, "PageMode")), false)),
          Value(Mode(Name(Key(&catalog, "PageLayout")), true)),
          Hex(id(0)),
          Hex(id(1))};
}

void Fonts(ClientContext& context, const InventoryBind& bind,
           InventoryState& state) {
  const auto& page = state.document->GetPages().GetPageAt(state.page);
  std::vector<const Object*> pending{
    page.GetObject().GetDictionary().FindKeyParent("Resources")};
  irs::containers::FlatHashSet<const Object*> resources;
  irs::containers::FlatHashSet<const Object*> fonts;
  while (!pending.empty()) {
    context.InterruptCheck();
    const auto resource = pending.back();
    pending.pop_back();
    if (!resource || !resource->IsDictionary() ||
        !resources.insert(resource).second) {
      continue;
    }
    if (resources.size() > 100000 || fonts.size() > 100000) {
      throw InvalidInputException(
        "pdf_fonts: PDF resource graph exceeds inspection limit");
    }
    const auto dictionary = Key(resource, "Font");
    if (dictionary && dictionary->IsDictionary()) {
      for (const auto& [key, font] :
           dictionary->GetDictionary().GetIndirectIterator()) {
        if (!font || !font->IsDictionary() || !fonts.insert(font).second) {
          continue;
        }
        const auto subtype = Name(Key(font, "Subtype"));
        const Object* metrics = font;
        if (subtype == "Type0") {
          const auto descendants = Key(font, "DescendantFonts");
          if (descendants && descendants->IsArray() &&
              descendants->GetArray().GetSize()) {
            metrics = descendants->GetArray().FindAt(0);
          }
        }
        const auto descriptor = Key(metrics, "FontDescriptor");
        const auto file1 = Key(descriptor, "FontFile");
        const auto file2 = Key(descriptor, "FontFile2");
        const auto file3 = Key(descriptor, "FontFile3");
        const bool embedded = (file1 && file1->HasStream()) ||
                              (file2 && file2->HasStream()) ||
                              (file3 && file3->HasStream());
        const auto encoding = Name(Key(file3, "Subtype"));
        std::string type = "unknown";
        if (subtype == "Type1" || subtype == "MMType1") {
          type = encoding == "OpenType" ? "type1c_ot"
                 : encoding == "Type1C" ? "type1c"
                                        : "type1";
        } else if (subtype == "TrueType") {
          type = encoding == "OpenType" ? "truetype_ot" : "truetype";
        } else if (subtype == "Type3") {
          type = "type3";
        } else if (subtype == "Type0") {
          if (Name(Key(metrics, "Subtype")) == "CIDFontType2") {
            type = encoding == "OpenType" ? "cid_truetype_ot" : "cid_truetype";
          } else if (Name(Key(metrics, "Subtype")) == "CIDFontType0") {
            type = encoding == "OpenType"        ? "cid_type0c_ot"
                   : encoding == "CIDFontType0C" ? "cid_type0c"
                                                 : "cid_type0";
          }
        }
        auto name = Name(Key(font, "BaseFont"));
        if (name.empty()) {
          name = Name(Key(metrics, "BaseFont"));
        }
        const bool subset =
          name.size() > 7 && name[6] == '+' &&
          std::all_of(name.begin(), name.begin() + 6,
                      [](char c) { return c >= 'A' && c <= 'Z'; });
        Value font_file(LogicalType::VARCHAR);
        if (!embedded && subtype != "Type3") {
          std::unique_ptr<const PoDoFo::PdfFont> parsed;
          if (PoDoFo::PdfFont::TryCreateFromObject(*font, parsed) &&
              !parsed->GetMetrics().GetFilePath().empty()) {
            font_file = Value(parsed->GetMetrics().GetFilePath());
          }
        }
        state.rows.push_back({Value(bind.files[state.file].path),
                              Value::INTEGER(state.page + 1),
                              name.empty() ? Value(LogicalType::VARCHAR)
                                           : Value(std::string(name)),
                              Value(type), Value::BOOLEAN(embedded),
                              Value::BOOLEAN(subset), std::move(font_file)});
        pending.push_back(Key(font, "Resources"));
      }
    }
    for (const auto category : {"XObject", "Pattern"}) {
      const auto objects = Key(resource, category);
      if (objects && objects->IsDictionary()) {
        for (const auto& [name, object] :
             objects->GetDictionary().GetIndirectIterator()) {
          pending.push_back(Key(object, "Resources"));
        }
      }
    }
  }
}

void Annotations(ClientContext& context, const InventoryBind& bind,
                 InventoryState& state) {
  const auto& page = state.document->GetPages().GetPageAt(state.page);
  const auto annotations = Key(&page.GetObject(), "Annots");
  if (!annotations || !annotations->IsArray()) {
    return;
  }
  const auto& array = annotations->GetArray();
  for (unsigned index = 0; index < array.GetSize(); ++index) {
    context.InterruptCheck();
    const auto annotation = array.FindAt(index);
    if (!annotation || !annotation->IsDictionary()) {
      continue;
    }
    const auto action = Key(annotation, "A");
    auto subtype = Name(Key(annotation, "Subtype"));
    std::vector<Value> row{
      Value(bind.files[state.file].path), Value::INTEGER(state.page + 1),
      subtype.empty() ? Value(LogicalType::VARCHAR)
                      : Value(std::string(subtype)),
      Text(Key(annotation, "Contents")),
      Name(Key(action, "S")) == "URI" ? Text(Key(action, "URI"))
                                      : Value(LogicalType::VARCHAR)};
    const auto rect = Key(annotation, "Rect");
    for (unsigned coordinate = 0; coordinate < 4; ++coordinate) {
      const auto number =
        rect && rect->IsArray() && rect->GetArray().GetSize() > coordinate
          ? rect->GetArray().FindAt(coordinate)
          : nullptr;
      row.push_back(number && number->IsNumberOrReal()
                      ? Value::DOUBLE(number->GetReal())
                      : Value(LogicalType::DOUBLE));
    }
    state.rows.push_back(std::move(row));
  }
}

std::unique_ptr<FunctionData> BindInventory(ClientContext& context,
                                            TableFunctionBindInput& input,
                                            std::vector<LogicalType>& types,
                                            std::vector<Identifier>& names) {
  auto result = std::make_unique<InventoryBind>();
  const auto name = input.table_function.GetName();
  if (name == "pdf_permissions") {
    result->kind = InventoryKind::Permissions;
    names = {"file",
             "is_encrypted",
             "is_locked",
             "perm_print",
             "perm_print_high_resolution",
             "perm_change",
             "perm_copy",
             "perm_add_notes",
             "perm_fill_forms",
             "perm_accessibility",
             "perm_assemble",
             "has_javascript",
             "form_type",
             "is_linearized",
             "page_mode",
             "page_layout",
             "permanent_id",
             "update_id"};
    types.assign(18, LogicalType::BOOLEAN);
    for (const auto index : {0, 12, 14, 15, 16, 17}) {
      types[index] = LogicalType::VARCHAR;
    }
  } else if (name == "pdf_fonts") {
    result->kind = InventoryKind::Fonts;
    names = {"file", "page", "name", "type", "embedded", "subset", "font_file"};
    types = {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::VARCHAR,
             LogicalType::VARCHAR, LogicalType::BOOLEAN, LogicalType::BOOLEAN,
             LogicalType::VARCHAR};
  } else {
    result->kind = InventoryKind::Annotations;
    names = {"file",    "page",    "subtype", "contents", "uri",
             "rect_x0", "rect_y0", "rect_x1", "rect_y1"};
    types = {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::VARCHAR,
             LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::DOUBLE,
             LogicalType::DOUBLE,  LogicalType::DOUBLE,  LogicalType::DOUBLE};
  }
  for (const auto& [key, value] : input.named_parameters) {
    if (value.IsNull()) {
      throw InvalidInputException("PDF inspection: password must not be NULL");
    }
    result->password = StringValue::Get(value);
  }
  result->files = MultiFileReader::Create(input.table_function)
                    ->CreateFileList(context, input.inputs[0])
                    ->GetAllFiles();
  return result;
}

std::unique_ptr<GlobalTableFunctionState> InitInventory(
  ClientContext&, TableFunctionInitInput&) {
  return std::make_unique<InventoryState>();
}

void ScanInventory(ClientContext& context, TableFunctionInput& input,
                   DataChunk& output) {
  const auto& bind = input.bind_data->Cast<InventoryBind>();
  auto& state = input.global_state->Cast<InventoryState>();
  idx_t count = 0;
  try {
    while (count < STANDARD_VECTOR_SIZE && state.file < bind.files.size()) {
      context.InterruptCheck();
      if (!state.document) {
        state.document =
          OpenDocument(context, bind.files[state.file], bind.password,
                       state.bytes, "PDF inspection");
        state.page = 0;
        if (state.document->GetPages().GetCount() >
            std::numeric_limits<int32_t>::max()) {
          throw InvalidInputException(
            "PDF inspection: page count exceeds INTEGER range");
        }
        if (bind.kind == InventoryKind::Permissions) {
          state.rows.push_back(Permissions(context, bind, state));
        }
      }
      if (state.row < state.rows.size()) {
        for (idx_t column = 0; column < state.rows[state.row].size();
             ++column) {
          output.data[column].SetValue(count, state.rows[state.row][column]);
        }
        ++state.row;
        ++count;
        continue;
      }
      state.rows.clear();
      state.row = 0;
      if (bind.kind != InventoryKind::Permissions &&
          state.page < state.document->GetPages().GetCount()) {
        if (bind.kind == InventoryKind::Fonts) {
          Fonts(context, bind, state);
        } else {
          Annotations(context, bind, state);
        }
        ++state.page;
        continue;
      }
      state.document.reset();
      state.bytes.clear();
      ++state.file;
    }
  } catch (const PoDoFo::PdfError& error) {
    if (error.GetCode() == PoDoFo::PdfErrorCode::InvalidPassword) {
      throw InvalidInputException(
        "PDF inspection: PDF is encrypted; supply the correct password");
    }
    throw InvalidInputException("PDF inspection: could not inspect PDF: %s",
                                error.GetName());
  }
  output.SetChildCardinality(count);
}

}  // namespace

void LoadInventoryFunctions(ExtensionLoader& loader) {
  for (const auto name : {"pdf_permissions", "pdf_fonts", "pdf_annotations"}) {
    FunctionSignature signature;
    signature.AddPositionalOnly("path", LogicalType::VARCHAR)
      .WithTypedKwargs("options", [](TypedKwargs& options) {
        options.Add("password", LogicalType::VARCHAR);
      });
    loader.RegisterFunction(MultiFileReader::CreateFunctionSet(
      TableFunction{name, std::move(signature), ScanInventory, BindInventory,
                    InitInventory}));
  }
}

}  // namespace duckdb::pdf
