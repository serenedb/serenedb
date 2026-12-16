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

#include "iresearch/pdf/podofo_info.hpp"

#include <absl/strings/ascii.h>
#include <fast_float/fast_float.h>
#include <libxml/parser.h>
#include <libxml/tree.h>
#include <podofo/auxiliary/StreamDevice.h>
#include <podofo/main/PdfCatalog.h>
#include <podofo/main/PdfDate.h>
#include <podofo/main/PdfDictionary.h>
#include <podofo/main/PdfError.h>
#include <podofo/main/PdfInfo.h>
#include <podofo/main/PdfPage.h>
#include <podofo/main/PdfPageCollection.h>
#include <podofo/main/PdfTokenizer.h>
#include <podofo/main/PdfVariant.h>

#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/pdf/podofo_document.hpp"
#include "iresearch/pdf/podofo_text.hpp"

namespace duckdb::pdf {
namespace {

struct InfoBind final : TableFunctionData {
  std::vector<OpenFileInfo> files;
  std::string password;
  bool pages = false;
};

struct InfoState final : GlobalTableFunctionState {
  idx_t file = 0;
  uint32_t page = 0;
  std::string bytes;
  std::unique_ptr<PoDoFo::PdfMemDocument> document;
};

void String(Vector& output, idx_t row, std::string_view value) {
  FlatVector::GetDataMutable<string_t>(output)[row] =
    StringVector::AddString(output, value);
}

std::unique_ptr<FunctionData> BindInfo(ClientContext& context,
                                       TableFunctionBindInput& input,
                                       std::vector<LogicalType>& types,
                                       std::vector<Identifier>& names) {
  auto result = std::make_unique<InfoBind>();
  result->pages = input.table_function.GetName() == "pdf_pages_info";
  if (result->pages) {
    names = {"file",        "page",        "page_count",   "width",
             "height",      "media_width", "media_height", "crop_width",
             "crop_height", "rotation",    "orientation",  "label",
             "duration"};
    types = {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::INTEGER,
             LogicalType::DOUBLE,  LogicalType::DOUBLE,  LogicalType::DOUBLE,
             LogicalType::DOUBLE,  LogicalType::DOUBLE,  LogicalType::DOUBLE,
             LogicalType::INTEGER, LogicalType::VARCHAR, LogicalType::VARCHAR,
             LogicalType::DOUBLE};
  } else {
    names = {"file",        "title",           "author",       "subject",
             "keywords",    "creator",         "producer",     "creation_date",
             "mod_date",    "page_count",      "is_encrypted", "is_linearized",
             "pdf_version", "width",           "height",       "file_size",
             "pdfa_part",   "pdfa_conformance"};
    types = {
      LogicalType::VARCHAR, LogicalType::VARCHAR,   LogicalType::VARCHAR,
      LogicalType::VARCHAR, LogicalType::VARCHAR,   LogicalType::VARCHAR,
      LogicalType::VARCHAR, LogicalType::TIMESTAMP, LogicalType::TIMESTAMP,
      LogicalType::INTEGER, LogicalType::BOOLEAN,   LogicalType::BOOLEAN,
      LogicalType::VARCHAR, LogicalType::DOUBLE,    LogicalType::DOUBLE,
      LogicalType::BIGINT,  LogicalType::INTEGER,   LogicalType::VARCHAR};
  }
  for (const auto& [key, value] : input.named_parameters) {
    if (value.IsNull()) {
      throw InvalidInputException("PDF inspection: password must not be NULL");
    }
    result->password = StringValue::Get(value);
  }
  auto reader = MultiFileReader::Create(input.table_function);
  result->files =
    reader->CreateFileList(context, input.inputs[0])->GetAllFiles();
  return result;
}

std::unique_ptr<GlobalTableFunctionState> InitInfo(ClientContext&,
                                                   TableFunctionInitInput&) {
  return std::make_unique<InfoState>();
}

bool Linearized(std::string_view bytes) {
  const auto header = bytes.find("%PDF-");
  if (header == std::string_view::npos || header > 1024) {
    return false;
  }
  PoDoFo::SpanStreamDevice stream(bytes.substr(header));
  PoDoFo::PdfTokenizer tokenizer;
  int64_t object;
  int64_t generation;
  std::string_view token;
  PoDoFo::PdfVariant value;
  if (!tokenizer.TryReadNextNumber(stream, object) ||
      !tokenizer.TryReadNextNumber(stream, generation) ||
      !tokenizer.TryReadNextToken(stream, token) || token != "obj" ||
      !tokenizer.TryReadNextVariant(stream, value) || !value.IsDictionary()) {
    return false;
  }
  const auto& dictionary = value.GetDictionary();
  const auto linearized = dictionary.FindKey("Linearized");
  const auto length = dictionary.FindKey("L");
  return linearized && linearized->IsNumberOrReal() &&
         linearized->GetReal() > 0 && length && length->IsNumber() &&
         length->GetNumber() == static_cast<int64_t>(bytes.size());
}

struct XmlStringDeleter {
  void operator()(xmlChar* value) const { xmlFree(value); }
};

void PdfAClaims(ClientContext& context, PoDoFo::PdfMemDocument& document,
                DataChunk& output, idx_t row) {
  FlatVector::SetNull(output.data[16], row, true);
  FlatVector::SetNull(output.data[17], row, true);
  const auto metadata = document.GetCatalog().GetMetadataStreamValue();
  if (metadata.empty()) {
    return;
  }
  if (metadata.size() > static_cast<size_t>(std::numeric_limits<int>::max())) {
    throw InvalidInputException(
      "pdf_info: XMP packet exceeds the XML parser size limit");
  }
  std::unique_ptr<xmlDoc, decltype(&xmlFreeDoc)> xml(
    xmlReadMemory(metadata.data(), static_cast<int>(metadata.size()), nullptr,
                  nullptr,
                  XML_PARSE_NONET | XML_PARSE_NOERROR | XML_PARSE_NOWARNING),
    &xmlFreeDoc);
  if (!xml || xml->intSubset || xml->extSubset) {
    return;
  }
  std::optional<std::string> part;
  std::optional<std::string> conformance;
  auto capture = [&](const xmlChar* name, const xmlNs* ns, xmlNode* children) {
    if (!ns || !ns->href ||
        !xmlStrEqual(ns->href, BAD_CAST "http://www.aiim.org/pdfa/ns/id/")) {
      return;
    }
    std::optional<std::string>* target;
    if (xmlStrEqual(name, BAD_CAST "part")) {
      target = &part;
    } else if (xmlStrEqual(name, BAD_CAST "conformance")) {
      target = &conformance;
    } else {
      return;
    }
    if (!*target) {
      std::unique_ptr<xmlChar, XmlStringDeleter> value(
        xmlNodeListGetString(xml.get(), children, 1));
      if (value) {
        *target = reinterpret_cast<const char*>(value.get());
      }
    }
  };
  std::vector<xmlNode*> pending;
  if (auto root = xmlDocGetRootElement(xml.get())) {
    pending.push_back(root);
  }
  while (!pending.empty()) {
    context.InterruptCheck();
    auto node = pending.back();
    pending.pop_back();
    if (node->type == XML_ELEMENT_NODE) {
      capture(node->name, node->ns, node->children);
      for (auto property = node->properties; property;
           property = property->next) {
        capture(property->name, property->ns, property->children);
      }
    }
    if (node->next) {
      pending.push_back(node->next);
    }
    if (node->children) {
      pending.push_back(node->children);
    }
  }
  if (part) {
    auto text = *part;
    absl::StripAsciiWhitespace(&text);
    int32_t number;
    const auto parsed =
      fast_float::from_chars(text.data(), text.data() + text.size(), number);
    if (parsed.ec == std::errc{} && parsed.ptr == text.data() + text.size()) {
      FlatVector::SetNull(output.data[16], row, false);
      FlatVector::GetDataMutable<int32_t>(output.data[16])[row] = number;
    }
  }
  if (conformance && !conformance->empty()) {
    FlatVector::SetNull(output.data[17], row, false);
    String(output.data[17], row, *conformance);
  }
}

void DocumentInfo(ClientContext& context, const InfoBind& bind,
                  InfoState& state, DataChunk& output, idx_t row) {
  auto& document = *state.document;
  String(output.data[0], row, bind.files[state.file].path);
  const auto info = document.GetInfo();
  idx_t column = 1;
  for (const auto name :
       {"Title", "Author", "Subject", "Keywords", "Creator", "Producer"}) {
    const auto field = info ? info->GetDictionary().FindKey(name) : nullptr;
    if (field && field->IsString() && !field->GetString().GetString().empty()) {
      String(output.data[column], row, field->GetString().GetString());
    } else {
      FlatVector::SetNull(output.data[column], row, true);
    }
    ++column;
  }
  for (const auto name : {"CreationDate", "ModDate"}) {
    const auto field = info ? info->GetDictionary().FindKey(name) : nullptr;
    PoDoFo::PdfDate date;
    if (field && field->IsString() &&
        PoDoFo::PdfDate::TryParse(field->GetString().GetString(), date)) {
      FlatVector::GetDataMutable<timestamp_t>(output.data[column])[row] =
        Timestamp::FromEpochSeconds(date.GetSecondsFromEpoch().count());
    } else {
      FlatVector::SetNull(output.data[column], row, true);
    }
    ++column;
  }
  const auto count = document.GetPages().GetCount();
  FlatVector::GetDataMutable<int32_t>(output.data[9])[row] =
    static_cast<int32_t>(count);
  FlatVector::GetDataMutable<bool>(output.data[10])[row] =
    document.IsEncrypted();
  FlatVector::GetDataMutable<bool>(output.data[11])[row] =
    Linearized(state.bytes);
  const auto version =
    static_cast<unsigned>(document.GetMetadata().GetPdfVersion());
  String(output.data[12], row,
         std::to_string(version / 10) + "." + std::to_string(version % 10));
  if (count) {
    const auto media =
      document.GetPages().GetPageAt(0).GetMediaBoxRaw().GetNormalized();
    FlatVector::GetDataMutable<double>(output.data[13])[row] = media.Width;
    FlatVector::GetDataMutable<double>(output.data[14])[row] = media.Height;
  } else {
    FlatVector::SetNull(output.data[13], row, true);
    FlatVector::SetNull(output.data[14], row, true);
  }
  FlatVector::GetDataMutable<int64_t>(output.data[15])[row] =
    state.bytes.size();
  PdfAClaims(context, document, output, row);
}

void PageInfo(ClientContext& context, const InfoBind& bind, InfoState& state,
              DataChunk& output, idx_t row) {
  auto& page = state.document->GetPages().GetPageAt(state.page);
  String(output.data[0], row, bind.files[state.file].path);
  FlatVector::GetDataMutable<int32_t>(output.data[1])[row] = state.page + 1;
  FlatVector::GetDataMutable<int32_t>(output.data[2])[row] =
    state.document->GetPages().GetCount();
  const auto crop = page.GetCropBoxRaw().GetNormalized();
  const auto media = page.GetMediaBoxRaw().GetNormalized();
  FlatVector::GetDataMutable<double>(output.data[3])[row] = crop.Width;
  FlatVector::GetDataMutable<double>(output.data[4])[row] = crop.Height;
  FlatVector::GetDataMutable<double>(output.data[5])[row] = media.Width;
  FlatVector::GetDataMutable<double>(output.data[6])[row] = media.Height;
  FlatVector::GetDataMutable<double>(output.data[7])[row] = crop.Width;
  FlatVector::GetDataMutable<double>(output.data[8])[row] = crop.Height;
  const auto rotation = page.GetRotation() % 360;
  FlatVector::GetDataMutable<int32_t>(output.data[9])[row] = rotation;
  constexpr std::string_view orientations[] = {"portrait", "landscape",
                                               "upside_down", "seascape"};
  String(output.data[10], row, orientations[rotation / 90]);
  const auto label = PageLabel(context, *state.document, state.page);
  if (label && !label->empty()) {
    String(output.data[11], row, *label);
  } else {
    FlatVector::SetNull(output.data[11], row, true);
  }
  const auto duration = page.GetDictionary().FindKey("Dur");
  if (duration && duration->IsNumberOrReal() && duration->GetReal() >= 0) {
    FlatVector::GetDataMutable<double>(output.data[12])[row] =
      duration->GetReal();
  } else {
    FlatVector::SetNull(output.data[12], row, true);
  }
}

void ScanInfo(ClientContext& context, TableFunctionInput& input,
              DataChunk& output) {
  const auto& bind = input.bind_data->Cast<InfoBind>();
  auto& state = input.global_state->Cast<InfoState>();
  idx_t count = 0;
  try {
    while (count < STANDARD_VECTOR_SIZE && state.file < bind.files.size()) {
      context.InterruptCheck();
      if (!state.document) {
        state.document =
          OpenDocument(context, bind.files[state.file], bind.password,
                       state.bytes, bind.pages ? "pdf_pages_info" : "pdf_info");
        state.page = 0;
        if (state.document->GetPages().GetCount() >
            std::numeric_limits<int32_t>::max()) {
          throw InvalidInputException(
            "PDF inspection: page count exceeds INTEGER range");
        }
      }
      if (bind.pages && state.page < state.document->GetPages().GetCount()) {
        PageInfo(context, bind, state, output, count++);
        ++state.page;
        continue;
      }
      if (!bind.pages) {
        DocumentInfo(context, bind, state, output, count++);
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

bool IsLinearized(std::string_view bytes) { return Linearized(bytes); }

void LoadInfoFunctions(ExtensionLoader& loader) {
  for (const auto name : {"pdf_info", "pdf_pages_info"}) {
    FunctionSignature signature;
    signature.AddPositionalOnly("path", LogicalType::VARCHAR)
      .WithTypedKwargs("options", [](TypedKwargs& options) {
        options.Add("password", LogicalType::VARCHAR);
      });
    loader.RegisterFunction(MultiFileReader::CreateFunctionSet(
      TableFunction{name, std::move(signature), ScanInfo, BindInfo, InitInfo}));
  }
}

}  // namespace duckdb::pdf
