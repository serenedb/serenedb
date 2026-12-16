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

#include "iresearch/pdf/podofo_write.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_replace.h>
#include <openssl/pem.h>
#include <podofo/podofo.h>

#include <algorithm>
#include <cmath>
#include <filesystem>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "iresearch/common/file_system.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/opener_file_system.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/pdf/podofo_document.hpp"

namespace duckdb::pdf {
namespace {

struct WriteBindData final : TableFunctionData {
  idx_t column_count = 0;
  std::string title;
  std::string author;
  std::string header;
  std::string footer;
  double font_size = 10;
  double width = 612;
  double height = 792;
  double margin = 54;
};

std::unique_ptr<FunctionData> WriteBind(ClientContext&,
                                        CopyFunctionBindInput& input,
                                        const std::vector<Identifier>& names,
                                        const std::vector<LogicalType>&) {
  auto bind = std::make_unique<WriteBindData>();
  bind->column_count = names.size();
  for (const auto& [name, values] : input.info.options) {
    if (values.size() != 1 || values[0].IsNull()) {
      throw BinderException("COPY PDF option %s requires one non-NULL value",
                            name);
    }
    const auto& value = values[0];
    if (name == "font_size" || name == "margin") {
      if (!value.type().IsNumeric()) {
        throw BinderException("COPY PDF option %s requires a number", name);
      }
      const auto number = value.GetValue<double>();
      const auto low = name == "font_size" ? 4.0 : 0.0;
      const auto high = name == "font_size" ? 72.0 : 216.0;
      if (!std::isfinite(number) || number < low || number > high) {
        throw BinderException("COPY PDF option %s must be between %g and %g",
                              name, low, high);
      }
      (name == "font_size" ? bind->font_size : bind->margin) = number;
    } else if (name == "title" || name == "author" || name == "header" ||
               name == "footer" || name == "page_size") {
      if (value.type() != LogicalType::VARCHAR) {
        throw BinderException("COPY PDF option %s requires VARCHAR", name);
      }
      const auto& text = StringValue::Get(value);
      if (name == "title") {
        bind->title = text;
      } else if (name == "author") {
        bind->author = text;
      } else if (name == "header") {
        bind->header = text;
      } else if (name == "footer") {
        bind->footer = text;
      } else if (absl::EqualsIgnoreCase(text, "letter")) {
        bind->width = 612;
        bind->height = 792;
      } else if (absl::EqualsIgnoreCase(text, "a4")) {
        bind->width = 595.275590551;
        bind->height = 841.889763780;
      } else if (absl::EqualsIgnoreCase(text, "legal")) {
        bind->width = 612;
        bind->height = 1008;
      } else {
        throw BinderException(
          "COPY PDF PAGE_SIZE must be letter, a4, or legal");
      }
    } else {
      throw BinderException("Unknown COPY PDF option: %s", name);
    }
  }
  return bind;
}

struct WriteState final : GlobalFunctionData {
  PoDoFo::PdfMemDocument document;
  PoDoFo::PdfPainter painter;
  PoDoFo::PdfFont* font = nullptr;
  std::string path;
  double y = 0;
  bool drawing = false;

  ~WriteState() noexcept final try {
    if (drawing) {
      painter.FinishDrawing();
    }
  } catch (...) {
    return;
  }

  void NewPage(const WriteBindData& bind) {
    if (drawing) {
      painter.FinishDrawing();
      drawing = false;
    }
    auto& page = document.GetPages().CreatePage(
      PoDoFo::Rect(0, 0, bind.width, bind.height));
    painter.SetCanvas(page);
    drawing = true;
    const auto small = std::max(6.0, bind.font_size - 2);
    painter.TextState.SetFont(*font, small);
    if (!bind.header.empty()) {
      painter.DrawTextAligned(
        bind.header, 0, bind.height - std::max(small, bind.margin / 2),
        bind.width, PoDoFo::PdfHorizontalAlignment::Center);
    }
    if (!bind.footer.empty()) {
      const auto footer = absl::StrReplaceAll(
        bind.footer,
        {{"{page}", std::to_string(document.GetPages().GetCount())}});
      painter.DrawTextAligned(footer, 0, std::max(small, bind.margin / 2),
                              bind.width,
                              PoDoFo::PdfHorizontalAlignment::Center);
    }
    painter.TextState.SetFont(*font, bind.font_size);
    y = bind.height - bind.margin - bind.font_size;
  }

  void Line(const WriteBindData& bind, std::string_view line) {
    if (y < bind.margin) {
      NewPage(bind);
    }
    painter.DrawText(line, bind.margin, y);
    y -= bind.font_size * 1.25;
  }

  void Text(const WriteBindData& bind, std::string_view text) {
    const auto available = bind.width - 2 * bind.margin;
    size_t start = 0;
    size_t end = 0;
    size_t last_space = std::string_view::npos;
    double width = 0;
    while (end < text.size()) {
      if (text[end] == '\n' || text[end] == '\r') {
        Line(bind, text.substr(start, end - start));
        if (text[end] == '\r' && end + 1 < text.size() &&
            text[end + 1] == '\n') {
          ++end;
        }
        start = ++end;
        width = 0;
        last_space = std::string_view::npos;
        continue;
      }
      auto next = end + 1;
      while (next < text.size() &&
             (static_cast<unsigned char>(text[next]) & 0xc0) == 0x80) {
        ++next;
      }
      const auto advance =
        font->GetStringLength(text.substr(end, next - end), painter.TextState);
      if (end > start && width + advance > available) {
        const auto split =
          last_space != std::string_view::npos ? last_space : end;
        Line(bind, text.substr(start, split - start));
        start = split + (last_space != std::string_view::npos);
        end = start;
        width = 0;
        last_space = std::string_view::npos;
        continue;
      }
      if (text[end] == ' ') {
        last_space = end;
      }
      width += advance;
      end = next;
    }
    Line(bind, text.substr(start));
  }
};

struct WriteLocalState final : LocalFunctionData {
  DataChunk strings;
  std::vector<UnifiedVectorFormat> formats;
};

std::unique_ptr<GlobalFunctionData> WriteInit(ClientContext&,
                                              FunctionData& data,
                                              const std::string& path) {
  const auto& bind = data.Cast<WriteBindData>();
  auto state = std::make_unique<WriteState>();
  state->path = path;
  state->document.GetMetadata().SetTitle(PoDoFo::PdfString(bind.title));
  state->document.GetMetadata().SetAuthor(PoDoFo::PdfString(bind.author));
  state->font = &state->document.GetFonts().GetStandard14Font(
    PoDoFo::PdfStandard14FontType::Helvetica);
  state->NewPage(bind);
  return state;
}

std::unique_ptr<LocalFunctionData> WriteLocalInit(ExecutionContext& context,
                                                  FunctionData& data) {
  auto state = std::make_unique<WriteLocalState>();
  std::vector<LogicalType> types(data.Cast<WriteBindData>().column_count,
                                 LogicalType::VARCHAR);
  state->strings.Initialize(context.client, types);
  state->formats.resize(types.size());
  return state;
}

void WriteSink(ExecutionContext& context, FunctionData& data,
               GlobalFunctionData& global, LocalFunctionData& local,
               DataChunk& input) {
  const auto& bind = data.Cast<WriteBindData>();
  auto& state = global.Cast<WriteState>();
  auto& lstate = local.Cast<WriteLocalState>();
  lstate.strings.Reset();
  lstate.strings.SetChildCardinality(input.size());
  for (idx_t column = 0; column < input.ColumnCount(); ++column) {
    VectorOperations::Cast(context.client, input.data[column],
                           lstate.strings.data[column], input.size());
    lstate.strings.data[column].ToUnifiedFormat(lstate.formats[column]);
  }
  try {
    std::string text;
    for (idx_t row = 0; row < input.size(); ++row) {
      context.client.InterruptCheck();
      text.clear();
      for (idx_t column = 0; column < input.ColumnCount(); ++column) {
        if (column) {
          text += " | ";
        }
        const auto& format = lstate.formats[column];
        const auto index = format.sel->get_index(row);
        if (format.validity.RowIsValid(index)) {
          const auto& value =
            UnifiedVectorFormat::GetData<string_t>(format)[index];
          text.append(value.GetData(), value.GetSize());
        }
      }
      state.Text(bind, text);
    }
  } catch (const PoDoFo::PdfError& error) {
    throw InvalidInputException("COPY PDF: %s", error.what());
  }
}

void WriteBytes(ClientContext& context, const std::string& path,
                const std::string& bytes, bool exclusive = false) {
  auto& fs = FileSystem::GetFileSystem(context);
  auto flags =
    FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW;
  if (exclusive) {
    flags |= FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE;
  }
  auto file = fs.OpenFile(path, flags);
  size_t offset = 0;
  while (offset < bytes.size()) {
    context.InterruptCheck();
    const auto count = std::min<size_t>(bytes.size() - offset, 1024 * 1024);
    file->Write(QueryContext(context), const_cast<char*>(bytes.data() + offset),
                count, offset);
    offset += count;
  }
  file->Close();
}

void WriteFinalize(ClientContext& context, FunctionData&,
                   GlobalFunctionData& global) {
  auto& state = global.Cast<WriteState>();
  try {
    state.painter.FinishDrawing();
    state.drawing = false;
    std::string bytes;
    PoDoFo::StringStreamDevice stream(bytes);
    state.document.Save(stream);
    WriteBytes(context, state.path, bytes);
  } catch (const PoDoFo::PdfError& error) {
    throw InvalidInputException("COPY PDF: %s", error.what());
  }
}

void WriteText(DataChunk& args, ExpressionState& state, Vector& output) {
  auto& context = state.GetContext();
  std::vector<UnifiedVectorFormat> inputs(args.ColumnCount());
  for (idx_t i = 0; i < args.ColumnCount(); ++i) {
    args.data[i].ToUnifiedFormat(inputs[i]);
  }
  output.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(output, args.size());
  for (idx_t row = 0; row < args.size(); ++row) {
    context.InterruptCheck();
    bool valid = true;
    for (const auto& input : inputs) {
      valid &= input.validity.RowIsValid(input.sel->get_index(row));
    }
    if (!valid) {
      FlatVector::SetNull(output, row, true);
      continue;
    }
    std::string path;
    if (args.ColumnCount() == 2) {
      path = inputs[1]
               .GetData<string_t>()[inputs[1].sel->get_index(row)]
               .GetString();
    } else {
      path =
        (std::filesystem::temp_directory_path() /
         ("duckdb_pdf_" + UUID::ToString(UUID::GenerateRandomUUID()) + ".pdf"))
          .string();
    }
    CheckOutputPath(context, path, {});
    const auto& content =
      inputs[0].GetData<string_t>()[inputs[0].sel->get_index(row)];
    try {
      WriteBindData bind;
      WriteState writer;
      writer.font = &writer.document.GetFonts().GetStandard14Font(
        PoDoFo::PdfStandard14FontType::Helvetica);
      writer.NewPage(bind);
      if (content.GetSize()) {
        writer.Text(bind,
                    absl::StrReplaceAll(content.AsView(), {{"\t", "    "}}));
      }
      writer.painter.FinishDrawing();
      writer.drawing = false;
      std::string bytes;
      PoDoFo::StringStreamDevice stream(bytes);
      writer.document.Save(stream);
      WriteBytes(context, path, bytes, args.ColumnCount() == 1);
    } catch (const PoDoFo::PdfError& error) {
      throw IOException("write_pdf: %s", error.what());
    }
    FlatVector::GetDataMutable<string_t>(output)[row] =
      StringVector::AddString(output, path);
  }
}

struct SignBindData final : TableFunctionData {
  std::string input;
  std::string output;
  std::string cert;
  std::string key;
  std::string key_password;
  std::string password;
  std::string field_name = "Signature1";
  std::string reason;
  std::string location;
  std::string signer_name;
};

std::unique_ptr<FunctionData> SignBind(ClientContext& context,
                                       TableFunctionBindInput& input,
                                       std::vector<LogicalType>& types,
                                       std::vector<Identifier>& names) {
  auto bind = std::make_unique<SignBindData>();
  std::string* paths[] = {&bind->input, &bind->output, &bind->cert, &bind->key};
  auto& fs = FileSystem::GetFileSystem(context);
  for (size_t i = 0; i < 4; ++i) {
    if (input.inputs[i].IsNull() || StringValue::Get(input.inputs[i]).empty()) {
      throw BinderException("pdf_sign: paths must not be NULL or empty");
    }
    *paths[i] = fs.ExpandPath(StringValue::Get(input.inputs[i]));
    if (FileSystem::IsRemoteFile(*paths[i])) {
      throw BinderException("pdf_sign: local paths are required");
    }
  }
  CheckOutputPath(context, bind->output, {bind->input, bind->cert, bind->key});
  for (const auto& [name, value] : input.named_parameters) {
    if (value.IsNull()) {
      throw BinderException("pdf_sign: options must not be NULL");
    }
    const auto& text = StringValue::Get(value);
    if (name == "key_password") {
      bind->key_password = text;
    } else if (name == "password") {
      bind->password = text;
    } else if (name == "field_name") {
      bind->field_name = text;
    } else if (name == "reason") {
      bind->reason = text;
    } else if (name == "location") {
      bind->location = text;
    } else if (name == "signer_name") {
      bind->signer_name = text;
    }
  }
  if (bind->field_name.empty()) {
    throw BinderException("pdf_sign: field_name must not be empty");
  }
  names = {"output", "field_name"};
  types = {LogicalType::VARCHAR, LogicalType::VARCHAR};
  return bind;
}

struct SignState final : GlobalTableFunctionState {
  bool done = false;
};

std::unique_ptr<GlobalTableFunctionState> SignInit(ClientContext&,
                                                   TableFunctionInitInput&) {
  return std::make_unique<SignState>();
}

std::string ReadPem(ClientContext& context, const std::string& path) {
  auto& fs = FileSystem::GetFileSystem(context);
  auto file = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
  const auto size = file->GetFileSize();
  if (size <= 0 || size > 1024 * 1024) {
    throw InvalidInputException(
      "pdf_sign: expected a PEM file smaller than 1 MiB");
  }
  std::string bytes(size, '\0');
  file->Read(QueryContext(context), bytes.data(), size, 0);
  return bytes;
}

int KeyPassword(char* buffer, int size, int, void* user) {
  const auto& password = *static_cast<const std::string*>(user);
  if (password.size() > static_cast<size_t>(size)) {
    return 0;
  }
  std::copy(password.begin(), password.end(), buffer);
  return static_cast<int>(password.size());
}

void SetText(Vector& out, idx_t row, std::string_view value) {
  FlatVector::GetDataMutable<string_t>(out)[row] =
    StringVector::AddString(out, value);
}

void SignScan(ClientContext& context, TableFunctionInput& input,
              DataChunk& output) {
  auto& state = input.global_state->Cast<SignState>();
  if (state.done) {
    return;
  }
  const auto& bind = input.bind_data->Cast<SignBindData>();
  try {
    const auto cert_pem = ReadPem(context, bind.cert);
    const auto key_pem = ReadPem(context, bind.key);
    std::unique_ptr<BIO, decltype(&BIO_free)> cert_bio(
      BIO_new_mem_buf(cert_pem.data(), cert_pem.size()), BIO_free);
    std::unique_ptr<BIO, decltype(&BIO_free)> key_bio(
      BIO_new_mem_buf(key_pem.data(), key_pem.size()), BIO_free);
    std::unique_ptr<X509, decltype(&X509_free)> cert(
      PEM_read_bio_X509(cert_bio.get(), nullptr, nullptr, nullptr), X509_free);
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key(
      PEM_read_bio_PrivateKey(key_bio.get(), nullptr, KeyPassword,
                              const_cast<std::string*>(&bind.key_password)),
      EVP_PKEY_free);
    if (!cert || !key || X509_check_private_key(cert.get(), key.get()) != 1) {
      throw InvalidInputException(
        "pdf_sign: invalid certificate, private key, key password, or "
        "mismatched key");
    }
    const auto cert_size = i2d_X509(cert.get(), nullptr);
    const auto key_size = i2d_PrivateKey(key.get(), nullptr);
    if (cert_size <= 0 || key_size <= 0) {
      throw InvalidInputException(
        "pdf_sign: could not encode certificate or private key");
    }
    std::string cert_der(cert_size, '\0');
    std::string key_der(key_size, '\0');
    auto* cert_cursor = reinterpret_cast<unsigned char*>(cert_der.data());
    auto* key_cursor = reinterpret_cast<unsigned char*>(key_der.data());
    i2d_X509(cert.get(), &cert_cursor);
    i2d_PrivateKey(key.get(), &key_cursor);
    std::string bytes;
    auto document = OpenDocument(context, OpenFileInfo(bind.input),
                                 bind.password, bytes, "pdf_sign");
    if (!document->GetPages().GetCount()) {
      throw InvalidInputException("pdf_sign: input has no pages");
    }
    for (auto* field : document->GetFieldsIterator()) {
      if (field->GetFullName() == bind.field_name) {
        throw InvalidInputException("pdf_sign: field_name already exists");
      }
    }
    auto& signature =
      document->GetPages().GetPageAt(0).CreateField<PoDoFo::PdfSignature>(
        bind.field_name, PoDoFo::Rect());
    signature.SetSignatureDate(PoDoFo::PdfDate::UtcNow());
    signature.SetSignerName(PoDoFo::PdfString(bind.signer_name));
    signature.SetSignatureReason(PoDoFo::PdfString(bind.reason));
    signature.SetSignatureLocation(PoDoFo::PdfString(bind.location));
    PoDoFo::PdfSignerCmsParams params;
    params.SignatureType = PoDoFo::PdfSignatureType::Pkcs7;
    PoDoFo::PdfSignerCms signer(PoDoFo::bufferview(cert_der),
                                PoDoFo::bufferview(key_der), params);
    std::string signed_bytes = bytes;
    PoDoFo::StringStreamDevice stream(signed_bytes);
    PoDoFo::SignDocument(*document, stream, signer, signature);
    PoDoFo::PdfSignatureVerifyStatus status;
    if (!signature.TryVerifySignature(stream, status) ||
        status != PoDoFo::PdfSignatureVerifyStatus::CryptoVerified) {
      throw InvalidInputException("pdf_sign: signature verification failed");
    }
    WriteBytes(context, bind.output, signed_bytes);
    SetText(output.data[0], 0, bind.output);
    SetText(output.data[1], 0, bind.field_name);
    output.SetChildCardinality(1);
    state.done = true;
  } catch (const PoDoFo::PdfError& error) {
    throw InvalidInputException("pdf_sign: %s", error.what());
  }
}

struct VerifyBindData final : TableFunctionData {
  std::vector<OpenFileInfo> files;
  std::string password;
};

std::unique_ptr<FunctionData> VerifyBind(ClientContext& context,
                                         TableFunctionBindInput& input,
                                         std::vector<LogicalType>& types,
                                         std::vector<Identifier>& names) {
  auto bind = std::make_unique<VerifyBindData>();
  if (input.inputs[0].IsNull()) {
    throw BinderException("pdf_signatures: path must not be NULL");
  }
  auto reader = MultiFileReader::Create(input.table_function);
  bind->files = reader->CreateFileList(context, input.inputs[0])->GetAllFiles();
  for (const auto& [name, value] : input.named_parameters) {
    if (value.IsNull()) {
      throw BinderException("pdf_signatures: password must not be NULL");
    }
    bind->password = StringValue::Get(value);
  }
  names = {"file",         "field_name",        "subfilter",
           "signing_time", "signer_name",       "reason",
           "location",     "covers_whole_file", "verified"};
  types = {LogicalType::VARCHAR,   LogicalType::VARCHAR, LogicalType::VARCHAR,
           LogicalType::TIMESTAMP, LogicalType::VARCHAR, LogicalType::VARCHAR,
           LogicalType::VARCHAR,   LogicalType::BOOLEAN, LogicalType::BOOLEAN};
  return bind;
}

struct VerifyState final : GlobalTableFunctionState {
  size_t file = 0;
  size_t field = 0;
  std::string bytes;
  std::unique_ptr<PoDoFo::PdfMemDocument> document;
  std::vector<PoDoFo::PdfSignature*> signatures;
};

std::unique_ptr<GlobalTableFunctionState> VerifyInit(ClientContext&,
                                                     TableFunctionInitInput&) {
  return std::make_unique<VerifyState>();
}

void SetNullableText(Vector& out, idx_t row,
                     PoDoFo::nullable<const PoDoFo::PdfString&> value) {
  if (value.has_value()) {
    SetText(out, row, value->GetString());
  } else {
    FlatVector::SetNull(out, row, true);
  }
}

bool CoversWholeFile(const PoDoFo::PdfSignature& signature, size_t size) {
  const auto* ranges =
    signature.GetValueObject()->GetDictionary().FindKey("ByteRange");
  if (!ranges || !ranges->IsArray() || ranges->GetArray().GetSize() != 4) {
    return false;
  }
  int64_t values[4];
  for (unsigned i = 0; i < 4; ++i) {
    if (!ranges->GetArray().TryGetAtAs(i, values[i]) || values[i] < 0 ||
        static_cast<uint64_t>(values[i]) > size) {
      return false;
    }
  }
  return values[0] == 0 && values[1] < values[2] &&
         static_cast<uint64_t>(values[3]) == size - values[2];
}

void VerifyScan(ClientContext& context, TableFunctionInput& input,
                DataChunk& output) {
  const auto& bind = input.bind_data->Cast<VerifyBindData>();
  auto& state = input.global_state->Cast<VerifyState>();
  idx_t row = 0;
  try {
    while (row < STANDARD_VECTOR_SIZE && state.file < bind.files.size()) {
      context.InterruptCheck();
      if (!state.document) {
        state.document =
          OpenDocument(context, bind.files[state.file], bind.password,
                       state.bytes, "pdf_signatures");
        state.signatures.clear();
        state.field = 0;
        for (auto* field : state.document->GetFieldsIterator()) {
          if (field->GetType() == PoDoFo::PdfFieldType::Signature &&
              field->GetValueObject()) {
            state.signatures.push_back(
              static_cast<PoDoFo::PdfSignature*>(field));
          }
        }
      }
      if (state.field == state.signatures.size()) {
        state.document.reset();
        ++state.file;
        continue;
      }
      const auto& signature = *state.signatures[state.field++];
      SetText(output.data[0], row, bind.files[state.file].path);
      SetText(output.data[1], row, signature.GetFullName());
      const auto* filter =
        signature.GetValueObject()->GetDictionary().FindKey("SubFilter");
      if (filter && filter->IsName()) {
        SetText(output.data[2], row, filter->GetName().GetString());
      } else {
        FlatVector::SetNull(output.data[2], row, true);
      }
      const auto date = signature.GetSignatureDate();
      if (date) {
        FlatVector::GetDataMutable<timestamp_t>(output.data[3])[row] =
          Timestamp::FromEpochSeconds(date->GetSecondsFromEpoch().count());
      } else {
        FlatVector::SetNull(output.data[3], row, true);
      }
      SetNullableText(output.data[4], row, signature.GetSignerName());
      SetNullableText(output.data[5], row, signature.GetSignatureReason());
      SetNullableText(output.data[6], row, signature.GetSignatureLocation());
      PoDoFo::SpanStreamDevice stream(PoDoFo::bufferview(state.bytes));
      PoDoFo::PdfSignatureVerifyStatus status;
      const auto verified = signature.TryVerifySignature(stream, status);
      FlatVector::GetDataMutable<bool>(output.data[7])[row] =
        CoversWholeFile(signature, state.bytes.size());
      FlatVector::GetDataMutable<bool>(output.data[8])[row] = verified;
      ++row;
    }
  } catch (const PoDoFo::PdfError& error) {
    throw InvalidInputException("pdf_signatures: %s", error.what());
  }
  output.SetChildCardinality(row);
}

}  // namespace

void CheckOutputPath(ClientContext& context, const std::string& output,
                     const std::vector<std::string>& inputs) {
  auto& fs = FileSystem::GetFileSystem(context);
  if (output.find('\0') != std::string::npos) {
    throw InvalidInputException("PDF paths must not contain NUL bytes");
  }
  for (const auto& input : inputs) {
    if (input.find('\0') != std::string::npos) {
      throw InvalidInputException("PDF paths must not contain NUL bytes");
    }
  }
  if (output.empty() || FileSystem::IsRemoteFile(output)) {
    throw InvalidInputException("PDF output must be a nonempty local path");
  }
  fs.Cast<OpenerFileSystem>().VerifyCanAccessFile(
    output, RoleCapability::WriteServerFiles);
  const auto path = std::filesystem::weakly_canonical(fs.ExpandPath(output));
  for (const auto& input : inputs) {
    fs.Cast<OpenerFileSystem>().VerifyCanAccessFile(
      input, RoleCapability::ReadServerFiles);
    if (FileSystem::IsRemoteFile(input)) {
      continue;
    }
    const auto source = std::filesystem::weakly_canonical(fs.ExpandPath(input));
    std::error_code error;
    if (source == path || std::filesystem::equivalent(source, path, error)) {
      throw InvalidInputException(
        "PDF output must differ from every input file");
    }
  }
}

void SaveDocument(ClientContext& context, PoDoFo::PdfMemDocument& document,
                  const std::string& output) {
  CheckOutputPath(context, output, {});
  std::string bytes;
  PoDoFo::StringStreamDevice stream(bytes);
  document.Save(stream);
  WriteBytes(context, output, bytes);
}

void LoadWriteFunctions(ExtensionLoader& loader) {
  CopyFunction copy("pdf");
  copy.extension = "pdf";
  copy.copy_to_bind = WriteBind;
  copy.copy_to_initialize_global = WriteInit;
  copy.copy_to_initialize_local = WriteLocalInit;
  copy.copy_to_sink = WriteSink;
  copy.copy_to_combine = [](ExecutionContext&, FunctionData&,
                            GlobalFunctionData&, LocalFunctionData&) {};
  copy.copy_to_finalize = WriteFinalize;
  copy.execution_mode = [](bool, bool, const FunctionData&) {
    return CopyFunctionExecutionMode::REGULAR_COPY_TO_FILE;
  };
  loader.RegisterFunction(copy);
  FunctionSignature sign_signature;
  sign_signature.AddPositionalOnly("input", LogicalType::VARCHAR)
    .AddPositionalOnly("output", LogicalType::VARCHAR)
    .AddPositionalOnly("cert_path", LogicalType::VARCHAR)
    .AddPositionalOnly("key_path", LogicalType::VARCHAR)
    .WithTypedKwargs("options", [](TypedKwargs& options) {
      for (const auto* name : {"key_password", "password", "reason", "location",
                               "signer_name", "field_name"}) {
        options.Add(Identifier(name), LogicalType::VARCHAR);
      }
    });
  TableFunction sign("pdf_sign", std::move(sign_signature), SignScan, SignBind,
                     SignInit);
  loader.RegisterFunction(sign);
  FunctionSignature verify_signature;
  verify_signature.AddPositionalOnly("path", LogicalType::VARCHAR)
    .WithTypedKwargs("options", [](TypedKwargs& options) {
      options.Add("password", LogicalType::VARCHAR);
    });
  TableFunction verify("pdf_signatures", std::move(verify_signature),
                       VerifyScan, VerifyBind, VerifyInit);
  loader.RegisterFunction(verify);
  for (const auto arity : {1, 2}) {
    ScalarFunction write("write_pdf",
                         std::vector<LogicalType>(arity, LogicalType::VARCHAR),
                         LogicalType::VARCHAR, WriteText);
    write.SetStability(FunctionStability::VOLATILE);
    write.SetFallible();
    loader.RegisterFunction(write);
  }
}

}  // namespace duckdb::pdf
