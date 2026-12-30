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

#include "server/formats/binary/copy.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/formats/binary/header.hpp"
#include "server/formats/copy/from.hpp"
#include "server/formats/copy/from_batches.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/copy/to_file.hpp"
#include "server/formats/csv/copy.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/formats/values/serialize.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/copy_function.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/bind_helpers.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::connector {
namespace {

duckdb::CopyFormatOptions CheckBinaryOptions(
  const duckdb::CopyInfo& info, bool from,
  duckdb::optional_ptr<duckdb::FileSystem> codecs = nullptr) {
  auto options = duckdb::ParseCopyFormatOptions(duckdb::CopyFormat::BINARY,
                                                from, info.options, codecs);
  duckdb::CheckCopyFormatOptions(options, from);
  return options;
}

irs::pg::SerializationContext BinaryCopyContext(
  duckdb::ClientContext& context) {
  irs::pg::SerializationContext ctx;
  irs::pg::FillContext(ConnectionContext::Get(context), ctx);
  return ctx;
}

class PgBinaryCopyBindData final : public sdb::connector::PgCopyRowsBindData {
 public:
  PgBinaryCopyBindData(std::vector<duckdb::LogicalType> types,
                       std::optional<int64_t> compression_level)
    : _sql_types{std::move(types)}, _compression_level{compression_level} {}

  std::optional<int64_t> CompressionLevel() const final {
    return _compression_level;
  }

  std::unique_ptr<duckdb::CopyRowsEncoder> MakeEncoder(
    duckdb::ClientContext& context) const final {
    return std::make_unique<PgCopyEncoder>(
      BinaryCopyContext(context), _sql_types,
      std::vector<irs::pg::VarFormat>(_sql_types.size(),
                                      irs::pg::VarFormat::Binary),
      irs::pg::RowShape{.field_count = true});
  }

  void WriteHeader(duckdb::ClientContext&, message::Buffer& out) const final {
    message::Writer writer{out};
    writer.Write(irs::pg::kPgCopyHeader);
    writer.Commit(false);
  }

  void WriteTrailer(bool, message::Buffer& out) const final {
    message::Writer writer{out};
    absl::big_endian::Store16(writer.Alloc(sizeof(irs::pg::kPgCopyTrailer)),
                              irs::pg::kPgCopyTrailer);
    writer.Commit(false);
  }

 private:
  std::vector<duckdb::LogicalType> _sql_types;
  std::optional<int64_t> _compression_level;
};

std::unique_ptr<duckdb::FunctionData> BindCopyTo(
  duckdb::ClientContext&, duckdb::CopyFunctionBindInput& input,
  const std::vector<duckdb::Identifier>&,
  const std::vector<duckdb::LogicalType>& sql_types) {
  irs::pg::CheckColumnCount(sql_types.size());
  return std::make_unique<PgBinaryCopyBindData>(
    sql_types, CheckBinaryOptions(input.info, false).compression_level);
}

struct ReadPgBinaryBindData final : public duckdb::TableFunctionData {
  duckdb::OpenFileInfo info;
  std::string source;
  std::vector<duckdb::LogicalType> types;
  std::vector<std::string> names;
  duckdb::idx_t file_size = 0;
  bool seekable = false;

  std::unique_ptr<duckdb::ScanFile> TakeFile() const {
    absl::MutexLock guard{file_lock};
    return std::move(file);
  }

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    auto result = std::make_unique<ReadPgBinaryBindData>();
    result->info = info;
    result->source = source;
    result->types = types;
    result->names = names;
    result->file_size = file_size;
    result->seekable = seekable;
    return result;
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    const auto& o = irs::utils::downCast<ReadPgBinaryBindData>(other);
    return info.path == o.info.path && source == o.source && types == o.types &&
           names == o.names &&
           info.ReadCompression() == o.info.ReadCompression();
  }

  mutable absl::Mutex file_lock;
  mutable std::unique_ptr<duckdb::ScanFile> file;
};

std::unique_ptr<duckdb::FunctionData> BindRead(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto result = std::make_unique<ReadPgBinaryBindData>();
  result->info = duckdb::TableFunctionFileBindInput::GetFile(context, input);
  const auto& file_input = duckdb::TableFunctionFileBindInput::Get(input);
  if (file_input.HasExpectedSchema()) {
    names = *file_input.expected_names;
    return_types = *file_input.expected_types;
  } else {
    for (const auto& [key, value] : input.named_parameters) {
      if (key == "columns") {
        duckdb::ParseColumnsParameter(context, value, "read_binary", names,
                                      return_types);
      }
    }
    if (names.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("read_binary needs the columns of the file: columns := "
                "{'name': 'type', ...}"));
    }
  }
  result->types = return_types;
  result->names = CopyNames(names);
  result->source = file_input.copy_rules
                     ? absl::StrCat("COPY ", file_input.copy_rules->table)
                     : absl::StrCat("read_binary '", result->info.path, "'");
  auto file = OpenCopyFromFile(context, result->info);
  result->file_size = file->FileSize();
  result->seekable = !file->Stream();
  if (!file_input.schema_only || !file->CanReopen()) {
    result->file = std::move(file);
  }
  return result;
}

std::unique_ptr<duckdb::GlobalTableFunctionState> InitGlobalRead(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  const auto& bind =
    irs::utils::downCast<ReadPgBinaryBindData>(*input.bind_data);
  auto file = bind.TakeFile();
  if (!file) {
    file = OpenCopyFromFile(context, bind.info);
  }
  return InitCopyFromGlobal(context, input, std::move(file),
                            irs::pg::CopyInTarget{
                              .source = bind.source,
                              .types = {bind.types.begin(), bind.types.end()},
                              .names = bind.names,
                            });
}

duckdb::TableFunction ReadPgBinarySingleFunction() {
  duckdb::TableFunction single("read_single_binary_file",
                               duckdb::FunctionSignature().AddPositionalOnly(
                                 "path", duckdb::LogicalType::VARCHAR),
                               ScanCopyFrom, BindRead, InitGlobalRead,
                               InitCopyFromLocal);
  single.GetSignature().WithTypedKwargs(
    "options", [](duckdb::TypedKwargs& options) {
      options.Add("columns", duckdb::LogicalType::ANY)
        .Add("file_compression", duckdb::LogicalType::VARCHAR);
    });
  single.projection_pushdown = true;
  single.filter_pushdown = true;
  single.get_virtual_columns = duckdb::MultiFileReader::FileRowNumberColumns;
  single.cardinality = [](duckdb::ClientContext&,
                          const duckdb::FunctionData* bind_data) {
    const auto& bind = irs::utils::downCast<ReadPgBinaryBindData>(*bind_data);
    return duckdb::EstimateRows(bind.file_size, 2 + bind.types.size() * 12);
  };
  single.table_scan_progress =
    [](duckdb::ClientContext&, const duckdb::FunctionData*,
       const duckdb::GlobalTableFunctionState* state) {
      return state ? CopyFromProgress(*state) : 0.0;
    };
  return single;
}

duckdb::TableFunctionSet ReadPgBinaryFunction() {
  duckdb::TableFunctionMultiFileSettings settings;
  settings.reader_type = "PostgreSQL binary";
  settings.claim_batch = ClaimCopyFromRange;
  settings.lookup = LookupCopyFrom;
  settings.supports_lookup =
    [](duckdb::optional_ptr<const duckdb::FunctionData> bind_data) {
      return bind_data &&
             irs::utils::downCast<ReadPgBinaryBindData>(*bind_data).seekable;
    };
  settings.row_storage = true;
  settings.row_id_names = {"file_index", "file_offset"};
  return duckdb::TableFunctionMultiFileWrapper::CreateFunctionSet(
    ReadPgBinarySingleFunction(), duckdb::Identifier("read_binary"),
    std::move(settings));
}

std::unique_ptr<duckdb::FunctionData> BindFrom(
  duckdb::ClientContext& context, duckdb::CopyFromFunctionBindInput& input,
  std::vector<duckdb::Identifier>& expected_names,
  std::vector<duckdb::LogicalType>& expected_types) {
  auto rules = std::make_shared<duckdb::CopyFromRules>();
  rules->options = CheckBinaryOptions(
    input.info, true, duckdb::FileSystem::GetFileSystem(context));
  rules->table = input.info.table.name.GetIdentifierName();
  rules->names = CopyNames(expected_names);
  return duckdb::TableFunctionMultiFileWrapper::MultiFileBindCopyRules(
    context, input, expected_names, expected_types, std::move(rules));
}

}  // namespace

void RegisterPgBinaryCopyFunction(duckdb::BuiltinFunctions& loader) {
  duckdb::CopyFunction func("binary");
  func.extension = "binary";
  func.copy_to_bind = BindCopyTo;
  func.written_type = duckdb::LostInExport<
    duckdb::LogicalTypeId::TIMESTAMP_NS, duckdb::LogicalTypeId::TIMESTAMP_TZ_NS,
    duckdb::LogicalTypeId::TIME_NS, duckdb::LogicalTypeId::UNION,
    duckdb::LogicalTypeId::VARIANT>;
  func.copy_to_select = [](duckdb::CopyToSelectInput& input) {
    return CopyToSelect(input, {}, {}, duckdb::ValueRendering::POSTGRES);
  };
  duckdb::SetCopyRowsCallbacks(func);
  auto read = ReadPgBinaryFunction();
  func.copy_from_bind = BindFrom;
  func.copy_from_function = *read.functions[0];
  loader.AddFunction(std::move(func));
  loader.AddFunction(std::move(read));
  duckdb::TableFunctionSet single{"read_single_binary_file"};
  single.AddFunction(ReadPgBinarySingleFunction());
  loader.AddFunction(std::move(single));
}

}  // namespace sdb::connector
