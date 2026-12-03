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

#include "connector/duckdb_pg_binary_copy.h"

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <cstdint>
#include <duckdb/common/bind_helpers.hpp>
#include <duckdb/common/multi_file/table_function_multi_file.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/formats/copy_from.hpp>
#include <duckdb/formats/copy_options.hpp>
#include <duckdb/function/copy_function.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/extension/extension_loader.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <vector>

#include "connector/copy_from_batches.h"
#include "connector/copy_to_file.h"
#include "connector/duckdb_pg_text_copy.h"
#include "pg/connection_context.h"
#include "pg/copy_binary.h"
#include "pg/serialize.h"
#include "pg/types/logical.h"
#include "server/utils/message_buffer.h"

namespace sdb::connector {
namespace {

duckdb::CopyFormatOptions CheckBinaryOptions(const duckdb::CopyInfo& info,
                                             bool from) {
  auto options = duckdb::ParseCopyFormatOptions(duckdb::CopyFormat::BINARY,
                                                from, info.options);
  duckdb::CheckCopyFormatOptions(options, from);
  return options;
}

sdb::pg::SerializationContext BinaryCopyContext(
  duckdb::ClientContext& context) {
  sdb::pg::SerializationContext ctx;
  sdb::pg::FillContext(ConnectionContext::Get(context), ctx);
  return ctx;
}

class PgBinaryCopyEncoder final : public duckdb::CopyRowsEncoder {
 public:
  PgBinaryCopyEncoder(duckdb::ClientContext& context,
                      std::span<const duckdb::LogicalType> types)
    : _ctx{BinaryCopyContext(context)},
      _serializer{types,
                  std::vector<sdb::pg::VarFormat>(types.size(),
                                                  sdb::pg::VarFormat::Binary),
                  _ctx} {}

  void Encode(duckdb::DataChunk& chunk, message::Buffer& out) final {
    _serializer.Write(out, _ctx, chunk, 0, chunk.size(), {.field_count = true});
  }

 private:
  sdb::pg::SerializationContext _ctx;
  sdb::pg::ChunkSerializer _serializer;
};

class PgBinaryCopyBindData final : public sdb::connector::PgCopyRowsBindData {
 public:
  PgBinaryCopyBindData(duckdb::vector<duckdb::LogicalType> types,
                       std::optional<int64_t> compression_level)
    : _sql_types{std::move(types)}, _compression_level{compression_level} {}

  std::optional<int64_t> CompressionLevel() const final {
    return _compression_level;
  }

  duckdb::unique_ptr<duckdb::CopyRowsEncoder> MakeEncoder(
    duckdb::ClientContext& context) const final {
    return duckdb::make_uniq<PgBinaryCopyEncoder>(context, _sql_types);
  }

  void WriteHeader(duckdb::ClientContext&, message::Buffer& out) const final {
    message::Writer writer{out};
    writer.Write(sdb::pg::kPgCopyHeader);
    writer.Commit(false);
  }

  void WriteTrailer(bool, message::Buffer& out) const final {
    message::Writer writer{out};
    absl::big_endian::Store16(writer.Alloc(sizeof(sdb::pg::kPgCopyTrailer)),
                              sdb::pg::kPgCopyTrailer);
    writer.Commit(false);
  }

 private:
  duckdb::vector<duckdb::LogicalType> _sql_types;
  std::optional<int64_t> _compression_level;
};

duckdb::unique_ptr<duckdb::FunctionData> BindCopyTo(
  duckdb::ClientContext&, duckdb::CopyFunctionBindInput& input,
  const duckdb::vector<duckdb::Identifier>&,
  const duckdb::vector<duckdb::LogicalType>& sql_types) {
  sdb::pg::CheckColumnCount(sql_types.size());
  return duckdb::make_uniq<PgBinaryCopyBindData>(
    sql_types, CheckBinaryOptions(input.info, false).compression_level);
}

struct ReadPgBinaryBindData final : public duckdb::TableFunctionData {
  std::string path;
  std::string source;
  duckdb::vector<duckdb::LogicalType> types;
  std::vector<std::string> names;
  duckdb::idx_t file_size = 0;

  std::unique_ptr<duckdb::ScanFile> TakeFile() const {
    std::lock_guard guard{file_lock};
    return std::move(file);
  }

  duckdb::unique_ptr<duckdb::FunctionData> Copy() const final {
    auto result = duckdb::make_uniq<ReadPgBinaryBindData>();
    result->path = path;
    result->source = source;
    result->types = types;
    result->names = names;
    result->file_size = file_size;
    return result;
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    const auto& o = other.Cast<ReadPgBinaryBindData>();
    return path == o.path && source == o.source && types == o.types &&
           names == o.names;
  }

  mutable std::mutex file_lock;
  mutable std::unique_ptr<duckdb::ScanFile> file;
};

duckdb::unique_ptr<duckdb::FunctionData> BindRead(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  duckdb::vector<duckdb::LogicalType>& return_types,
  duckdb::vector<duckdb::Identifier>& names) {
  auto result = duckdb::make_uniq<ReadPgBinaryBindData>();
  result->path = duckdb::TableFunctionFileBindInput::GetFile(input).path;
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
                     : absl::StrCat("read_binary '", result->path, "'");
  auto file = OpenCopyFromFile(context, result->path);
  result->file_size = file->FileSize();
  if (!file_input.schema_only || file->Stream()) {
    result->file = std::move(file);
  }
  return result;
}

duckdb::unique_ptr<duckdb::GlobalTableFunctionState> InitGlobalRead(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  const auto& bind = input.bind_data->Cast<ReadPgBinaryBindData>();
  auto file = bind.TakeFile();
  if (!file) {
    file = OpenCopyFromFile(context, bind.path);
  }
  return InitCopyFromGlobal(context, std::move(file),
                            pg::CopyInTarget{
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
      options.Add("columns", duckdb::LogicalType::ANY);
    });
  single.projection_pushdown = true;
  single.filter_pushdown = true;
  single.get_virtual_columns = [](duckdb::ClientContext&,
                                  duckdb::optional_ptr<duckdb::FunctionData>) {
    duckdb::virtual_column_map_t result;
    result.emplace(
      duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER,
      duckdb::TableColumn("file_row_number", duckdb::LogicalType::BIGINT));
    return result;
  };
  single.cardinality = [](duckdb::ClientContext&,
                          const duckdb::FunctionData* bind_data) {
    const auto& bind = bind_data->Cast<ReadPgBinaryBindData>();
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
    [](duckdb::optional_ptr<const duckdb::FunctionData>) { return true; };
  settings.row_storage = true;
  settings.row_id_names = {"file_index", "file_offset"};
  return duckdb::TableFunctionMultiFileWrapper::CreateFunctionSet(
    ReadPgBinarySingleFunction(), duckdb::Identifier("read_binary"),
    std::move(settings));
}

duckdb::unique_ptr<duckdb::FunctionData> BindFrom(
  duckdb::ClientContext& context, duckdb::CopyFromFunctionBindInput& input,
  duckdb::vector<duckdb::Identifier>& expected_names,
  duckdb::vector<duckdb::LogicalType>& expected_types) {
  auto rules = duckdb::make_shared_ptr<duckdb::CopyFromRules>();
  rules->options = CheckBinaryOptions(input.info, true);
  rules->table = input.info.GetQualifiedName().Name().GetIdentifierName();
  rules->names = CopyNames(expected_names);
  return duckdb::TableFunctionMultiFileWrapper::MultiFileBindCopyRules(
    context, input, expected_names, expected_types, std::move(rules));
}

}  // namespace

void RegisterPgBinaryCopyFunction(duckdb::DatabaseInstance& db) {
  duckdb::ExtensionLoader loader(db, "serenedb");
  duckdb::CopyFunction func("binary");
  func.extension = "binary";
  func.copy_to_bind = BindCopyTo;
  func.copy_to_select = [](duckdb::CopyToSelectInput& input) {
    return CopyToSelect(input, {}, {}, duckdb::ValueRendering::POSTGRES);
  };
  duckdb::SetCopyRowsCallbacks(func);
  auto read = ReadPgBinaryFunction();
  func.copy_from_bind = BindFrom;
  func.copy_from_function = *read.functions[0];
  loader.RegisterFunction(std::move(func));
  loader.RegisterFunction(std::move(read));
  duckdb::TableFunctionSet single{"read_single_binary_file"};
  single.AddFunction(ReadPgBinarySingleFunction());
  loader.RegisterFunction(std::move(single));
}

}  // namespace sdb::connector
