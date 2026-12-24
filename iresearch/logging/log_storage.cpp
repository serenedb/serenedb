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

#include "iresearch/logging/log_storage.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstring>
#include <utility>
#include <vector>

#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/printer.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/formats/csv_encoder.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

constexpr LogColumn kColumns[] = {
  {"context_id", LogicalTypeId::UBIGINT},
  {"scope", LogicalTypeId::VARCHAR},
  {"connection_id", LogicalTypeId::UBIGINT},
  {"transaction_id", LogicalTypeId::UBIGINT},
  {"query_id", LogicalTypeId::UBIGINT},
  {"thread_id", LogicalTypeId::UBIGINT},
  {"timestamp", LogicalTypeId::TIMESTAMP_TZ},
  {"type", LogicalTypeId::VARCHAR},
  {"log_level", LogicalTypeId::VARCHAR},
  {"message", LogicalTypeId::VARCHAR},
};
constexpr size_t kContextColumns = 6;

constexpr LogColumn kEntryColumns[] = {
  kColumns[0], kColumns[6], kColumns[7], kColumns[8], kColumns[9],
};

constexpr std::string_view kEmpty;

std::vector<LogicalType> TypesOf(LogTable table) {
  const auto columns = LogColumns(table);
  std::vector<LogicalType> types;
  types.reserve(columns.size());
  for (const auto& column : columns) {
    types.emplace_back(column.type);
  }
  return types;
}

class ChunkRow {
 public:
  explicit ChunkRow(DataChunk& chunk) noexcept
    : _chunk{chunk}, _row{chunk.size()} {}

  void Commit() { _chunk.SetChildCardinality(_row + 1); }

  void Put(uint64_t value) { Set(value); }
  void Put(timestamp_t value) { Set(value); }

  void Put(optional_idx value) {
    if (value.IsValid()) {
      return Set(value.GetIndex());
    }
    FlatVector::ValidityMutable(_chunk.data[_column++]).SetInvalid(_row);
  }

  void Put(std::string_view text) {
    Set(StringVector::AddString(_chunk.data[_column], text));
  }

 private:
  template<typename T>
  void Set(T value) {
    FlatVector::GetDataMutable<T>(_chunk.data[_column++])[_row] = value;
  }

  DataChunk& _chunk;
  const idx_t _row;
  idx_t _column = 0;
};

class CsvLine {
 public:
  CsvLine(std::string& out, const ByteSet& specials, char delimiter)
    : _quoting{.quote = '"',
               .escape = '"',
               .null_str = kEmpty,
               .specials = &specials},
      _delimiter{delimiter},
      _out{out} {}

  void Put(std::string_view field) {
    Separate();
    uint32_t size = 0;
    const auto flags = CsvClassify(_quoting, *_quoting.specials, field, size);
    const auto at = _out.size();
    _out.resize_and_overwrite(at + size, [&](char* data, size_t total) {
      CsvWriteClassified(_quoting, data + at, field, flags);
      return total;
    });
  }

  void Put(uint64_t value) { Put(absl::AlphaNum(value).Piece()); }

  void Put(optional_idx value) {
    if (value.IsValid()) {
      return Put(value.GetIndex());
    }
    Separate();
  }

  void Put(timestamp_t value) {
    static constexpr std::string_view kZone = "+00";
    char text[TimestampToStringCast::MAX_LENGTH + kZone.size()];
    const auto size = TimestampToStringCast::Write(value, text);
    kZone.copy(text + size, kZone.size());
    Put(std::string_view{text, size + kZone.size()});
  }

 private:
  void Separate() {
    if (!std::exchange(_first, false)) {
      _out += _delimiter;
    }
  }

  const CsvQuoting _quoting;
  const char _delimiter;
  bool _first = true;
  std::string& _out;
};

void PutContext(auto& row, const LogOrigin& origin) {
  const auto& context = origin.context;
  row.Put(origin.id);
  row.Put(magic_enum::enum_name(context.scope));
  row.Put(context.connection_id);
  row.Put(context.transaction_id);
  row.Put(context.query_id);
  row.Put(context.thread_id);
}

void PutEntry(auto& row, const LogEntry& entry) {
  row.Put(entry.timestamp);
  row.Put(entry.type);
  row.Put(magic_enum::enum_name(entry.level));
  row.Put(entry.message);
}

void Append(FileHandle& file, std::string& text) {
  absl::Cleanup cut = [&, end = file.GetFileSize()] {
    try {
      file.Truncate(NumericCast<int64_t>(end));
    } catch (const std::exception&) {
    }
  };
  SDB_IF_FAILURE("log_write_fails") {
    file.Write(text.data(), text.size() / 2);
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DISK_FULL),
                    ERR_MSG("no space left on device"));
  }
  file.Write(text.data(), text.size());
  std::move(cut).Cancel();
}

}  // namespace

std::span<const LogColumn> LogColumns(LogTable table) {
  switch (table) {
    case LogTable::Entries:
      return kEntryColumns;
    case LogTable::Contexts:
      return std::span{kColumns}.first<kContextColumns>();
    case LogTable::All:
      return kColumns;
  }
}

void SetLogStorageOption(LogStorageOptions& options, std::string_view storage,
                         std::string_view name, const Value& value) {
  const bool to_file =
    absl::EqualsIgnoreCase(storage, LogConfig::FILE_STORAGE_NAME);
  const bool to_stdout =
    absl::EqualsIgnoreCase(storage, LogConfig::STDOUT_STORAGE_NAME);
  const bool to_memory =
    absl::EqualsIgnoreCase(storage, LogConfig::IN_MEMORY_STORAGE_NAME);
  if (to_file && name == "path") {
    options.path = value.IsNull() ? std::string{} : value.ToString();
    return;
  }
  const auto given = [&] -> const Value& {
    if (value.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG("log storage option \"", name, "\" cannot be NULL"));
    }
    return value;
  };
  if (to_file && name == "normalize") {
    options.normalize = given().GetValue<bool>();
  } else if ((to_file || to_stdout) && name == "delim") {
    const auto delimiter = given().ToString();
    if (delimiter.size() != 1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("log storage option \"delim\" must be a single one-byte "
                "character"));
    }
    options.delim = delimiter.front();
  } else if ((to_file || to_stdout || to_memory) && name == "buffer_size") {
    options.buffer_size = given().GetValue<uint64_t>();
  } else if ((to_file || to_stdout || to_memory) &&
             name == "only_flush_on_full_buffer") {
    options.only_flush_on_full_buffer = given().GetValue<bool>();
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Unrecognized log storage config option for storage: '",
              to_file     ? "FileLogStorage"
              : to_stdout ? "StdOutLogStorage"
              : to_memory ? "InMemoryLogStorage"
                          : storage,
              "': '", name, "'"));
  }
}

LogStorageOptions Merged(LogStorageOptions options,
                         const LogStorageOptions& change) {
  const auto take = [](auto& option, const auto& changed) {
    if (changed) {
      option = changed;
    }
  };
  if (change.path) {
    options.normalize.reset();
  }
  take(options.path, change.path);
  take(options.normalize, change.normalize);
  take(options.delim, change.delim);
  take(options.buffer_size, change.buffer_size);
  take(options.only_flush_on_full_buffer, change.only_flush_on_full_buffer);
  return options;
}

std::shared_ptr<LogStorage> MakeLogStorage(std::string_view name,
                                           const LogStorageOptions& options) {
  if (name == LogConfig::IN_MEMORY_STORAGE_NAME) {
    return std::make_shared<MemoryLogStorage>(options);
  }
  const bool to_file = name == LogConfig::FILE_STORAGE_NAME;
  if (!to_file && name != LogConfig::STDOUT_STORAGE_NAME) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Log storage '", name, "' is not yet registered"));
  }
  return std::make_shared<CsvLogStorage>(options, to_file);
}

MemoryLogStorage::Buffered::Buffered(LogTable table, uint64_t capacity)
  : rows{Allocator::DefaultAllocator(), TypesOf(table)} {
  buffer.Initialize(Allocator::DefaultAllocator(), rows.Types(), capacity);
}

MemoryLogStorage::MemoryLogStorage(const LogStorageOptions& options)
  : _limit{std::max<uint64_t>(
      options.buffer_size.value_or(STANDARD_VECTOR_SIZE), 1)},
    _contexts{LogTable::Contexts, _limit},
    _entries{LogTable::Entries, _limit} {}

void MemoryLogStorage::Write(const LogEntry& entry) {
  if (entry.first_of_origin) {
    ChunkRow row{_contexts.buffer};
    PutContext(row, entry.origin);
    row.Commit();
  }
  ChunkRow row{_entries.buffer};
  row.Put(entry.origin.id);
  PutEntry(row, entry);
  row.Commit();
}

void MemoryLogStorage::Flush() {
  const absl::Cleanup reset = [&] {
    _contexts.buffer.Reset();
    _entries.buffer.Reset();
  };
  for (auto* table : {&_contexts, &_entries}) {
    if (table->buffer.size() != 0) {
      table->rows.Append(table->buffer);
    }
  }
}

void MemoryLogStorage::Truncate() {
  for (auto* table : {&_contexts, &_entries}) {
    table->buffer.Reset();
    table->rows.Reset();
  }
}

CsvLogStorage::CsvLogStorage(const LogStorageOptions& options, bool to_file)
  : _delimiter{options.delim.value_or(to_file ? ',' : '\t')},
    _limit{std::max<uint64_t>(
      options.buffer_size.value_or(to_file ? STANDARD_VECTOR_SIZE : 1), 1)},
    _specials{CsvWriteSpecials(_delimiter, '"', '#')} {
  if (!to_file) {
    return;
  }
  if (!options.path || options.path->empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("The 'file' log storage needs a path"));
  }
  const auto& path = *options.path;
  if (RuntimeFileSystem::IsRemote(path)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Cannot log to '", path, "': log files must be on a local disk"));
  }
  const bool one_file = path.ends_with(".csv");
  _split = options.normalize.value_or(!one_file);
  if (_split && one_file) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Can not set path to '", path,
              "' while normalize is true. Normalize writes multiple log files "
              "to more efficiently store log entries. Please specify a "
              "directory path instead of a csv file path, or set normalize to "
              "false."));
  }
  auto& files = irs::Runtime::Get().Files();
  if (files.SubSystemIsDisabled("LocalFileSystem")) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("Can not enable file logging with the LocalFileSystem disabled"));
  }
  if (!one_file) {
    files.CreateDirectoriesRecursive(path);
  } else if (const auto end = path.rfind('/'); end != std::string::npos) {
    files.CreateDirectoriesRecursive(path.substr(0, end));
  }
  if (_split) {
    _entries.table = LogTable::Entries;
    Open(_contexts, files.JoinPath(path, "sdb_log_contexts.csv"));
  }
  Open(_entries, one_file ? path : files.JoinPath(path, "sdb_log_entries.csv"));
}

void CsvLogStorage::Open(Output& output, std::string path) const {
  output.path = std::move(path);
  output.file = irs::Runtime::Get().Files().OpenFile(
    output.path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_APPEND |
                   FileFlags::FILE_FLAGS_FILE_CREATE |
                   FileFlags::FILE_FLAGS_DISABLE_LOGGING);
  if (output.file->GetFileSize() == 0) {
    WriteHeader(output);
  }
}

void CsvLogStorage::WriteHeader(Output& output) const {
  std::string header;
  CsvLine line{header, _specials, _delimiter};
  for (const auto& column : LogColumns(output.table)) {
    line.Put(column.name);
  }
  output.file->Write(header.data(), header.size());
}

void CsvLogStorage::Write(const LogEntry& entry) {
  const auto write = [&](Output& output, auto&& put) {
    if (output.file) {
      output.text += '\n';
    }
    CsvLine line{output.text, _specials, _delimiter};
    put(line);
    if (!output.file) {
      output.text += '\n';
    }
  };
  if (_split && entry.first_of_origin) {
    write(_contexts, [&](CsvLine& line) { PutContext(line, entry.origin); });
  }
  write(_entries, [&](CsvLine& line) {
    if (_split) {
      line.Put(entry.origin.id);
    } else {
      PutContext(line, entry.origin);
    }
    PutEntry(line, entry);
  });
  ++_rows;
}

void CsvLogStorage::Flush() {
  const absl::Cleanup reset = [&] {
    _rows = 0;
    _contexts.text.clear();
    _entries.text.clear();
  };
  for (auto* output : {&_contexts, &_entries}) {
    if (output->text.empty()) {
      continue;
    }
    if (output->file) {
      Append(*output->file, output->text);
    } else {
      Printer::RawPrint(OutputStream::STREAM_STDOUT, output->text);
      Printer::Flush(OutputStream::STREAM_STDOUT);
    }
  }
}

void CsvLogStorage::Truncate() {
  _rows = 0;
  for (auto* output : {&_contexts, &_entries}) {
    output->text.clear();
    if (output->file) {
      output->file->Truncate(0);
      WriteHeader(*output);
    }
  }
}

std::unique_ptr<TableRef> CsvLogStorage::Read(LogTable table) const {
  if (_split && table == LogTable::All) {
    return nullptr;
  }
  const auto& output =
    _split && table == LogTable::Contexts ? _contexts : _entries;
  child_list_t<Value> columns;
  for (const auto& column : LogColumns(output.table)) {
    columns.emplace_back(Identifier{column.name},
                         Value{LogicalType{column.type}.ToString()});
  }
  std::vector<FunctionArgument> arguments;
  arguments.emplace_back(ConstantExpression::String(output.path));
  arguments.emplace_back("columns", ConstantExpression::FromValue(
                                      Value::STRUCT(std::move(columns))));
  arguments.emplace_back("auto_detect", ConstantExpression::Boolean(false));
  arguments.emplace_back("header", ConstantExpression::Boolean(true));
  arguments.emplace_back(
    "delim", ConstantExpression::String(std::string(1, _delimiter)));
  arguments.emplace_back("quote", ConstantExpression::String("\""));
  arguments.emplace_back("escape", ConstantExpression::String("\""));
  arguments.emplace_back("allow_quoted_nulls",
                         ConstantExpression::Boolean(false));
  auto file = std::make_unique<TableFunctionRef>();
  file->function = FunctionExpression::Builtin(
    "read_csv", std::move(arguments), sdb::catalog::Kind::TableFunction);

  auto node = std::make_unique<SelectNode>();
  for (const auto& column : LogColumns(table)) {
    node->select_list.push_back(
      std::make_unique<ColumnRefExpression>(Identifier{column.name}));
  }
  node->from_table = std::move(file);
  if (output.table != table && table == LogTable::Contexts) {
    node->modifiers.push_back(std::make_unique<DistinctModifier>());
  }
  return std::make_unique<SubqueryRef>(
    std::make_unique<SelectStatement>(std::move(node)));
}

}  // namespace duckdb
