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

#include "iresearch/clickhouse/clickhouse_connection.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>
#include <absl/time/clock.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <iresearch/cloud/aws/sigv4.hpp>
#include <iresearch/common/arrow/arrow_schema_util.hpp>
#include <iresearch/common/types/uuid.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/database_connector/query_log.hpp>
#include <iresearch/http/settings.hpp>
#include <iresearch/main/client_context_file_opener.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/runtime/async_runtime.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

#include "catalog/source.h"

namespace sdb::remote {
namespace {

using duckdb::ArrowIpcCodec;
using duckdb::ArrowIpcMessageType;
using duckdb::idx_t;
using duckdb::LogicalTypeId;

constexpr size_t kErrorBytes = 64 << 10;
constexpr size_t kLongStatement = 64 << 10;
constexpr size_t kStatementElements = 500'000;
constexpr idx_t kBatchRows = 32 * STANDARD_VECTOR_SIZE;
constexpr idx_t kBlockRows = 1 << 20;
constexpr idx_t kBlockBytes = 16 << 20;
constexpr std::chrono::seconds kCancelTimeout{5};
constexpr std::string_view kCode = "Code: ";

struct KnownError {
  uint32_t code;
  int sqlstate;
};

constexpr KnownError kKnownErrors[] = {
  {1, ERRCODE_FEATURE_NOT_SUPPORTED},
  {15, ERRCODE_DUPLICATE_COLUMN},
  {16, ERRCODE_UNDEFINED_COLUMN},
  {36, ERRCODE_INVALID_PARAMETER_VALUE},
  {46, ERRCODE_UNDEFINED_FUNCTION},
  {47, ERRCODE_UNDEFINED_COLUMN},
  {48, ERRCODE_FEATURE_NOT_SUPPORTED},
  {53, ERRCODE_DATATYPE_MISMATCH},
  {57, ERRCODE_DUPLICATE_TABLE},
  {60, ERRCODE_UNDEFINED_TABLE},
  {62, ERRCODE_SYNTAX_ERROR},
  {69, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE},
  {81, ERRCODE_INVALID_SCHEMA_NAME},
  {82, ERRCODE_DUPLICATE_SCHEMA},
  {153, ERRCODE_DIVISION_BY_ZERO},
  {159, ERRCODE_QUERY_CANCELED},
  {164, ERRCODE_READ_ONLY_SQL_TRANSACTION},
  {192, ERRCODE_INVALID_PASSWORD},
  {193, ERRCODE_INVALID_PASSWORD},
  {202, ERRCODE_TOO_MANY_CONNECTIONS},
  {241, ERRCODE_OUT_OF_MEMORY},
  {243, ERRCODE_DISK_FULL},
  {349, ERRCODE_NOT_NULL_VIOLATION},
  {394, ERRCODE_QUERY_CANCELED},
  {407, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE},
  {469, ERRCODE_CHECK_VIOLATION},
  {497, ERRCODE_INSUFFICIENT_PRIVILEGE},
  {516, ERRCODE_INVALID_PASSWORD},
};

int SqlStateOf(std::string_view message) noexcept {
  uint32_t code = 0;
  if (!absl::ConsumePrefix(&message, kCode) ||
      !absl::SimpleAtoi(message.substr(0, message.find('.')), &code)) {
    return ERRCODE_FDW_ERROR;
  }
  const auto* known = absl::c_find_if(
    kKnownErrors, [&](const KnownError& error) { return error.code == code; });
  return known == std::end(kKnownErrors) ? ERRCODE_FDW_ERROR : known->sqlstate;
}

std::string_view Clean(std::string_view message) noexcept {
  if (const auto code = message.find(kCode); code != std::string_view::npos) {
    message.remove_prefix(code);
  }
  return absl::StripTrailingAsciiWhitespace(
    message.substr(0, message.rfind(" (version ")));
}

std::string_view CompressionMethod(ClickHouseCompression compression) {
  switch (compression) {
    case ClickHouseCompression::None:
      return "none";
    case ClickHouseCompression::Lz4:
      return "lz4_frame";
    case ClickHouseCompression::Zstd:
      return "zstd";
  }
}

ArrowIpcCodec CodecOf(ClickHouseCompression compression) {
  switch (compression) {
    case ClickHouseCompression::None:
      return ArrowIpcCodec::NONE;
    case ClickHouseCompression::Lz4:
      return ArrowIpcCodec::LZ4_FRAME;
    case ClickHouseCompression::Zstd:
      return ArrowIpcCodec::ZSTD;
  }
}

std::string UrlOf(const ClickHouseChannel& channel,
                  const ClickHouseRequest& request, std::string_view id) {
  auto url = absl::StrCat(
    channel.settings.url, "&output_format_arrow_compression_method=",
    CompressionMethod(request.bulk ? channel.settings.compression
                                   : ClickHouseCompression::None),
    "&query_id=", id, request.params);
  if (request.bulk) {
    absl::StrAppend(&url, "&max_block_size=", kBlockRows,
                    "&preferred_block_size_bytes=", kBlockBytes);
  }
  if (const auto size = request.sql.size(); size > kLongStatement) {
    const auto elements = std::max(size, kStatementElements);
    absl::StrAppend(&url, "&max_query_size=", size + 1,
                    "&max_ast_elements=", elements,
                    "&max_expanded_ast_elements=", elements);
  }
  const auto timeout =
    request.timed
      ? duckdb::Settings::Get<duckdb::ChStatementTimeoutMillisSetting>(
          channel.context)
      : 0;
  if (timeout != 0) {
    absl::StrAppend(
      &url, "&max_execution_time=", static_cast<double>(timeout) / 1000);
  }
  return url;
}

irs::http::Options OptionsOf(duckdb::ClientContext& context) {
  duckdb::ClientContextFileOpener opener{context};
  auto options = irs::http::ReadOptions(&opener);
  options.timeout = std::chrono::milliseconds{0};
  return options;
}

void Align(ArrowSchema& schema, const duckdb::LogicalType& type) {
  if (schema.dictionary) {
    Align(*schema.dictionary, type);
    return;
  }
  const std::string_view format = schema.format;
  const auto set = [&](std::string changed) {
    duckdb::ArrowSchemaSetFormat(schema, std::move(changed));
  };
  switch (type.id()) {
    case LogicalTypeId::DATE:
      if (format == "i") {
        set("tdD");
      }
      return;
    case LogicalTypeId::TIMESTAMP:
      if (format == "l") {
        set("tsu:");
      } else if (format.starts_with("ts") && format.size() > 4) {
        set(std::string{format.substr(0, 4)});
      }
      return;
    case LogicalTypeId::DECIMAL:
      if (format == "i" || format == "l" || format == "w:16") {
        set(absl::StrCat("d:", duckdb::DecimalType::GetWidth(type), ",",
                         duckdb::DecimalType::GetScale(type),
                         format == "i"   ? ",32"
                         : format == "l" ? ",64"
                                         : ""));
      }
      return;
    case LogicalTypeId::BLOB:
      if (format == "u" || format == "U") {
        set(format == "u" ? "z" : "Z");
      }
      return;
    case LogicalTypeId::LIST:
      if (schema.n_children == 1) {
        Align(*schema.children[0], duckdb::ListType::GetChildType(type));
      }
      return;
    case LogicalTypeId::MAP:
      if (schema.n_children == 1 && schema.children[0]->n_children == 2) {
        const auto& entry = *schema.children[0];
        Align(*entry.children[0], duckdb::MapType::KeyType(type));
        Align(*entry.children[1], duckdb::MapType::ValueType(type));
      }
      return;
    case LogicalTypeId::STRUCT: {
      const auto count = std::min(duckdb::StructType::GetChildCount(type),
                                  static_cast<idx_t>(schema.n_children));
      for (idx_t i = 0; i != count; ++i) {
        Align(*schema.children[i], duckdb::StructType::GetChildType(type, i));
      }
      return;
    }
    default:
      return;
  }
}

duckdb::ClientProperties WriterProperties(duckdb::ClientContext& context) {
  auto properties = context.GetClientProperties();
  properties.arrow_offset_size = duckdb::ArrowOffsetSize::REGULAR;
  properties.arrow_use_list_view = false;
  properties.arrow_lossless_conversion = false;
  return properties;
}

std::span<const char> Bytes(
  const duckdb::ext_arrow::ArrowIpcBytes& bytes) noexcept {
  return {reinterpret_cast<const char*>(bytes.data.get()), bytes.size};
}

}  // namespace

ClickHouseSettings::ClickHouseSettings(const catalog::Options& options) {
  std::string host = "localhost";
  std::string database = "default";
  uint16_t port = 0;
  bool secure = false;
  for (const auto& [name, value] : options) {
    if (name == "host") {
      host = value.ToString();
    } else if (name == "port") {
      port = duckdb::USmallIntValue::Get(value);
      if (port == 0) {
        catalog::ThrowInvalidOption(name, "0");
      }
    } else if (name == "user") {
      user = value.ToString();
    } else if (name == "password") {
      password = value.ToString();
    } else if (name == "database") {
      database = value.ToString();
    } else if (name == "secure") {
      secure = duckdb::BooleanValue::Get(value);
    } else if (name == "compression") {
      compression = catalog::ChoiceOf<ClickHouseCompression>(
        name, duckdb::StringValue::Get(value));
    } else if (name == "binary_as_blob") {
      binary_as_blob = duckdb::BooleanValue::Get(value);
    }
  }
  if (port == 0) {
    port = secure ? 8443 : 8123;
  }
  const bool bracket = host.contains(':');
  url = absl::StrCat(secure ? "https://" : "http://", bracket ? "[" : "", host,
                     bracket ? "]" : "", ":", port,
                     "/?default_format=ArrowStream"
                     "&output_format_arrow_string_as_string=1"
                     "&output_format_arrow_low_cardinality_as_dictionary=1"
                     "&input_format_null_as_default=0&database=");
  irs::aws::AppendUriEncoded(url, database, true);
}

ClickHouseExchange::ClickHouseExchange(const ClickHouseChannel& channel,
                                       const ClickHouseRequest& request)
  : _channel{channel},
    _object{request.object},
    _op{request.op},
    _sql{request.sql},
    _id{duckdb::UUID::ToString(duckdb::UUID::GenerateRandomUUID())},
    _url{UrlOf(channel, request, _id)},
    _content_type{request.content_type},
    _headers{{{"X-ClickHouse-User", channel.settings.user},
              {"X-ClickHouse-Key", channel.settings.password},
              {"Content-Type", _content_type}}},
    _body{request.body.empty() ? std::vector<std::span<const char>>{_sql}
                               : request.body},
    _options{OptionsOf(channel.context)},
    _request{
      .method = irs::http::Method::Post,
      .url = _url,
      .headers = std::span{_headers}.first(_content_type.empty() ? 2 : 3),
      .body = _body,
      .once = request.writes,
    },
    _reader{_request, _options} {
  const auto start = absl::Now();
  const bool answered = [&] {
    const duckdb::TaskScheduler::BlockingScope blocking;
    return _reader.Open();
  }();
  LogQuery<ClickHouseQueryLog>(channel.context, _sql, start);
  if (!answered) {
    ThrowUnanswered();
  }
  if (const auto status = _reader.GetHead().status; status != 200) {
    const auto text = Rest({});
    ThrowRemote(text.empty() ? absl::StrCat("HTTP status ", status) : text);
  }
}

size_t ClickHouseExchange::Read(std::span<char> into) {
  const duckdb::TaskScheduler::BlockingScope blocking;
  const auto read = _reader.Read(into);
  if (read < 0) {
    ThrowUnanswered();
  }
  return static_cast<size_t>(read);
}

size_t ClickHouseExchange::ReadUpTo(std::span<char> into) {
  size_t filled = 0;
  while (filled != into.size()) {
    const auto read = Read(into.subspan(filled));
    if (read == 0) {
      break;
    }
    filled += read;
  }
  return filled;
}

uint64_t ClickHouseExchange::RowsWritten() const {
  constexpr std::string_view kWritten = "\"written_rows\":\"";
  auto summary =
    _reader.GetHead().headers.Find("X-ClickHouse-Summary").value_or("");
  const auto begin = summary.find(kWritten);
  if (begin == std::string_view::npos) {
    return 0;
  }
  summary.remove_prefix(begin + kWritten.size());
  uint64_t rows = 0;
  return absl::SimpleAtoi(summary.substr(0, summary.find('"')), &rows) ? rows
                                                                       : 0;
}

void ClickHouseExchange::Cancel() const {
  auto options = _options;
  options.timeout = kCancelTimeout;
  options.retries = 0;
  options.logger = nullptr;
  irs::AsyncRuntime::Get()
    .Run([settings = _channel.settings, options = std::move(options),
          sql = absl::StrCat("KILL QUERY WHERE query_id = '", _id, "' ASYNC")] {
      const irs::http::Header headers[] = {
        {"X-ClickHouse-User", settings.user},
        {"X-ClickHouse-Key", settings.password},
      };
      const std::span<const char> body[] = {sql};
      irs::http::Fetch(
        {
          .method = irs::http::Method::Post,
          .url = settings.url,
          .headers = headers,
          .body = body,
        },
        options);
    })
    .Detach();
}

void ClickHouseExchange::ThrowUnanswered() {
  const auto result = _reader.Finish();
  if (result.interrupted) {
    Cancel();
  }
  _channel.context.InterruptCheck();
  if (result.interrupted) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED),
                    ERR_MSG("canceling statement due to user request"));
  }
  if (result.unsent) {
    catalog::ThrowCannotConnect(_channel.server, result.error);
  }
  if (_request.once) {
    catalog::ThrowNotConfirmed(_channel.server, "statement");
  }
  catalog::ThrowConnectionLost(_channel.server, result.error);
}

void ClickHouseExchange::ThrowChanged(uint32_t column) const {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("the type of column \"", _object->columns[column].name,
            _object->path.empty() ? "" : "\" of \"",
            absl::StrJoin(_object->path, "."), "\" has changed"),
    ERR_HINT("Run it again."));
}

void ClickHouseExchange::ThrowRemote(std::string_view message) const {
  message = Clean(message);
  if (const auto column = ClickHouseChangedColumn(message);
      column && _object && *column < _object->columns.size()) {
    ThrowChanged(*column);
  }
  THROW_SQL_ERROR(ERR_CODE(SqlStateOf(message)),
                  ERR_MSG("ClickHouse error ", _op, ": ", message),
                  ERR_CONTEXT("remote SQL command: ", _sql));
}

void ClickHouseExchange::ThrowBroken(std::string_view reason) const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                  ERR_MSG("ClickHouse error ", _op, ": ", reason),
                  ERR_CONTEXT("remote SQL command: ", _sql));
}

std::string ClickHouseExchange::Rest(std::string_view read) {
  std::string text{read};
  text.resize_and_overwrite(read.size() + kErrorBytes,
                            [](char*, size_t size) { return size; });
  text.resize(read.size() + ReadUpTo(std::span{text}.subspan(read.size())));
  return text;
}

void ClickHouseExchange::ThrowFrom(std::string_view read) {
  const auto text = Rest(read);
  if (!text.contains(kCode)) {
    ThrowBroken("the answer ends too early");
  }
  ThrowRemote(text);
}

uint64_t ClickHouseExecute(const ClickHouseChannel& channel,
                           ClickHouseRequest request) {
  request.params += "&wait_end_of_query=1";
  ClickHouseExchange exchange{channel, request};
  std::array<char, 4096> rest;
  while (exchange.Read(rest) != 0) {
  }
  return exchange.RowsWritten();
}

ClickHouseResult::ClickHouseResult(
  const ClickHouseChannel& channel, const ClickHouseRequest& request,
  std::span<const duckdb::LogicalType> types,
  std::span<const ClickHouseType* const> sources)
  : _context{channel.context},
    _exchange{channel, request},
    _sources{sources.begin(), sources.end()},
    _state{std::make_unique<duckdb::ArrowArrayWrapper>(), channel.context} {
  if (ReadMessage() != ArrowIpcMessageType::SCHEMA) {
    _exchange.ThrowBroken("the answer has no Arrow schema");
  }
  auto schema = duckdb::ArrowIpcDecodeSchema(_message.schema);
  _decoder = std::make_unique<duckdb::ArrowIpcDecoder>(
    schema, duckdb::BufferAllocator::Get(_context));
  _schema = std::move(schema.schema);
  const auto columns = static_cast<idx_t>(_schema->n_children);
  if (types.size() > columns) {
    _exchange.ThrowBroken(absl::StrCat("the answer has ", columns,
                                       " columns, expected ", types.size()));
  }
  for (idx_t i = 0; i != types.size(); ++i) {
    Align(*_schema->children[i], types[i]);
  }
  duckdb::ArrowTableFunction::PopulateArrowTableSchema(_context, _arrow,
                                                       *_schema.get());
  const auto& wire = _arrow.GetTypes();
  if (types.empty()) {
    _types = wire;
    return;
  }
  _types.assign(types.begin(), types.end());
  for (idx_t i = 0; i != _types.size(); ++i) {
    if (wire[i] == _types[i]) {
      continue;
    }
    if (_sources[i] && !_sources[i]->checked) {
      _exchange.ThrowChanged(_sources[i]->column);
    }
    _cast = true;
  }
  if (_cast) {
    _wire.Initialize(
      _context,
      std::vector<duckdb::LogicalType>(
        wire.begin(), wire.begin() + static_cast<ptrdiff_t>(_types.size())));
  }
}

void ClickHouseResult::ReadExactly(std::span<char> into) {
  if (const auto read = _exchange.ReadUpTo(into); read != into.size()) {
    _exchange.ThrowFrom({into.data(), read});
  }
}

ArrowIpcMessageType ClickHouseResult::ReadMessage() {
  std::array<char, 2 * sizeof(uint32_t)> prefix;
  const auto read = _exchange.ReadUpTo(prefix);
  if (read == 0) {
    return ArrowIpcMessageType::NONE;
  }
  uint32_t token = 0;
  int32_t size = 0;
  std::memcpy(&token, prefix.data(), sizeof(token));
  std::memcpy(&size, prefix.data() + sizeof(token), sizeof(size));
  if (read != prefix.size() || token != duckdb::ARROW_IPC_CONTINUATION ||
      size < 0) {
    _exchange.ThrowFrom({prefix.data(), read});
  }
  if (size == 0) {
    return ArrowIpcMessageType::NONE;
  }
  _metadata.resize_and_overwrite(static_cast<size_t>(size),
                                 [](char*, size_t length) { return length; });
  ReadExactly(_metadata);
  _message = duckdb::ArrowIpcMessage::Parse(
    reinterpret_cast<duckdb::const_data_ptr_t>(_metadata.data()),
    _metadata.size());
  _body = {};
  if (_message.body_length > 0) {
    const auto length = static_cast<idx_t>(_message.body_length);
    auto buffer = std::make_shared<duckdb::AllocatedData>(
      duckdb::BufferAllocator::Get(_context).Allocate(length));
    ReadExactly({reinterpret_cast<char*>(buffer->get()), length});
    _body.data = buffer->get();
    _body.size = length;
    _body.owner = std::move(buffer);
  }
  return _message.type;
}

bool ClickHouseResult::NextBatch() {
  auto type = ReadMessage();
  for (; type == ArrowIpcMessageType::DICTIONARY_BATCH; type = ReadMessage()) {
    _decoder->DecodeDictionary(_message, _body);
  }
  if (type == ArrowIpcMessageType::NONE) {
    _done = true;
    std::array<char, 256> rest;
    if (const auto read = _exchange.ReadUpTo(rest); read != 0) {
      _exchange.ThrowFrom({rest.data(), read});
    }
    return false;
  }
  if (type != ArrowIpcMessageType::RECORD_BATCH) {
    _exchange.ThrowBroken("the answer has an unexpected Arrow message");
  }
  auto batch = std::make_shared<duckdb::ArrowArrayWrapper>();
  _decoder->DecodeBatch(_message, _body, {}, batch->arrow_array);
  _state.chunk = std::move(batch);
  _state.Reset();
  return true;
}

bool ClickHouseResult::Next(duckdb::DataChunk& out) {
  while (_state.chunk_offset >=
         static_cast<idx_t>(_state.chunk->arrow_array.length)) {
    if (_done || !NextBatch()) {
      return false;
    }
  }
  const auto count = std::min<idx_t>(
    STANDARD_VECTOR_SIZE,
    static_cast<idx_t>(_state.chunk->arrow_array.length) - _state.chunk_offset);
  if (_cast) {
    _wire.Reset();
    _wire.SetChildCardinality(count);
    duckdb::ArrowTableFunction::ArrowToDuckDB(_state, _arrow.GetColumns(),
                                              _wire);
    ClickHouseConvert(_context, _wire, out, count, _sources);
  } else {
    out.SetChildCardinality(count);
    duckdb::ArrowTableFunction::ArrowToDuckDB(_state, _arrow.GetColumns(), out);
  }
  _state.chunk_offset += count;
  return true;
}

ClickHouseArrowWriter::ClickHouseArrowWriter(
  duckdb::ClientContext& context, std::vector<duckdb::LogicalType> types,
  const std::vector<duckdb::Identifier>& names,
  ClickHouseCompression compression)
  : _serializer{
      WriterProperties(context), duckdb::BufferAllocator::Get(context),
      duckdb::ext_arrow::ArrowIpcCompressionOptions{.type =
                                                      CodecOf(compression)}},
    _end{duckdb::ArrowIpcEncoder::EndOfStream()} {
  auto properties = WriterProperties(context);
  auto schema =
    duckdb::ext_arrow::CreateArrowIpcSchema(types, names, properties);
  _serializer.Init(schema.get(), types);
  _serializer.SerializeSchema(schema.get());
  _schema = _serializer.GetHeader();
}

void ClickHouseArrowWriter::Append(duckdb::DataChunk& chunk) {
  if (!_appender) {
    _appender = _serializer.NewAppender(kBatchRows);
  }
  _appender->Append(chunk, 0, chunk.size(), chunk.size());
  if (_appender->RowCount() >= kBatchRows) {
    Seal();
  }
}

void ClickHouseArrowWriter::Seal() {
  if (!_appender) {
    return;
  }
  _serializer.Serialize(*_appender);
  _appender.reset();
  auto message = _serializer.GetMessage();
  _size += message.size;
  _batches.push_back(std::move(message));
}

std::vector<std::span<const char>> ClickHouseArrowWriter::Body() {
  Seal();
  std::vector<std::span<const char>> body;
  body.reserve(_batches.size() + 2);
  body.push_back(Bytes(_schema));
  for (const auto& batch : _batches) {
    body.push_back(Bytes(batch));
  }
  body.emplace_back(_end);
  return body;
}

void ClickHouseArrowWriter::Clear() noexcept {
  _batches.clear();
  _size = 0;
}

}  // namespace sdb::remote
