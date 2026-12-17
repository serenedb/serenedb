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
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <chrono>
#include <cstring>

#include "iresearch/clickhouse/clickhouse_logging.hpp"
#include "iresearch/common/arrow/arrow_schema_util.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/http/settings.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/client_context_file_opener.hpp"
#include "iresearch/storage/buffer_manager.hpp"

namespace duckdb {
namespace {

constexpr size_t kErrorLimit = 64 * 1024;
constexpr idx_t kBatchRows = 32 * STANDARD_VECTOR_SIZE;
constexpr idx_t kBlockRows = 1 << 20;
constexpr idx_t kBlockBytes = 16 << 20;

uint16_t ParsePort(std::string_view value) {
  uint32_t port = 0;
  if (!absl::SimpleAtoi(value, &port) || port == 0 || port > 65535) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Invalid ClickHouse port: '", value, "'"));
  }
  return static_cast<uint16_t>(port);
}

bool IsUri(std::string_view text) {
  const auto scheme = text.find("://");
  return scheme != std::string_view::npos && scheme < text.find('=') &&
         scheme < text.find_first_of(" \t\n");
}

void ParseUri(std::string_view uri, ClickHouseConnectionParams& result) {
  const auto scheme_end = uri.find("://");
  const auto scheme = absl::AsciiStrToLower(uri.substr(0, scheme_end));
  result.secure = scheme == "clickhouses" || scheme == "https";
  auto rest = uri.substr(scheme_end + 3);
  std::string_view tail;
  if (const auto end = rest.find_first_of("/?");
      end != std::string_view::npos) {
    tail = rest.substr(end);
    rest = rest.substr(0, end);
  }
  if (const auto at = rest.rfind('@'); at != std::string_view::npos) {
    const auto userinfo = rest.substr(0, at);
    rest = rest.substr(at + 1);
    const auto colon = userinfo.find(':');
    result.user = userinfo.substr(0, colon);
    if (colon != std::string_view::npos) {
      result.password = userinfo.substr(colon + 1);
    }
  }
  if (rest.starts_with('[') && rest.find(']') != std::string_view::npos) {
    const auto close = rest.find(']');
    result.host = rest.substr(1, close - 1);
    if (rest.substr(close + 1).starts_with(':')) {
      result.port = ParsePort(rest.substr(close + 2));
    }
  } else if (absl::c_count(rest, ':') == 1) {
    const auto colon = rest.find(':');
    result.host = rest.substr(0, colon);
    result.port = ParsePort(rest.substr(colon + 1));
  } else {
    result.host = rest;
  }
  const auto query = tail.find('?');
  if (const auto path = tail.substr(0, query); path.size() > 1) {
    result.database = path.substr(1);
  }
  if (query == std::string_view::npos) {
    return;
  }
  for (std::string_view pair :
       absl::StrSplit(tail.substr(query + 1), '&', absl::SkipEmpty())) {
    if (const auto eq = pair.find('='); eq != std::string_view::npos) {
      result.Set(pair.substr(0, eq), pair.substr(eq + 1));
    }
  }
}

void ParseOptions(std::string_view text, ClickHouseConnectionParams& result) {
  size_t i = 0;
  while (true) {
    while (i < text.size() && absl::ascii_isspace(text[i])) {
      ++i;
    }
    if (i == text.size()) {
      return;
    }
    const auto key_start = i;
    while (i < text.size() && text[i] != '=' && !absl::ascii_isspace(text[i])) {
      ++i;
    }
    const auto key = text.substr(key_start, i - key_start);
    if (i == text.size() || text[i] != '=') {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Invalid ClickHouse connection option \"", key,
                              "\": expected key=value"));
    }
    ++i;
    std::string value;
    if (i < text.size() && text[i] == '\'') {
      for (++i; i < text.size() && text[i] != '\''; ++i) {
        if (text[i] == '\\' && i + 1 < text.size()) {
          ++i;
        }
        value += text[i];
      }
      if (i == text.size()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("Invalid ClickHouse connection string: "
                                "unterminated quoted value for \"",
                                key, "\""));
      }
      ++i;
    } else {
      const auto start = i;
      while (i < text.size() && !absl::ascii_isspace(text[i])) {
        ++i;
      }
      value = text.substr(start, i - start);
    }
    result.Set(key, value);
  }
}

std::string_view Clean(std::string_view message) {
  message = absl::StripTrailingAsciiWhitespace(message);
  if (const auto version = message.rfind(" (version ");
      version != std::string_view::npos && message.ends_with(')')) {
    message = message.substr(0, version);
  }
  return message;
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
  return "none";
}

std::string MakeUrl(optional_ptr<ClientContext> context,
                    const ClickHouseConnectionParams& params,
                    const ClickHouseRequest& request) {
  const bool bracket = params.host.find(':') != std::string::npos;
  auto url = absl::StrCat(
    params.secure ? "https://" : "http://", bracket ? "[" : "", params.host,
    bracket ? "]" : "", ":", params.Port(),
    "/?database=", StringUtil::URLEncode(params.database),
    "&default_format=ArrowStream&output_format_arrow_string_as_string=1"
    "&output_format_arrow_low_cardinality_as_dictionary=1"
    "&input_format_null_as_default=0&output_format_arrow_compression_method=",
    CompressionMethod(request.bulk ? params.compression
                                   : ClickHouseCompression::None),
    request.params);
  if (request.bulk) {
    absl::StrAppend(&url, "&max_block_size=", kBlockRows,
                    "&preferred_block_size_bytes=", kBlockBytes);
  }
  Value timeout;
  if (request.timed && context &&
      context->TryGetCurrentSetting("ch_statement_timeout_millis", timeout) &&
      !timeout.IsNull()) {
    if (const auto millis = timeout.GetValue<uint64_t>(); millis != 0) {
      absl::StrAppend(
        &url, "&max_execution_time=", static_cast<double>(millis) / 1000);
    }
  }
  return url;
}

irs::http::Options MakeOptions(optional_ptr<ClientContext> context) {
  irs::http::Options options;
  if (context) {
    ClientContextFileOpener opener{*context};
    options = irs::http::ReadOptions(&opener);
  }
  options.timeout = std::chrono::milliseconds{0};
  return options;
}

void Align(ArrowSchema& schema, const LogicalType& type) {
  if (schema.dictionary) {
    Align(*schema.dictionary, type);
    return;
  }
  const std::string_view format = schema.format;
  switch (type.id()) {
    case LogicalTypeId::DATE:
      if (format == "i") {
        ArrowSchemaSetFormat(schema, "tdD");
      }
      return;
    case LogicalTypeId::TIMESTAMP:
      if (format == "l") {
        ArrowSchemaSetFormat(schema, "tsu:");
      } else if (format.starts_with("ts") && format.size() > 4) {
        ArrowSchemaSetFormat(schema, std::string{format.substr(0, 4)});
      }
      return;
    case LogicalTypeId::DECIMAL:
      if (format == "i" || format == "l" || format == "w:16") {
        ArrowSchemaSetFormat(
          schema, absl::StrCat("d:", DecimalType::GetWidth(type), ",",
                               DecimalType::GetScale(type),
                               format == "i"   ? ",32"
                               : format == "l" ? ",64"
                                               : ""));
      }
      return;
    case LogicalTypeId::BLOB:
      if (format == "u" || format == "U") {
        ArrowSchemaSetFormat(schema, format == "u" ? "z" : "Z");
      }
      return;
    case LogicalTypeId::LIST:
      if (schema.n_children == 1) {
        Align(*schema.children[0], ListType::GetChildType(type));
      }
      return;
    case LogicalTypeId::MAP:
      if (schema.n_children == 1 && schema.children[0]->n_children == 2) {
        Align(*schema.children[0]->children[0], MapType::KeyType(type));
        Align(*schema.children[0]->children[1], MapType::ValueType(type));
      }
      return;
    case LogicalTypeId::STRUCT:
      for (idx_t i = 0; i < StructType::GetChildCount(type) &&
                        i < static_cast<idx_t>(schema.n_children);
           ++i) {
        Align(*schema.children[i], StructType::GetChildType(type, i));
      }
      return;
    default:
      return;
  }
}

ClientProperties WriterProperties(ClientContext& context) {
  auto properties = context.GetClientProperties();
  properties.arrow_offset_size = ArrowOffsetSize::REGULAR;
  properties.arrow_use_list_view = false;
  properties.arrow_lossless_conversion = false;
  return properties;
}

ArrowIpcCodec WriterCodec(ClickHouseCompression compression) {
  switch (compression) {
    case ClickHouseCompression::None:
      return ArrowIpcCodec::NONE;
    case ClickHouseCompression::Lz4:
      return ArrowIpcCodec::LZ4_FRAME;
    case ClickHouseCompression::Zstd:
      return ArrowIpcCodec::ZSTD;
  }
  return ArrowIpcCodec::NONE;
}

std::span<const char> Bytes(const ext_arrow::ArrowIpcBytes& bytes) {
  return {reinterpret_cast<const char*>(bytes.data.get()), bytes.size};
}

}  // namespace

ClickHouseConnectionParams ClickHouseConnectionParams::Parse(
  std::string_view connection_string) {
  ClickHouseConnectionParams result;
  result.Apply(connection_string);
  return result;
}

void ClickHouseConnectionParams::Apply(std::string_view connection_string) {
  if (IsUri(connection_string)) {
    *this = {};
    ParseUri(connection_string, *this);
  } else {
    ParseOptions(connection_string, *this);
  }
}

void ClickHouseConnectionParams::Set(std::string_view key,
                                     std::string_view value) {
  const auto name = absl::AsciiStrToLower(key);
  if (name == "host" || name == "hostname") {
    host = value;
  } else if (name == "port") {
    port = ParsePort(value);
  } else if (name == "user" || name == "username") {
    user = value;
  } else if (name == "password" || name == "passwd") {
    password = value;
  } else if (name == "database" || name == "dbname" || name == "db") {
    database = value;
  } else if (name == "secure" || name == "ssl") {
    const auto flag = absl::AsciiStrToLower(value);
    secure = flag == "true" || flag == "1" || flag == "yes" || flag == "on";
  } else if (name == "compression") {
    const auto method = absl::AsciiStrToLower(value);
    if (method == "none") {
      compression = ClickHouseCompression::None;
    } else if (method == "lz4") {
      compression = ClickHouseCompression::Lz4;
    } else if (method == "zstd") {
      compression = ClickHouseCompression::Zstd;
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Unknown ClickHouse compression method \"", value, "\""));
    }
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_INVALID_OPTION_NAME),
      ERR_MSG("Unrecognized ClickHouse connection option \"", key, "\""));
  }
}

ClickHouseExchange::ClickHouseExchange(optional_ptr<ClientContext> context,
                                       const ClickHouseConnectionParams& params,
                                       const ClickHouseRequest& request)
  : _op{request.op},
    _sql{request.sql},
    _url{MakeUrl(context, params, request)},
    _user{params.user},
    _password{params.password},
    _content_type{request.content_type},
    _headers{{{"X-ClickHouse-User", _user},
              {"X-ClickHouse-Key", _password},
              {"Content-Type", _content_type}}},
    _body{request.body.empty() ? std::vector<std::span<const char>>{_sql}
                               : request.body},
    _options{MakeOptions(context)},
    _request{
      .method = irs::http::Method::Post,
      .url = _url,
      .headers = std::span{_headers}.first(_content_type.empty() ? 2 : 3),
      .body = _body},
    _reader{_request, _options} {
  const auto started = std::chrono::steady_clock::now();
  const bool opened = _reader.Open();
  if (context) {
    DUCKDB_LOG(*context, ClickHouseQueryLogType, _sql,
               std::chrono::duration_cast<std::chrono::milliseconds>(
                 std::chrono::steady_clock::now() - started)
                 .count());
  }
  if (!opened) {
    Fail(_reader.Finish());
  }
  if (const auto status = _reader.GetHead().status; status != 200) {
    std::string text(kErrorLimit, '\0');
    text.resize(ReadUpTo(text));
    Fail(ERRCODE_FDW_ERROR,
         text.empty() ? absl::StrCat("HTTP status ", status) : text);
  }
}

size_t ClickHouseExchange::Read(std::span<char> into) {
  const auto read = _reader.Read(into);
  if (read < 0) {
    Fail(_reader.Finish());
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

void ClickHouseExchange::Fail(int code, std::string_view message) {
  THROW_SQL_ERROR(ERR_CODE(code), ERR_MSG("ClickHouse error ", _op, ": ",
                                          Clean(message), "\nSQL: ", _sql));
}

void ClickHouseExchange::Fail(irs::http::Result result) {
  if (result.interrupted) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED),
                    ERR_MSG("canceling statement due to user request"));
  }
  Fail(ERRCODE_CONNECTION_FAILURE, result.error);
}

void ClickHouseExchange::FailWithBody(std::string_view read) {
  std::string text{read};
  const auto size = text.size();
  text.resize(size + kErrorLimit);
  text.resize(size + ReadUpTo(std::span{text}.subspan(size)));
  Fail(ERRCODE_FDW_ERROR, text);
}

void ClickHouseExecute(optional_ptr<ClientContext> context,
                       const ClickHouseConnectionParams& params,
                       ClickHouseRequest request) {
  request.params += "&wait_end_of_query=1";
  ClickHouseExchange exchange{context, params, request};
  std::array<char, 4096> sink;
  while (exchange.Read(sink) != 0) {
  }
}

void ClickHouseCast(ClientContext& context, DataChunk& source,
                    DataChunk& target, idx_t count,
                    std::span<const ClickHouseType* const> sources) {
  for (idx_t i = 0; i < target.ColumnCount(); ++i) {
    ClickHouseConvert(context, i < sources.size() ? sources[i] : nullptr,
                      source.data[i], target.data[i], count);
  }
  target.SetChildCardinality(count);
}

ClickHouseResult::ClickHouseResult(
  ClientContext& context, const ClickHouseConnectionParams& params,
  const ClickHouseRequest& request, const std::vector<LogicalType>* types,
  std::span<const ClickHouseType* const> sources)
  : _context{context},
    _exchange{&context, params, request},
    _sources{sources},
    _state{std::make_unique<ArrowArrayWrapper>(), context} {
  if (Message() != ArrowIpcMessageType::SCHEMA) {
    _exchange.Fail(ERRCODE_PROTOCOL_VIOLATION,
                   "the response has no Arrow schema");
  }
  auto schema = ArrowIpcDecodeSchema(_message.schema);
  _decoder =
    std::make_unique<ArrowIpcDecoder>(schema, BufferAllocator::Get(_context));
  _schema = std::move(schema.schema);
  const auto columns = static_cast<idx_t>(_schema->n_children);
  if (types) {
    if (types->size() > columns) {
      _exchange.Fail(ERRCODE_PROTOCOL_VIOLATION,
                     absl::StrCat("the response has ", columns,
                                  " columns, expected ", types->size()));
    }
    for (idx_t i = 0; i < types->size(); ++i) {
      Align(*_schema->children[i], (*types)[i]);
    }
  }
  ArrowTableFunction::PopulateArrowTableSchema(_context, _arrow,
                                               *_schema.get());
  const auto& wire = _arrow.GetTypes();
  if (!types) {
    _types = wire;
    return;
  }
  _types = *types;
  for (idx_t i = 0; i < _types.size(); ++i) {
    _cast |= wire[i] != _types[i];
  }
  if (_cast) {
    _wire.Initialize(
      _context,
      std::vector<LogicalType>(
        wire.begin(), wire.begin() + static_cast<ptrdiff_t>(_types.size())));
  }
}

ArrowIpcMessageType ClickHouseResult::Message() {
  std::array<char, 2 * sizeof(uint32_t)> prefix;
  const auto read = _exchange.ReadUpTo(prefix);
  if (read == 0) {
    return ArrowIpcMessageType::NONE;
  }
  uint32_t token = 0;
  int32_t size = 0;
  std::memcpy(&token, prefix.data(), sizeof(token));
  std::memcpy(&size, prefix.data() + sizeof(token), sizeof(size));
  if (read != prefix.size() || token != ARROW_IPC_CONTINUATION || size < 0) {
    _exchange.FailWithBody({prefix.data(), read});
  }
  if (size == 0) {
    return ArrowIpcMessageType::NONE;
  }
  const auto fill = [&](std::span<char> into) {
    if (_exchange.ReadUpTo(into) != into.size()) {
      _exchange.Fail(ERRCODE_PROTOCOL_VIOLATION,
                     "the response ends inside an Arrow message");
    }
  };
  _metadata.resize(static_cast<size_t>(size));
  fill(_metadata);
  _message = ArrowIpcMessage::Parse(
    reinterpret_cast<const_data_ptr_t>(_metadata.data()), _metadata.size());
  _body = {};
  if (_message.body_length > 0) {
    const auto length = static_cast<idx_t>(_message.body_length);
    auto buffer = std::make_shared<AllocatedData>(
      BufferAllocator::Get(_context).Allocate(length));
    fill({reinterpret_cast<char*>(buffer->get()), length});
    _body.data = buffer->get();
    _body.size = length;
    _body.owner = std::move(buffer);
  }
  return _message.type;
}

bool ClickHouseResult::NextBatch() {
  auto type = Message();
  for (; type == ArrowIpcMessageType::DICTIONARY_BATCH; type = Message()) {
    _decoder->DecodeDictionary(_message, _body);
  }
  if (type == ArrowIpcMessageType::NONE) {
    _done = true;
    std::array<char, 256> rest;
    if (const auto read = _exchange.ReadUpTo(rest); read != 0) {
      _exchange.FailWithBody({rest.data(), read});
    }
    return false;
  }
  if (type != ArrowIpcMessageType::RECORD_BATCH) {
    _exchange.Fail(ERRCODE_PROTOCOL_VIOLATION,
                   "the response has an unexpected Arrow message");
  }
  auto batch = std::make_shared<ArrowArrayWrapper>();
  _decoder->DecodeBatch(_message, _body, {}, batch->arrow_array);
  _state.chunk = std::move(batch);
  _state.Reset();
  return true;
}

bool ClickHouseResult::Next(DataChunk& out) {
  while (_state.chunk_offset >=
         static_cast<idx_t>(_state.chunk->arrow_array.length)) {
    if (_done || !NextBatch()) {
      return false;
    }
  }
  const auto count = MinValue<idx_t>(
    STANDARD_VECTOR_SIZE,
    static_cast<idx_t>(_state.chunk->arrow_array.length) - _state.chunk_offset);
  if (_cast) {
    _wire.Reset();
    _wire.SetChildCardinality(count);
    ArrowTableFunction::ArrowToDuckDB(_state, _arrow.GetColumns(), _wire);
    ClickHouseCast(_context, _wire, out, count, _sources);
  } else {
    out.SetChildCardinality(count);
    ArrowTableFunction::ArrowToDuckDB(_state, _arrow.GetColumns(), out);
  }
  _state.chunk_offset += count;
  _rows += count;
  return true;
}

ClickHouseArrowWriter::ClickHouseArrowWriter(
  ClientContext& context, std::vector<LogicalType> types,
  const std::vector<Identifier>& names, ClickHouseCompression compression)
  : _serializer{WriterProperties(context), BufferAllocator::Get(context),
                ext_arrow::ArrowIpcCompressionOptions{
                  .type = WriterCodec(compression)}},
    _end{ArrowIpcEncoder::EndOfStream()} {
  auto properties = WriterProperties(context);
  auto schema = ext_arrow::CreateArrowIpcSchema(types, names, properties);
  _serializer.Init(schema.get(), types);
  _serializer.SerializeSchema(schema.get());
  _schema = _serializer.GetHeader();
}

void ClickHouseArrowWriter::Append(DataChunk& chunk) {
  if (!_appender) {
    _appender = _serializer.NewAppender(kBatchRows);
  }
  _appender->Append(chunk, 0, chunk.size(), chunk.size());
  _rows += chunk.size();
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

void ClickHouseArrowWriter::Clear() {
  _batches.clear();
  _rows = 0;
  _size = 0;
}

}  // namespace duckdb
