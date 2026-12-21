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

#pragma once

#include <array>
#include <cstdint>
#include <iresearch/arrow/writer/column_data_collection_serializer.hpp>
#include <iresearch/clickhouse/clickhouse_types.hpp>
#include <iresearch/common/arrow/arrow_appender.hpp>
#include <iresearch/common/arrow/arrow_wrapper.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/formats/arrow_ipc.hpp>
#include <iresearch/function/table/arrow.hpp>
#include <iresearch/http/client.hpp>
#include <iresearch/main/client_context.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace duckdb {

enum class ClickHouseCompression : uint8_t {
  None,
  Lz4,
  Zstd,
};

struct ClickHouseConnectionParams {
  std::string host;
  uint16_t port = 0;
  std::string user = "default";
  std::string password;
  std::string database = "default";
  bool secure = false;
  ClickHouseCompression compression = ClickHouseCompression::Lz4;

  static ClickHouseConnectionParams Parse(std::string_view connection_string);

  void Apply(std::string_view connection_string);
  void Set(std::string_view key, std::string_view value);
  uint16_t Port() const noexcept {
    return port != 0 ? port : secure ? 8443 : 8123;
  }
};

struct ClickHouseRequest {
  std::string_view op;
  std::string_view sql;
  std::string params;
  std::vector<std::span<const char>> body;
  std::string_view content_type;
  bool timed = false;
  bool bulk = false;
};

class ClickHouseExchange {
 public:
  ClickHouseExchange(optional_ptr<ClientContext> context,
                     const ClickHouseConnectionParams& params,
                     const ClickHouseRequest& request);

  ClickHouseExchange(const ClickHouseExchange&) = delete;
  ClickHouseExchange& operator=(const ClickHouseExchange&) = delete;

  size_t Read(std::span<char> into);
  size_t ReadUpTo(std::span<char> into);
  [[noreturn]] void Fail(int code, std::string_view message);
  [[noreturn]] void FailWithBody(std::string_view read);

 private:
  [[noreturn]] void Fail(irs::http::Result result);

  std::string _op;
  std::string _sql;
  std::string _url;
  std::string _user;
  std::string _password;
  std::string _content_type;
  std::array<irs::http::Header, 3> _headers;
  std::vector<std::span<const char>> _body;
  irs::http::Options _options;
  irs::http::Request _request;
  irs::http::BodyReader _reader;
};

void ClickHouseExecute(optional_ptr<ClientContext> context,
                       const ClickHouseConnectionParams& params,
                       ClickHouseRequest request);

void ClickHouseCast(ClientContext& context, DataChunk& source,
                    DataChunk& target, idx_t count,
                    std::span<const ClickHouseType* const> sources = {});

class ClickHouseResult {
 public:
  ClickHouseResult(ClientContext& context,
                   const ClickHouseConnectionParams& params,
                   const ClickHouseRequest& request,
                   const std::vector<LogicalType>* types = nullptr,
                   std::span<const ClickHouseType* const> sources = {});

  const std::vector<LogicalType>& Types() const noexcept { return _types; }
  bool Next(DataChunk& out);
  idx_t Rows() const noexcept { return _rows; }

 private:
  ArrowIpcMessageType Message();
  bool NextBatch();

  ClientContext& _context;
  ClickHouseExchange _exchange;
  std::span<const ClickHouseType* const> _sources;
  std::string _metadata;
  ArrowIpcMessage _message;
  ArrowIpcBody _body;
  std::unique_ptr<ArrowIpcDecoder> _decoder;
  ArrowSchemaWrapper _schema;
  ArrowTableSchema _arrow;
  std::vector<LogicalType> _types;
  ArrowScanLocalState _state;
  DataChunk _wire;
  bool _cast = false;
  bool _done = false;
  idx_t _rows = 0;
};

template<typename OnChunk>
void ReadClickHouse(ClientContext& context,
                    const ClickHouseConnectionParams& params,
                    std::string_view op, std::string_view sql,
                    OnChunk&& on_chunk) {
  ClickHouseResult result{context, params, {.op = op, .sql = sql}};
  DataChunk chunk;
  chunk.Initialize(context, result.Types());
  while (result.Next(chunk)) {
    chunk.Flatten();
    on_chunk(chunk);
    chunk.Reset();
  }
}

class ClickHouseArrowWriter {
 public:
  ClickHouseArrowWriter(ClientContext& context, std::vector<LogicalType> types,
                        const std::vector<Identifier>& names,
                        ClickHouseCompression compression);

  void Append(DataChunk& chunk);
  idx_t Rows() const noexcept { return _rows; }
  idx_t Size() const noexcept { return _size; }
  std::vector<std::span<const char>> Body();
  void Clear();

 private:
  void Seal();

  ext_arrow::ColumnDataCollectionSerializer _serializer;
  ext_arrow::ArrowIpcBytes _schema;
  std::string _end;
  std::unique_ptr<ArrowAppender> _appender;
  std::vector<ext_arrow::ArrowIpcBytes> _batches;
  idx_t _rows = 0;
  idx_t _size = 0;
};

}  // namespace duckdb
