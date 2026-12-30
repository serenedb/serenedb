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
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/ipc/metadata.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/wrapper.hpp"
#include "server/formats/arrow/writer/column_data_collection_serializer.hpp"
#include "server/network/http/client.hpp"
#include "server/remote/clickhouse/types.hpp"

namespace sdb::remote {

enum class ClickHouseCompression : uint8_t {
  None,
  Lz4,
  Zstd,
};

struct ClickHouseSettings {
  explicit ClickHouseSettings(const catalog::Options& options);

  std::string url;
  std::string user = "default";
  std::string password;
  ClickHouseCompression compression = ClickHouseCompression::Lz4;
  bool binary_as_blob = false;
};

struct ClickHouseChannel {
  duckdb::ClientContext& context;
  const catalog::Object& server;
  const ClickHouseSettings& settings;
};

struct ClickHouseRequest {
  std::string_view op;
  std::string_view sql;
  std::string params;
  std::vector<std::span<const char>> body;
  std::string_view content_type;
  const catalog::RemoteObject* object = nullptr;
  bool timed = false;
  bool bulk = false;
  bool writes = false;
};

class ClickHouseExchange final {
 public:
  ClickHouseExchange(const ClickHouseChannel& channel,
                     const ClickHouseRequest& request);

  ClickHouseExchange(const ClickHouseExchange&) = delete;
  ClickHouseExchange& operator=(const ClickHouseExchange&) = delete;

  size_t Read(std::span<char> into);
  size_t ReadUpTo(std::span<char> into);
  uint64_t RowsWritten() const;

  [[noreturn]] void ThrowBroken(std::string_view reason) const;
  [[noreturn]] void ThrowChanged(uint32_t column) const {
    ThrowColumnChanged(*_object, column);
  }
  [[noreturn]] void ThrowFrom(std::string_view read);

 private:
  std::string Rest(std::string_view read);
  void Cancel() const;
  [[noreturn]] void ThrowRemote(std::string_view message) const;
  [[noreturn]] void ThrowUnanswered();

  ClickHouseChannel _channel;
  const catalog::RemoteObject* _object;
  std::string_view _op;
  std::string _sql;
  std::string _id;
  std::string _url;
  std::string _content_type;
  std::array<irs::http::Header, 3> _headers;
  std::vector<std::span<const char>> _body;
  irs::http::Options _options;
  irs::http::Request _request;
  irs::http::BodyReader _reader;
};

uint64_t ClickHouseExecute(const ClickHouseChannel& channel,
                           ClickHouseRequest request);

class ClickHouseResult final {
 public:
  ClickHouseResult(const ClickHouseChannel& channel,
                   const ClickHouseRequest& request,
                   std::span<const duckdb::LogicalType> types,
                   std::span<const ClickHouseType* const> sources);

  const std::vector<duckdb::LogicalType>& Types() const noexcept {
    return _types;
  }
  bool Next(duckdb::DataChunk& out);

 private:
  duckdb::ArrowIpcMessageType ReadMessage();
  void ReadExactly(std::span<char> into);
  bool NextBatch();

  duckdb::ClientContext& _context;
  ClickHouseExchange _exchange;
  std::vector<const ClickHouseType*> _sources;
  std::string _metadata;
  duckdb::ArrowIpcMessage _message;
  duckdb::ArrowIpcBody _body;
  std::unique_ptr<duckdb::ArrowIpcDecoder> _decoder;
  duckdb::ArrowSchemaWrapper _schema;
  duckdb::ArrowTableSchema _arrow;
  std::vector<duckdb::LogicalType> _types;
  duckdb::ArrowScanLocalState _state;
  duckdb::DataChunk _wire;
  bool _cast = false;
  bool _done = false;
};

template<typename OnChunk>
void ReadClickHouse(const ClickHouseChannel& channel, std::string_view op,
                    std::string_view sql, OnChunk&& on_chunk,
                    const catalog::RemoteObject* object = nullptr) {
  ClickHouseResult result{
    channel, {.op = op, .sql = sql, .object = object}, {}, {}};
  duckdb::DataChunk chunk;
  chunk.Initialize(channel.context, result.Types());
  while (result.Next(chunk)) {
    chunk.Flatten();
    on_chunk(chunk);
    chunk.Reset();
  }
}

class ClickHouseArrowWriter final {
 public:
  ClickHouseArrowWriter(duckdb::ClientContext& context,
                        std::vector<duckdb::LogicalType> types,
                        const std::vector<duckdb::Identifier>& names,
                        ClickHouseCompression compression);

  void Append(duckdb::DataChunk& chunk);
  bool Empty() const noexcept { return _batches.empty() && !_appender; }
  uint64_t Size() const noexcept { return _size; }
  std::vector<std::span<const char>> Body();
  void Clear() noexcept;

 private:
  void Seal();

  duckdb::ext_arrow::ColumnDataCollectionSerializer _serializer;
  duckdb::ext_arrow::ArrowIpcBytes _schema;
  std::string _end;
  std::unique_ptr<duckdb::ArrowAppender> _appender;
  irs::TrackedVector<duckdb::ext_arrow::ArrowIpcBytes> _batches;
  uint64_t _size = 0;
};

}  // namespace sdb::remote
