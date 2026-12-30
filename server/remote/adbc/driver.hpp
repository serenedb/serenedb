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

#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/system/driver_loader.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/definition.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/wrapper.hpp"
#include "server/remote/adbc/adbc.h"
#include "server/remote/connection_pool.hpp"

namespace sdb::remote {

struct AdbcOption {
  std::string key;
  std::string value;
};

struct AdbcSettings {
  explicit AdbcSettings(const catalog::Options& options);

  std::string driver;
  std::string entrypoint;
  std::string schema;
  std::vector<AdbcOption> options;
  PoolLimits limits;
};

std::string AdbcEntrypoint(std::string_view library_path);

const irs::DriverLibrary& LoadAdbcDriver(duckdb::ClientContext& context,
                                         std::string_view driver,
                                         std::string_view entrypoint);

void AdbcCheck(AdbcStatusCode status, AdbcError& error, std::string_view action,
               std::string_view object = {});

class AdbcLink final {
 public:
  AdbcLink(const irs::DriverLibrary& library, const AdbcSettings& settings);
  ~AdbcLink();
  AdbcLink(const AdbcLink&) = delete;
  AdbcLink& operator=(const AdbcLink&) = delete;

  AdbcDriver& Driver() noexcept { return _driver; }
  AdbcConnection& Connection() noexcept { return _connection; }
  bool Alive() const noexcept { return true; }
  bool Reset() const noexcept { return true; }

  std::string Option(const char* key);

 private:
  void Release() noexcept;

  AdbcDriver _driver{};
  AdbcDatabase _database{};
  AdbcConnection _connection{};
};

using AdbcPool = ConnectionPool<AdbcLink>;

class AdbcQuery final {
 public:
  explicit AdbcQuery(AdbcLink& link);
  ~AdbcQuery();
  AdbcQuery(const AdbcQuery&) = delete;
  AdbcQuery& operator=(const AdbcQuery&) = delete;

  void SetSql(const std::string& sql);
  void SetOption(const char* key, const std::string& value);
  void Bind(ArrowArray& batch, ArrowSchema& schema);
  bool Describe(ArrowSchema& schema);
  int64_t Execute(ArrowArrayStream* stream);

 private:
  AdbcLink& _link;
  AdbcStatement _statement{};
};

class AdbcResult final {
 public:
  AdbcResult(duckdb::ClientContext& context, AdbcPool::Lease link,
             const std::string& sql,
             std::span<const duckdb::LogicalType> types);

  const std::vector<duckdb::LogicalType>& Types() const noexcept {
    return _types;
  }
  const ArrowSchema& Schema() const noexcept { return _schema.arrow_schema; }
  bool Next(duckdb::DataChunk& out);

 private:
  duckdb::ClientContext& _context;
  AdbcPool::Lease _link;
  AdbcQuery _query;
  duckdb::ArrowArrayStreamWrapper _stream;
  duckdb::ArrowSchemaWrapper _schema;
  duckdb::ArrowTableSchema _arrow;
  std::vector<duckdb::LogicalType> _types;
  duckdb::ArrowScanLocalState _state;
  duckdb::DataChunk _wire;
  bool _cast = false;
  bool _done = false;
};

}  // namespace sdb::remote
