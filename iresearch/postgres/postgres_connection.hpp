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
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/database_connector/connection_pool.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/pg/client.hpp>
#include <iresearch/pg/conninfo.hpp>
#include <iresearch/pg/serialize.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/object.h"

namespace sdb::remote {

class PostgresConnection final {
 public:
  PostgresConnection(const catalog::Object& server,
                     const irs::pg::ConnInfo& info, const std::string& token);

  irs::pg::Connection& Wire() noexcept { return _wire; }
  bool IsOpen() const noexcept { return _wire.IsOpen(); }
  bool Reset() noexcept;

  irs::pg::Result Run(duckdb::ClientContext& context,
                      const catalog::Object& server, std::string_view sql);
  irs::pg::Result Run(duckdb::ClientContext& context,
                      const catalog::Object& server, std::string_view sql,
                      const irs::pg::Parameters& parameters,
                      int16_t result_format);
  irs::pg::Result Describe(duckdb::ClientContext& context,
                           const catalog::Object& server,
                           std::string_view sql);
  void CopyOut(duckdb::ClientContext& context, const catalog::Object& server,
               std::string_view sql);
  void CopyIn(duckdb::ClientContext& context, const catalog::Object& server,
              std::string_view sql);
  [[noreturn]] void Throw(duckdb::ClientContext& context,
                          const catalog::Object& server,
                          std::string_view sql) const;

 private:
  template<typename Statement>
  void Do(duckdb::ClientContext& context, const catalog::Object& server,
          std::string_view sql, Statement&& statement);

  irs::pg::Connection _wire;
};

using PostgresPool = ConnectionPool<PostgresConnection>;

class PostgresParameters final {
 public:
  PostgresParameters(duckdb::ClientContext& context,
                     std::span<const uint32_t> types,
                     std::span<const duckdb::Value> values);
  PostgresParameters(duckdb::ClientContext& context, duckdb::DataChunk& keys,
                     bool row_ids);
  PostgresParameters(const PostgresParameters&) = delete;
  PostgresParameters& operator=(const PostgresParameters&) = delete;

  irs::pg::Parameters Bind() const noexcept {
    return {.types = _types, .values = _values, .formats = _formats};
  }

 private:
  void Serialize(duckdb::ClientContext& context, duckdb::DataChunk& row,
                 std::span<const irs::pg::VarFormat> formats,
                 std::span<const irs::pg::RemoteType> remote);

  std::string _data;
  std::vector<uint32_t> _types;
  std::vector<std::string_view> _values;
  std::vector<int16_t> _formats;
};

}  // namespace sdb::remote
