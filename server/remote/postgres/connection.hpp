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
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/object.hpp"
#include "server/formats/values/serialize.hpp"
#include "server/network/pg/client.hpp"
#include "server/network/pg/conninfo.hpp"
#include "server/remote/connection_pool.hpp"
#include "server/remote/source.hpp"

namespace sdb::remote {

class PostgresConnection final {
 public:
  PostgresConnection(duckdb::ClientContext& context,
                     const catalog::Object& server,
                     const irs::pg::ConnInfo& info, std::string_view token);

  irs::pg::Connection& Wire() noexcept { return _wire; }
  duckdb::ClientContext& Context() const noexcept { return *_context; }
  const catalog::Object& Server() const noexcept { return *_server; }
  bool IsOpen() const noexcept { return _wire.IsOpen(); }
  bool Alive() { return _wire.Alive(); }

  void Enter(duckdb::ClientContext& context,
             const catalog::Object& server) noexcept;
  void Before(std::string sql) { _before = std::move(sql); }
  bool Reset() noexcept;

  irs::pg::Result Run(std::string_view sql);
  irs::pg::Result Run(std::string_view sql,
                      const irs::pg::Parameters& parameters, bool binary);
  std::vector<irs::pg::Result> RunAll(std::string_view sql);
  irs::pg::Result Describe(std::string_view sql);
  irs::pg::Result CopyOut(std::string_view sql, std::string_view select);
  irs::pg::Result CopyIn(std::string_view sql, std::string_view select);
  uint64_t EndCopyIn(std::string_view sql);
  catalog::CommitResult Commit(bool wrote);
  [[noreturn]] void Throw(std::string_view sql) const;

 private:
  template<typename Statement>
  void Do(std::string_view sql, Statement&& statement);
  template<typename Statement>
  irs::pg::Result DoAlone(std::string_view sql, Statement&& statement);

  irs::pg::Connection _wire;
  duckdb::ClientContext* _context;
  const catalog::Object* _server;
  std::string _before;
  bool _copies_out = false;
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
