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

#include <absl/functional/function_ref.h>

#include <iresearch/database_connector/sql_session.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/source.h"
#include "iresearch/clickhouse/clickhouse_connection.hpp"
#include "iresearch/clickhouse/clickhouse_dialect.hpp"

namespace sdb::remote {

class ClickHouseSession final : public SqlSession {
 public:
  explicit ClickHouseSession(
    std::shared_ptr<const ClickHouseSettings> settings) noexcept
    : SqlSession{kClickHouseDialect}, _settings{std::move(settings)} {}

  void List(catalog::RemoteCall& call, const catalog::RemotePath& parent,
            absl::FunctionRef<void(catalog::RemoteObject)> found) final;
  std::shared_ptr<catalog::RemoteObject> Describe(
    catalog::RemoteCall& call, catalog::NameSet set,
    const catalog::RemotePath& path, const duckdb::BoundAtClause* at) final;
  std::shared_ptr<catalog::RemoteObject> Planned(
    catalog::RemoteCall& call, const duckdb::SQLStatement& create,
    const catalog::RemotePath& target) final;
  std::unique_ptr<catalog::RemoteRows> Fetch(
    catalog::RemoteCall& call, const catalog::RemoteObject& object,
    std::span<const uint32_t> key, duckdb::DataChunk& values,
    std::span<const uint32_t> columns) final;
  std::unique_ptr<catalog::RemoteSink> Write(
    catalog::RemoteCall& call, const catalog::RemoteObject& object,
    const catalog::WriteRequest& request) final;
  void Change(catalog::RemoteCall& call, const duckdb::SQLStatement& statement,
              const catalog::RemotePath& target) final;
  std::shared_ptr<catalog::RemoteObject> DescribeQuery(
    catalog::RemoteCall& call, const std::string& text,
    bool in_transaction) final;

  catalog::CommitResult Commit(catalog::RemoteCall&) final {
    return catalog::CommitResult::Done;
  }
  void Rollback() noexcept final {}

  std::unique_ptr<SqlCursor> Open(const SqlRead& read, bool first) final;

 private:
  SqlParts Split(catalog::RemoteCall& call,
                 const catalog::RemoteObject& object, uint32_t readers) final;

  ClickHouseChannel Channel(duckdb::ClientContext& context) const {
    return {context, *State().server, _settings};
  }

  void AddRelations(duckdb::ClientContext& context, std::string_view database,
                    std::string_view name,
                    absl::FunctionRef<void(catalog::RemoteObject)> found);

  const std::shared_ptr<const ClickHouseSettings> _settings;
};

}  // namespace sdb::remote
