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
#include <iresearch/pg/client.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/source.h"
#include "iresearch/postgres/postgres_dialect.hpp"
#include "iresearch/postgres/postgres_source.hpp"
#include "iresearch/postgres/postgres_transaction.hpp"
#include "iresearch/postgres/postgres_types.hpp"

namespace sdb::remote {

class PostgresSession final : public SqlSession {
 public:
  PostgresSession(PostgresSource& source, bool read_only) noexcept
    : SqlSession{kPostgresDialect},
      _source{source},
      _transaction{source, State(), read_only} {}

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
  catalog::FetchCost Fetches(catalog::RemoteCall& call,
                             const catalog::RemoteObject& object) final;
  std::unique_ptr<catalog::RemoteSink> Write(
    catalog::RemoteCall& call, const catalog::RemoteObject& object,
    const catalog::WriteRequest& request) final;
  void Change(catalog::RemoteCall& call, const duckdb::SQLStatement& statement,
              const catalog::RemotePath& target) final;
  std::shared_ptr<catalog::RemoteObject> DescribeQuery(
    catalog::RemoteCall& call, const std::string& text,
    bool in_transaction) final;
  catalog::CommitResult Commit(catalog::RemoteCall& call) final;
  void Rollback() noexcept final;

  std::unique_ptr<SqlCursor> Open(const SqlRead& read, bool first) final;

 protected:
  SqlParts Split(catalog::RemoteCall& call, const catalog::RemoteObject& object,
                 uint32_t readers) final;

 private:
  std::vector<irs::pg::Result> Ask(catalog::RemoteCall& call,
                                   std::string_view sql);
  bool Shows(std::string_view schema) const;
  duckdb::LogicalType TypeOf(catalog::RemoteCall& call,
                             const PostgresTypeRow& row, PostgresType& type,
                             uint64_t& version);

  void AddEnums(const irs::pg::Result& rows, std::string_view schema,
                absl::FunctionRef<void(catalog::RemoteObject)> found) const;
  void AddComposites(catalog::RemoteCall& call, const irs::pg::Result& rows,
                     std::string_view schema,
                     absl::FunctionRef<void(catalog::RemoteObject)> found);
  void AddRelations(catalog::RemoteCall& call, const irs::pg::Result& columns,
                    const irs::pg::Result& keys, std::string_view schema,
                    absl::FunctionRef<void(catalog::RemoteObject)> found);

  PostgresSource& _source;
  PostgresTransaction _transaction;
};

}  // namespace sdb::remote
