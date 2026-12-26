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
#include <iresearch/database_connector/sql_session.hpp>
#include <iresearch/pg/client.hpp>
#include <iresearch/pg/serialize.hpp>
#include <memory>
#include <span>

#include "catalog/source.hpp"
#include "iresearch/postgres/postgres_transaction.hpp"

namespace sdb::remote {

std::unique_ptr<SqlCursor> ReadInTransaction(PostgresTransaction& transaction,
                                             const SqlRead& read);
std::unique_ptr<SqlCursor> ReadApart(PostgresPool::Lease connection, bool text,
                                     const SqlRead& read);
std::unique_ptr<catalog::RemoteRows> FetchedRows(
  duckdb::ClientContext& context, const catalog::RemoteObject& object,
  std::span<const uint32_t> columns, size_t keys, irs::pg::Result result);

}  // namespace sdb::remote
