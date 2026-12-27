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
#include <iresearch/database_connector/sql_dialect.hpp>
#include <iresearch/planner/table_filter.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/source.hpp"

namespace sdb::remote {

struct SqlColumn {
  std::string name;
  std::string select;
  bool nested = false;
};

struct SqlVirtualColumn {
  duckdb::column_t column;
  std::string_view select;
  const SqlDialect* filters = nullptr;
  std::optional<uint32_t> reads = {};
};

struct SqlOwn : catalog::RemoteOwn {
  std::vector<SqlColumn> columns;
  std::span<const SqlVirtualColumn> virtual_columns;
  std::string from;
};

struct SqlParts {
  std::vector<std::string> conditions;
  std::string snapshot;
};

bool AppendOrder(const SqlDialect& dialect, std::string& out,
                 const catalog::RemoteObject& object,
                 const catalog::RemoteOrder& order);
std::string OrderText(const SqlDialect& dialect,
                      const catalog::RemoteObject& object,
                      std::span<const catalog::RemoteOrder> order);
std::string LimitText(std::optional<uint64_t> limit, uint64_t offset);
std::string_view SelectOf(const catalog::RemoteObject& object, uint32_t column);
[[noreturn]] void ThrowColumnChanged(const catalog::RemoteObject& object,
                                     uint32_t column);
std::string FromText(const SqlOwn& own, std::span<const uint32_t> columns,
                     std::string_view rest);
bool AppendColumnFilter(const SqlDialect& dialect, std::string& out,
                        const catalog::RemoteObject& object,
                        duckdb::column_t column,
                        const duckdb::Expression& filter);
void SetQueryColumns(const SqlDialect& dialect,
                     const catalog::RemoteObject& query,
                     std::span<const std::string_view> casts, SqlOwn& own);

class SqlCursor {
 public:
  virtual ~SqlCursor() = default;

  virtual void Start(std::string_view sql) = 0;
  virtual bool Next(duckdb::DataChunk& out) = 0;
};

struct SqlRead {
  duckdb::ClientContext& context;
  const catalog::RemoteObject& object;
  std::vector<duckdb::column_t> columns;
  const catalog::RemoteQuery* query = nullptr;
  std::string snapshot;
};

std::vector<duckdb::LogicalType> TypesOf(const SqlRead& read);
void SetRowCount(const SqlRead& read, uint64_t rows, duckdb::DataChunk& out);

class SqlSession : public catalog::RemoteSession {
 public:
  explicit SqlSession(const SqlDialect& dialect) noexcept : _dialect{dialect} {}

  catalog::RemoteObject Planned(catalog::RemoteCall& call,
                                const duckdb::SQLStatement& create,
                                const catalog::RemotePath& target) final;
  std::vector<std::unique_ptr<catalog::RemoteRows>> Read(
    catalog::RemoteCall& call, const catalog::RemoteObject& object,
    const catalog::ReadRequest& request) final;

  virtual std::unique_ptr<SqlCursor> Open(const SqlRead& read, bool first) = 0;

 private:
  virtual SqlParts Split(catalog::RemoteCall& call,
                         const catalog::RemoteObject& object,
                         uint32_t readers) = 0;

  const SqlDialect& _dialect;
};

}  // namespace sdb::remote
