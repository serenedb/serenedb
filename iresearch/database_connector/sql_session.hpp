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
#include <iresearch/parser/sql_statement.hpp>
#include <iresearch/planner/table_filter.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/source.h"

namespace sdb::remote {

struct SqlOwn : catalog::RemoteOwn {
  std::vector<std::string> selects;
  std::string row_id_select;
  bool plain = false;
};

bool AppendColumnFilter(const SqlDialect& dialect, std::string& out,
                        const catalog::RemoteObject& object,
                        duckdb::column_t column,
                        const duckdb::TableFilter& filter);

class SqlCursor {
 public:
  virtual ~SqlCursor() = default;

  virtual void Start(std::string_view sql) = 0;
  virtual bool Next(duckdb::DataChunk& out) = 0;
};

class SqlSession : public catalog::RemoteSession {
 public:
  explicit SqlSession(const SqlDialect& dialect) noexcept
    : _dialect{dialect} {}

  std::vector<std::unique_ptr<catalog::RemoteRows>> Read(
    catalog::RemoteCall& call, const catalog::RemoteObject& object,
    const catalog::ReadRequest& request) final;

  virtual std::unique_ptr<SqlCursor> Open(
    duckdb::ClientContext& context, const catalog::RemoteObject& object,
    std::span<const duckdb::column_t> columns, bool first) = 0;

 protected:
  virtual std::vector<std::string> Split(catalog::RemoteCall& call,
                                         const catalog::RemoteObject& object,
                                         uint32_t readers) = 0;

  const SqlDialect& Dialect() const noexcept { return _dialect; }

 private:
  const SqlDialect& _dialect;
};

}  // namespace sdb::remote
