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
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/on_create_conflict.hpp"
#include "server/execution/dml/row_checks.hpp"
#include "server/execution/index/sink_rows.hpp"
#include "server/function/table_function.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/parser/qualified_name.hpp"

namespace duckdb {

struct TpcOptions {
  QualifiedName TableNamed(std::string_view table) const;

  double sf = 0;
  QualifiedName place;
  std::string suffix;
  uint32_t children = 1;
  std::optional<uint32_t> step;
  bool overwrite = false;
  bool keys = false;
};

class TpcGenerator {
 public:
  virtual ~TpcGenerator() = default;

  virtual bool GenerateNext() = 0;
  virtual double Progress() const = 0;
  virtual bool CanYield() const { return true; }
};

struct TpcTable {
  TpcTable(ClientContext& context, const sdb::catalog::Object& table)
    : rules{context, nullptr, table}, sink{context, table} {}

  void Finish(ClientContext& context) {
    sdb::connector::FinishSearchSink(context, sink);
  }

  sdb::connector::RowRules rules;
  sdb::connector::SearchSinkTable sink;
};

class TpcRows final {
 public:
  TpcRows(ClientContext& context, TpcTable& table)
    : _context{context}, _table{table}, _checker{context, table.rules} {}

  void Append(DataChunk& rows) {
    _checker.Check(rows);
    _rows.Append(_context, _table.sink, rows);
  }
  void Seal() { _rows.Seal(); }
  void Combine() { _rows.Combine(_context, _table.sink); }

 private:
  ClientContext& _context;
  TpcTable& _table;
  sdb::connector::RowChecker _checker;
  sdb::connector::SearchSinkRows _rows;
};

idx_t ThreadsForRowsOf(ClientContext& context,
                       std::span<const std::optional<TpcTable>> tables);

TpcOptions BindTpcOptions(ClientContext& context,
                          const TableFunctionBindInput& input);

std::unique_ptr<CreateTableInfo> NewTpcTable(
  QualifiedName name, std::span<const char* const> columns,
  std::span<const LogicalType> types, OnCreateConflict on_conflict);
void CreateTpcTable(ClientContext& context, std::string_view benchmark,
                    std::unique_ptr<CreateTableInfo> table);
const sdb::catalog::Object& TpcTableNamed(ClientContext& context,
                                          const QualifiedName& name);

}  // namespace duckdb
