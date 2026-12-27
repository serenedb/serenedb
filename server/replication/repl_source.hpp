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
#include <functional>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/definition.hpp"
#include "catalog/oid.hpp"
#include "catalog/progress.hpp"
#include "replication/pgoutput.hpp"
#include "server/utils/message_buffer.hpp"

namespace sdb::replication {

class ReplStream;

struct RelColumn {
  std::string name;
  duckdb::LogicalType type = duckdb::LogicalType::VARCHAR;
  bool is_key = false;
  bool padded = false;
};

struct RelInfo {
  bool mapped = false;
  bool ready = false;
  bool triggers = false;
  bool described = true;
  bool created = false;
  catalog::Oid owner = 0;
  uint64_t sync_lsn = 0;
  const catalog::TableProgress* copy = nullptr;
  catalog::PublishedTable name;
  std::vector<RelColumn> columns;
  std::vector<std::string> missing_columns;
  std::vector<std::string> generated_columns;
  std::vector<std::vector<size_t>> unique_keys;
};

struct RowShape {
  char op = 0;
  bool full = false;
  std::vector<size_t> keys;
  std::vector<size_t> cols;
  std::vector<PgColumn> cells;
  std::vector<PgColumn> old_cells;

  bool SameAs(const RowShape& other) const noexcept {
    return op == other.op && full == other.full && keys == other.keys &&
           cols == other.cols;
  }
};

struct ReplBatch {
  ReplStream* stream = nullptr;
  uint32_t relid = 0;
  const RelInfo* rel = nullptr;
  RowShape shape;
  RowShape row;
  uint64_t rows = 0;
  irs::containers::FlatHashSet<std::string_view> touched;
  message::Buffer touched_keys{4 << 10, 1 << 20};
  std::string old_key;
  std::string new_key;
  std::function<bool(const PgOutputMessage&)> pass_through;
  duckdb::ColumnDataCollection* retained = nullptr;

  void ResetTouched() noexcept {
    touched.clear();
    touched_keys.Clear();
  }
};

std::optional<uint32_t> RowRelId(const PgOutputMessage& msg);

bool ShapeRow(const PgOutputMessage& msg, const RelInfo& rel, RowShape& shape);

std::unique_ptr<duckdb::SQLStatement> BuildReplStatement(
  char op, const catalog::PublishedTable& table,
  std::span<const std::string> key_names,
  std::span<const std::string> col_names, bool full);

std::unique_ptr<duckdb::SQLStatement> BuildUniqueConflictProbe(
  const ReplBatch& batch, duckdb::ColumnDataCollection& rows);

std::unique_ptr<duckdb::SQLStatement> BuildTruncate(
  std::span<const catalog::PublishedTable> tables,
  const TruncateMessage& message);

std::unique_ptr<duckdb::SQLStatement> BuildCopyFromStdin(
  const catalog::PublishedTable& table, std::span<const std::string> columns,
  bool binary);

void RegisterReplicationSourceFunction(duckdb::BuiltinFunctions& loader);

}  // namespace sdb::replication
