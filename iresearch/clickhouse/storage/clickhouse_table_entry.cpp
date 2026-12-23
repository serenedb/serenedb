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

#include "iresearch/clickhouse/storage/clickhouse_table_entry.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/clickhouse/clickhouse_scanner.hpp"
#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/table_storage_info.hpp"

namespace duckdb {
namespace {

bool IsRowIdType(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
      return true;
    default:
      return false;
  }
}

}  // namespace

ClickHouseTableEntry::ClickHouseTableEntry(Catalog& catalog,
                                           SchemaCatalogEntry& schema,
                                           CreateTableInfo& info,
                                           ClickHouseColumns columns)
  : TableCatalogEntry{catalog, schema, info},
    _database{schema.name.GetIdentifierName()},
    _columns{std::move(info.columns)},
    _clickhouse{std::move(columns)} {}

const ClickHouseConnectionParams& ClickHouseTableEntry::Params() const {
  return catalog.Cast<ClickHouseCatalog>().params;
}

std::unique_ptr<BaseStatistics> ClickHouseTableEntry::GetStatistics(
  ClientContext&, column_t) {
  return nullptr;
}

std::string ClickHouseTableEntry::QualifiedName() const {
  return absl::StrCat(ClickHouseQuoteIdentifier(Database()), ".",
                      ClickHouseQuoteIdentifier(Table()));
}

std::string ClickHouseTableEntry::RowIdColumn() const {
  for (const auto& constraint : GetConstraints()) {
    if (constraint->type != ConstraintType::UNIQUE) {
      continue;
    }
    const auto& unique = constraint->Cast<UniqueConstraint>();
    if (!unique.IsPrimaryKey()) {
      continue;
    }
    std::string column;
    if (unique.HasIndex()) {
      column = _columns.GetColumn(unique.GetIndex()).Name().GetIdentifierName();
    } else if (unique.GetColumnNames().size() == 1) {
      column = unique.GetColumnNames()[0].GetIdentifierName();
    }
    if (!column.empty() &&
        IsRowIdType(_columns.GetColumn(Identifier{column}).Type())) {
      return column;
    }
    return {};
  }
  return {};
}

TableFunction ClickHouseTableEntry::GetScanFunction(
  ClientContext& context, std::unique_ptr<FunctionData>& bind_data) {
  auto bind = std::make_unique<ClickHouseBindData>();
  bind->params = Params();
  bind->database = Database();
  bind->table = Table();
  bind->columns = _clickhouse;
  bind->rowid_column = RowIdColumn();
  bind->table_entry = this;
  {
    absl::MutexLock lock{&_mutex};
    if (!_counted) {
      _counted = true;
      _stats = ClickHouseStats(context, Params(), Database(), Table());
    }
    bind->cardinality = _stats.rows;
    bind->primary_key = _stats.primary_key;
    bind->merge_tree = _stats.merge_tree;
  }
  bind_data = std::move(bind);
  auto function = ClickHouseScanFunction(true);
  Value pushdown;
  if (context.TryGetCurrentSetting("ch_experimental_filter_pushdown",
                                   pushdown)) {
    function.filter_pushdown = BooleanValue::Get(pushdown);
  }
  return function;
}

TableStorageInfo ClickHouseTableEntry::GetStorageInfo(ClientContext&) {
  TableStorageInfo result;
  result.cardinality = 0;
  for (const auto& constraint : GetConstraints()) {
    if (constraint->type != ConstraintType::UNIQUE) {
      continue;
    }
    const auto& unique = constraint->Cast<UniqueConstraint>();
    IndexInfo info;
    info.is_unique = true;
    info.is_primary = unique.IsPrimaryKey();
    info.is_foreign = false;
    if (unique.HasIndex()) {
      info.column_set.insert(unique.GetIndex().index);
    } else {
      for (const auto& column : unique.GetColumnNames()) {
        info.column_set.insert(_columns.GetColumn(column).Logical().index);
      }
    }
    result.index_info.push_back(std::move(info));
  }
  return result;
}

void ClickHouseTableEntry::CheckRows(ClientContext& context,
                                     std::string_view key, std::string_view ids,
                                     idx_t distinct,
                                     std::span<const PhysicalIndex> written,
                                     std::string_view op) const {
  std::string sql = "SELECT count()";
  for (const auto column : written) {
    absl::StrAppend(&sql, ", any(", _clickhouse.TypeDiffers(column.index), ")");
  }
  absl::StrAppend(&sql, " FROM ", QualifiedName(), " WHERE ",
                  ClickHouseQuoteIdentifier(key), " IN (", ids, ")");
  ClickHouseResult result{
    context,
    Params(),
    {.op = "verifying row identity", .sql = sql, .cached_columns = true}};
  DataChunk chunk;
  chunk.Initialize(context, result.Types());
  uint64_t rows = 0;
  while (result.Next(chunk)) {
    chunk.Flatten();
    rows = FlatVector::GetData<uint64_t>(chunk.data[0])[0];
    for (idx_t i = 0; i < written.size(); ++i) {
      if (FlatVector::GetData<uint8_t>(chunk.data[i + 1])[0] != 0) {
        ThrowClickHouseTypeChanged(context, _clickhouse.names[written[i].index],
                                   Table());
      }
    }
    chunk.Reset();
  }
  if (rows > distinct) {
    throw InvalidInputException(
      "Refusing to %s ClickHouse table \"%s\": the key \"%s\" used as the row "
      "identifier is not unique (a MergeTree ORDER BY key is a sorting "
      "prefix, not a uniqueness constraint), so this statement could %s "
      "row(s) sharing a key value that it did not match. Use a table whose "
      "key is unique.",
      std::string{op}, Table(), std::string{key}, std::string{op});
  }
}

}  // namespace duckdb
