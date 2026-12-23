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

#include "connector/duckdb_physical_shared_copy.h"

#include <absl/algorithm/container.h>

#include <iresearch/common/fault_points.hpp>
#include <iresearch/execution/operator/scan/physical_table_scan.hpp>
#include <iresearch/formats/column/column_writer.hpp>
#include <iresearch/main/builtins.hpp>
#include <iresearch/main/client_config.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/optimizer/optimizer.hpp>
#include <iresearch/optimizer/optimizer_pass.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <memory>
#include <utility>
#include <vector>

#include "catalog/sort_keys.h"
#include "catalog/transaction.h"
#include "connector/column_id.h"
#include "connector/scan/scan_bind.h"
#include "pg/connection_context.h"
#include "pg/progress_registry.h"
#include "search/store.h"
#include "search/writes.h"

namespace sdb::connector {
namespace {

duckdb::optional_ptr<duckdb::LogicalCreateTable> CreateTableAs(
  duckdb::LogicalOperator& plan) {
  for (auto* op = &plan; !op->children.empty(); op = op->children[0].get()) {
    switch (op->type) {
      case duckdb::LogicalOperatorType::LOGICAL_CREATE_TABLE:
        return &op->Cast<duckdb::LogicalCreateTable>();
      case duckdb::LogicalOperatorType::LOGICAL_EXPLAIN:
      case duckdb::LogicalOperatorType::LOGICAL_PREPARE:
      case duckdb::LogicalOperatorType::LOGICAL_EXECUTE:
        break;
      default:
        return nullptr;
    }
  }
  return nullptr;
}

const ScanBindData* WholeTableScan(const duckdb::LogicalGet& get) {
  if (get.function.bind != &ScanBind || !get.bind_data ||
      get.table_filters.HasFilters() || get.dynamic_filters ||
      get.extra_info.sample_options || !get.parameters.empty()) {
    return nullptr;
  }
  const auto& bind = get.bind_data->Cast<ScanBindData>();
  if (bind.relation.kind != ScanEntryKind::SearchTable ||
      !bind.relation.table_entry || bind.view || bind.HasPushdowns() ||
      !bind.ReadsEveryRow() || bind.scan_order || bind.partitions_to_scan) {
    return nullptr;
  }
  return &bind;
}

void MarkSharedCopy(duckdb::OptimizerPassInput& input,
                    std::unique_ptr<duckdb::LogicalOperator>& plan) {
  const auto create = CreateTableAs(*plan);
  if (!create || !catalog::IsSereneDB(create->info->schema.ParentCatalog())) {
    return;
  }
  auto* child = create->children[0].get();
  const duckdb::LogicalProjection* projection = nullptr;
  if (child->type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
    projection = &child->Cast<duckdb::LogicalProjection>();
    child = child->children[0].get();
  }
  if (child->type != duckdb::LogicalOperatorType::LOGICAL_GET) {
    return;
  }
  auto& get = child->Cast<duckdb::LogicalGet>();
  const auto* bind = WholeTableScan(get);
  if (!bind) {
    return;
  }
  std::vector<duckdb::ColumnBinding> outputs;
  if (projection) {
    for (const auto& expression : projection->expressions) {
      if (expression->GetExpressionClass() !=
          duckdb::ExpressionClass::BOUND_COLUMN_REF) {
        return;
      }
      outputs.push_back(
        expression->Cast<duckdb::BoundColumnRefExpression>().Binding());
    }
  } else {
    outputs = get.GetColumnBindings();
  }
  const auto& source_columns = bind->relation.table_entry->GetColumns();
  auto& columns = create->info->Base().columns;
  const auto count = source_columns.LogicalColumnCount();
  if (outputs.size() != count ||
      source_columns.PhysicalColumnCount() != count ||
      columns.LogicalColumnCount() != count ||
      columns.PhysicalColumnCount() != count) {
    return;
  }
  irs::containers::FlatHashMap<ColumnId, const duckdb::ColumnDefinition*>
    unread;
  for (const auto& column : source_columns.Physical()) {
    unread.emplace(TableColumnId(column), &column);
  }
  const auto& column_ids = get.GetColumnIds();
  std::vector<ColumnId> fields;
  fields.reserve(count);
  for (const auto& binding : outputs) {
    if (binding.table_index != get.table_index ||
        binding.column_index >= column_ids.size()) {
      return;
    }
    const auto& index = column_ids[binding.column_index];
    if (!index.HasPrimaryIndex() || index.IsVirtualColumn() ||
        index.HasChildren() ||
        index.GetPrimaryIndex() >= bind->columns.ids.size()) {
      return;
    }
    const auto field = bind->columns.ids[index.GetPrimaryIndex()];
    const auto it = unread.find(field);
    if (it == unread.end() ||
        it->second->Type() !=
          columns.GetColumn(duckdb::LogicalIndex{fields.size()}).Type()) {
      return;
    }
    unread.erase(it);
    fields.push_back(field);
  }
  for (size_t i = 0; i != count; ++i) {
    columns.GetColumnMutable(duckdb::LogicalIndex{i})
      .SetStorageFieldId(fields[i]);
  }
  input.optimizer.binder.SetAlwaysRequireRebind();
}

bool SharesStorage(duckdb::ClientContext& context,
                   catalog::SereneDBCatalog& catalog,
                   const catalog::SearchTableEntry& source,
                   const duckdb::CreateTableInfo& info) {
  const auto& store = *source.Storage();
  if (&source.catalog != &catalog || !store.OwnsFiles() ||
      store.Path() != catalog.CreatedStoragePath(context, info) ||
      irs::ForcedBySetting(duckdb::DBConfig::GetConfig(context)) !=
        duckdb::CompressionType::COMPRESSION_AUTO) {
    return false;
  }
  const auto& from = source.StorageOptions();
  const auto to = catalog::CreatedTableOptions(context, catalog, info);
  if (from.row_group_size != to.row_group_size ||
      from.block_size != to.block_size ||
      from.optimize_top_k != to.optimize_top_k) {
    return false;
  }
  const auto sort = catalog::SortSpecOf(
    catalog::ResolveSortKeys(context, info.columns, info.sort_keys),
    info.columns);
  if (!absl::c_equal(store.Sort(), sort)) {
    return false;
  }
  irs::containers::FlatHashMap<ColumnId, const duckdb::ColumnDefinition*>
    stored;
  for (const auto& column : source.GetColumns().Physical()) {
    stored.emplace(TableColumnId(column), &column);
  }
  for (const auto& column : info.columns.Physical()) {
    const auto& inherited = *stored.at(column.StorageFieldId());
    if (inherited.CompressionType() != column.CompressionType() ||
        inherited.CompressionLevel() != column.CompressionLevel()) {
      return false;
    }
  }
  return !catalog::SessionOf(context, catalog).SearchTxn().HasOwnWrites(store);
}

}  // namespace

SereneDBSharedCopy::SereneDBSharedCopy(
  duckdb::PhysicalPlan& plan,
  std::unique_ptr<duckdb::BoundCreateTableInfo> info,
  const catalog::SearchTableEntry& source, duckdb::idx_t estimated_cardinality)
  : duckdb::PhysicalOperator(plan, duckdb::PhysicalOperatorType::EXTENSION,
                             {duckdb::LogicalType::BIGINT},
                             estimated_cardinality),
    _info(std::move(info)),
    _source(source) {}

duckdb::InsertionOrderPreservingMap<std::string>
SereneDBSharedCopy::ParamsToString() const {
  duckdb::InsertionOrderPreservingMap<std::string> result;
  result["Shares Segments Of"] = _source.name.GetIdentifierName();
  return result;
}

duckdb::SourceResultType SereneDBSharedCopy::GetDataInternal(
  duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
  duckdb::OperatorSourceInput&) const {
  auto& client = context.client;
  auto& catalog = _info->schema.ParentCatalog();
  auto& table =
    catalog
      .CreateTable(catalog.GetCatalogTransaction(client), _info->schema, *_info)
      ->Cast<catalog::SearchTableEntry>();
  auto& writes = catalog::SessionOf(client, catalog).SearchTxn();
  const auto& source = _source.Storage();
  auto state = writes.ForkState(*source);
  SDB_ENSURE(state, "the plan of a shared copy outlived its transaction state");
  const auto rows = state->LiveDocs();
  writes.AddFork(table.Storage(), table, source, std::move(state));
  SDB_IF_FAILURE("crash_before_commit") { SDB_IMMEDIATE_ABORT(); }
  pg::ProgressMetrics::Set(
    ConnectionContext::Get(client).Progress().tuples_total,
    static_cast<int64_t>(rows));
  if (const auto& progress =
        duckdb::ClientConfig::GetConfig(client).sink_progress_callback) {
    progress(rows, 0);
  }
  client.InterruptCheck();
  chunk.SetCardinalityUnsafe(1);
  chunk.data[0].SetValue(0, duckdb::Value::BIGINT(static_cast<int64_t>(rows)));
  return duckdb::SourceResultType::FINISHED;
}

duckdb::optional_ptr<duckdb::PhysicalOperator> PlanSharedCopy(
  duckdb::ClientContext& context, duckdb::PhysicalPlanGenerator& planner,
  catalog::SereneDBCatalog& catalog, duckdb::LogicalCreateTable& op,
  const duckdb::PhysicalOperator& plan) {
  auto& columns = op.info->Base().columns;
  if (columns.PhysicalColumnCount() == 0 ||
      !columns.GetColumn(duckdb::PhysicalIndex{0}).StorageFieldId()) {
    return nullptr;
  }
  const auto* child = &plan;
  while (child->type == duckdb::PhysicalOperatorType::PROJECTION) {
    child = &child->children[0].get();
  }
  SDB_ASSERT(child->type == duckdb::PhysicalOperatorType::TABLE_SCAN);
  const auto& source =
    child->Cast<duckdb::PhysicalTableScan>()
      .bind_data->Cast<ScanBindData>()
      .relation.table_entry->Cast<catalog::SearchTableEntry>();
  if (SharesStorage(context, catalog, source, op.info->Base())) {
    return &planner.Make<SereneDBSharedCopy>(std::move(op.info), source,
                                             op.estimated_cardinality);
  }
  for (duckdb::idx_t i = 0; i != columns.LogicalColumnCount(); ++i) {
    columns.GetColumnMutable(duckdb::LogicalIndex{i}).SetStorageFieldId(0);
  }
  return nullptr;
}

}  // namespace sdb::connector

void duckdb::MarkSharedCopy(duckdb::OptimizerPassInput& input,
                            std::unique_ptr<duckdb::LogicalOperator>& plan) {
  sdb::connector::MarkSharedCopy(input, plan);
}
