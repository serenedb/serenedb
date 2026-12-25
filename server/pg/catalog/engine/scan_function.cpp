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

#include "pg/catalog/engine/scan_function.h"

#include <algorithm>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parser/parsed_data/create_table_function_info.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <iresearch/storage/statistics/node_statistics.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "catalog/entry/system_table.h"
#include "pg/catalog/engine/registry.h"
#include "pg/catalog/engine/system_table.h"
#include "pg/connection_context.h"

namespace sdb::pg {
namespace {

struct SystemFunctionInfo final : duckdb::TableFunctionInfo {
  explicit SystemFunctionInfo(const SystemTable& table) : table{table} {}

  const SystemTable& table;
};

duckdb::BindInfo SystemTableGetBindInfo(
  const duckdb::optional_ptr<duckdb::FunctionData> bind_data) {
  return duckdb::BindInfo{*bind_data->Cast<SystemTableBindData>().entry};
}

void SystemTableNoScan(duckdb::ClientContext&, duckdb::TableFunctionInput&,
                       duckdb::DataChunk&) {}

std::unique_ptr<duckdb::NodeStatistics> SystemTableCardinality(
  duckdb::ClientContext&, const duckdb::FunctionData* bind_data) {
  return std::make_unique<duckdb::NodeStatistics>(
    bind_data->Cast<SystemTableBindData>().table.Rows());
}

std::unique_ptr<duckdb::BaseStatistics> SystemTableStatistics(
  duckdb::ClientContext&, duckdb::TableFunctionGetStatisticsInput& input) {
  const auto& table = input.bind_data->Cast<SystemTableBindData>().table;
  const auto column = input.column_index.GetPrimaryIndex();
  const auto& sql = table.Sql();
  if (column >= sql.columns.size()) {
    return nullptr;
  }
  const auto* fact = table.FactOf(static_cast<uint32_t>(column));
  duckdb::idx_t distinct = 0;
  switch (table.KeyOf(static_cast<uint32_t>(column))) {
    case SystemKey::None:
      if (!fact) {
        return nullptr;
      }
      break;
    case SystemKey::Unique:
      distinct = table.Rows();
      break;
    case SystemKey::Indexed:
      distinct = std::max<duckdb::idx_t>(table.Rows() / 10, 1);
      break;
  }
  const auto& type =
    table.Columns().GetColumn(duckdb::LogicalIndex{column}).Type();
  auto stats = duckdb::BaseStatistics::CreateUnknown(type);
  if (sql.columns[column].not_null) {
    stats.Set(duckdb::StatsInfo::CANNOT_HAVE_NULL_VALUES);
  }
  if (fact) {
    duckdb::NumericStats::SetMin(
      stats, duckdb::Value::BIGINT(fact->min).DefaultCastAs(type));
    duckdb::NumericStats::SetMax(
      stats, duckdb::Value::BIGINT(fact->max).DefaultCastAs(type));
  }
  if (distinct != 0) {
    stats.SetDistinctCount(distinct);
  }
  return stats.ToUnique();
}

bool SystemTablePushdownExpression(duckdb::ClientContext&,
                                   const duckdb::LogicalGet& get,
                                   duckdb::Expression& expr) {
  duckdb::column_t column = duckdb::DConstants::INVALID_INDEX;
  duckdb::ExpressionIterator::VisitExpression<duckdb::BoundColumnRefExpression>(
    expr, [&](const duckdb::BoundColumnRefExpression& ref) {
      column = get.GetColumnIndex(ref.Binding()).GetPrimaryIndex();
    });
  return SystemPushdown(get.bind_data->Cast<SystemTableBindData>().table,
                        column, expr) != duckdb::TableFilterPushdown::Reject;
}

duckdb::TableFilterPushdown SystemTableSupportsPushdownFilter(
  duckdb::FunctionData& bind_data, duckdb::idx_t column,
  duckdb::TableFilter& filter) {
  return SystemPushdown(
    bind_data.Cast<SystemTableBindData>().table, column,
    *duckdb::ExpressionFilter::GetExpressionFilter(filter, "SystemScan").expr);
}

duckdb::virtual_column_map_t SystemTableVirtualColumns(
  duckdb::ClientContext&,
  duckdb::optional_ptr<duckdb::FunctionData> bind_data) {
  return bind_data->Cast<SystemTableBindData>().entry->GetVirtualColumns();
}

void SystemTableScanSerialize(
  duckdb::Serializer& serializer,
  const duckdb::optional_ptr<duckdb::FunctionData> bind_data,
  const duckdb::BoundTableFunction&) {
  const auto& entry = *bind_data->Cast<SystemTableBindData>().entry;
  serializer.WriteProperty(100, "catalog", entry.catalog.GetName());
  serializer.WriteProperty(101, "schema", entry.ParentSchemaName());
  serializer.WriteProperty(102, "table", entry.name);
}

std::unique_ptr<duckdb::FunctionData> SystemTableScanDeserialize(
  duckdb::Deserializer& deserializer, duckdb::BoundTableFunction& function) {
  const auto catalog =
    deserializer.ReadProperty<duckdb::Identifier>(100, "catalog");
  const auto schema =
    deserializer.ReadProperty<duckdb::Identifier>(101, "schema");
  const auto table =
    deserializer.ReadProperty<duckdb::Identifier>(102, "table");
  auto& entry = duckdb::Catalog::GetEntry<duckdb::TableCatalogEntry>(
                  deserializer.Get<duckdb::ClientContext&>(),
                  duckdb::QualifiedName(catalog, schema, table))
                  .Cast<catalog::SystemTableEntry>();
  const auto& functions = entry.Table().Functions();
  function.init_global = functions.init;
  function.function = functions.scan;
  return std::make_unique<SystemTableBindData>(entry);
}

duckdb::TableFunction SystemScanFunction(duckdb::Identifier name,
                                         const SystemScanFunctions& functions) {
  duckdb::TableFunction func{
    std::move(name), {}, functions.scan, nullptr, functions.init};
  func.projection_pushdown = true;
  func.filter_pushdown = true;
  func.filter_prune = true;
  func.pushdown_expression = SystemTablePushdownExpression;
  func.supports_pushdown_filter = SystemTableSupportsPushdownFilter;
  func.cardinality = SystemTableCardinality;
  func.statistics_extended = SystemTableStatistics;
  return func;
}

duckdb::TableFunction SystemEntryScanFunction(
  const SystemScanFunctions& functions) {
  auto func =
    SystemScanFunction(duckdb::Identifier{"system_table_scan"}, functions);
  func.get_virtual_columns = SystemTableVirtualColumns;
  func.get_bind_info = SystemTableGetBindInfo;
  func.serialize = SystemTableScanSerialize;
  func.deserialize = SystemTableScanDeserialize;
  return func;
}

std::unique_ptr<duckdb::FunctionData> SystemFunctionBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  const auto& table = input.info->Cast<SystemFunctionInfo>().table;
  irs::containers::ReserveMore(types, table.Columns().LogicalColumnCount());
  irs::containers::ReserveMore(names, table.Columns().LogicalColumnCount());
  for (const auto& column : table.Columns().Logical()) {
    types.emplace_back(column.Type());
    names.emplace_back(column.Name());
  }
  auto& catalog =
    duckdb::Catalog::GetCatalog(
      context, duckdb::DatabaseManager::GetDefaultDatabase(context))
      .Cast<catalog::BaseCatalog>();
  if (input.binder) {
    input.binder->GetStatementProperties().RegisterDBRead(catalog, context);
  }
  return std::make_unique<SystemTableBindData>(table, catalog, nullptr);
}

}  // namespace

duckdb::TableFunction BindSystemTableScan(
  catalog::SystemTableEntry& entry,
  std::unique_ptr<duckdb::FunctionData>& bind_data) {
  bind_data = std::make_unique<SystemTableBindData>(entry);
  return SystemEntryScanFunction(entry.Table().Functions());
}

void RegisterSystemTableScanFunction(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader{db};
  loader.AddFunction(SystemEntryScanFunction({nullptr, &SystemTableNoScan}));
  for (const auto* table : SystemTableFunctions()) {
    auto function = SystemScanFunction(duckdb::Identifier{table->Sql().name},
                                       table->Functions());
    function.bind = SystemFunctionBind;
    function.function_info = std::make_shared<SystemFunctionInfo>(*table);
    if (table->SuperuserOnly()) {
      function.required_capability = duckdb::RoleCapability::Superuser;
    }
    duckdb::CreateTableFunctionInfo info{std::move(function)};
    info.SetSchema(duckdb::Identifier{table->Sql().schema});
    info.on_conflict = duckdb::OnCreateConflict::REPLACE_ON_CONFLICT;
    loader.AddFunction(std::move(info));
  }
}

}  // namespace sdb::pg
