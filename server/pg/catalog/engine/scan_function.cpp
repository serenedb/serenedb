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
#include <iresearch/common/serializer/deserializer.hpp>
#include <iresearch/common/serializer/serializer.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <iresearch/storage/statistics/node_statistics.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <string>
#include <utility>

#include "connector/column_id.h"

namespace sdb::pg {
namespace {

const SystemTableInfo& InfoOf(const duckdb::FunctionData& bind_data) {
  return bind_data.Cast<SystemTableBindData>().info;
}

std::unique_ptr<duckdb::NodeStatistics> Cardinality(
  duckdb::ClientContext&, const duckdb::FunctionData* bind_data) {
  return std::make_unique<duckdb::NodeStatistics>(
    InfoOf(*bind_data).table.Rows());
}

std::unique_ptr<duckdb::BaseStatistics> Statistics(
  duckdb::ClientContext&, duckdb::TableFunctionGetStatisticsInput& input) {
  const auto& info = InfoOf(*input.bind_data);
  const auto& table = info.table;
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
  const auto& type = info.types[column];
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

bool PushExpression(duckdb::ClientContext&, const duckdb::LogicalGet& get,
                    duckdb::Expression& expr) {
  duckdb::column_t column = duckdb::DConstants::INVALID_INDEX;
  duckdb::ExpressionIterator::VisitExpression<duckdb::BoundColumnRefExpression>(
    expr, [&](const duckdb::BoundColumnRefExpression& ref) {
      column = get.GetColumnIndex(ref.Binding()).GetPrimaryIndex();
    });
  return SystemPushdown(InfoOf(*get.bind_data), column, expr) !=
         duckdb::TableFilterPushdown::Reject;
}

duckdb::TableFilterPushdown SupportsFilter(duckdb::FunctionData& bind_data,
                                           duckdb::idx_t column,
                                           duckdb::TableFilter& filter) {
  return SystemPushdown(
    InfoOf(bind_data), column,
    *duckdb::ExpressionFilter::GetExpressionFilter(filter, "SystemScan").expr);
}

duckdb::virtual_column_map_t VirtualColumns(
  duckdb::ClientContext&, duckdb::optional_ptr<duckdb::FunctionData>) {
  return SystemVirtualColumns();
}

void Serialize(duckdb::Serializer& serializer,
               const duckdb::optional_ptr<duckdb::FunctionData> bind_data,
               const duckdb::BoundTableFunction&) {
  const auto& bind = bind_data->Cast<SystemTableBindData>();
  serializer.WriteProperty(
    100, "table", static_cast<catalog::Oid>(bind.info.table.Sql().oid));
  serializer.WriteProperty(101, "place", bind.place);
}

std::unique_ptr<duckdb::FunctionData> Deserialize(
  duckdb::Deserializer& deserializer, duckdb::BoundTableFunction& function) {
  const auto oid = deserializer.ReadProperty<catalog::Oid>(100, "table");
  const auto place = deserializer.ReadProperty<catalog::Oid>(101, "place");
  const auto& scan = catalog::Builtins::Get()
                       .Version()
                       .Find(oid)
                       ->As<catalog::SystemTableDefinition>()
                       .scan;
  function.init_global = scan.init_global;
  function.function = scan.function;
  return std::make_unique<SystemTableBindData>(
    scan.function_info->Cast<SystemTableInfo>(), place);
}

std::unique_ptr<duckdb::FunctionData> BindFunction(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  const auto& info = input.info->Cast<SystemTableInfo>();
  const auto columns = info.table.Sql().columns;
  types = info.types;
  irs::containers::ReserveMore(names, columns.size());
  for (const auto& column : columns) {
    names.emplace_back(column.name);
  }
  return std::make_unique<SystemTableBindData>(info, 0);
}

duckdb::TableFunction MakeScan(std::string name, const SystemTable& table,
                               duckdb::table_function_bind_t bind) {
  const auto& functions = table.Functions();
  duckdb::TableFunction scan{
    std::move(name), {}, functions.scan, bind, functions.init};
  scan.function_info = std::make_shared<SystemTableInfo>(table);
  scan.projection_pushdown = true;
  scan.filter_pushdown = true;
  scan.filter_prune = true;
  scan.pushdown_expression = PushExpression;
  scan.supports_pushdown_filter = SupportsFilter;
  scan.cardinality = Cardinality;
  scan.statistics_extended = Statistics;
  return scan;
}

}  // namespace

SystemTableInfo::SystemTableInfo(const SystemTable& table) : table{table} {
  const auto columns = table.Sql().columns;
  types.reserve(columns.size());
  for (const auto& column : columns) {
    const auto& type = types.emplace_back(SystemColumnType(column.type));
    SDB_ASSERT(
      type.InternalType() == column.physical &&
      (column.physical != duckdb::PhysicalType::LIST ||
       duckdb::ListType::GetChildType(type).InternalType() == column.element));
  }
}

const SystemTable& TableOf(const catalog::SystemTableDefinition& definition) {
  return definition.scan.function_info->Cast<SystemTableInfo>().table;
}

duckdb::TableFunction MakeTableScan(const SystemTable& table) {
  auto scan = MakeScan("system_table_scan", table, nullptr);
  scan.get_virtual_columns = VirtualColumns;
  scan.serialize = Serialize;
  scan.deserialize = Deserialize;
  return scan;
}

duckdb::TableFunction MakeTableFunction(const SystemTable& table) {
  auto function =
    MakeScan(std::string{table.Sql().name}, table, BindFunction);
  if (table.SuperuserOnly()) {
    function.required_capability = duckdb::RoleCapability::Superuser;
  }
  return function;
}

connector::RelationScan ScanOf(duckdb::ClientContext&,
                               const catalog::SystemRelation& relation) {
  const auto& scan =
    relation.object->As<catalog::SystemTableDefinition>().scan;
  return {
    .function = scan,
    .bind_data = std::make_unique<SystemTableBindData>(
      scan.function_info->Cast<SystemTableInfo>(), relation.place),
  };
}

duckdb::virtual_column_map_t SystemVirtualColumns() {
  duckdb::virtual_column_map_t columns;
  columns.try_emplace(connector::kColumnIdentifierTableOid,
                      duckdb::Identifier{"tableoid"},
                      duckdb::LogicalType::BIGINT);
  columns.try_emplace(duckdb::COLUMN_IDENTIFIER_EMPTY, duckdb::Identifier{},
                      duckdb::LogicalType::BOOLEAN);
  return columns;
}

}  // namespace sdb::pg
