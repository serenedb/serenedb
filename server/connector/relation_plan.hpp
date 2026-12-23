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
#include <iresearch/common/table_column.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/planner/tableref/bound_at_clause.hpp>
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/relation.h"
#include "catalog/view.h"

namespace sdb::connector {

struct RelationColumn {
  std::string_view name;
  const duckdb::LogicalType* type = nullptr;
  catalog::Oid oid = 0;
  uint32_t storage = 0;
  bool generated = false;
  bool not_null = false;
};

struct RelationKey {
  std::vector<uint32_t> columns;
  catalog::Oid constraint = 0;
  bool primary = false;
};

struct RelationScan {
  duckdb::TableFunction function;
  std::unique_ptr<duckdb::FunctionData> bind_data;
};

std::vector<RelationColumn> ColumnsOf(const catalog::Relation& relation);
RelationScan ScanOf(duckdb::ClientContext& context,
                    const catalog::Relation& relation,
                    const duckdb::BoundAtClause* at);
duckdb::virtual_column_map_t VirtualColumnsOf(
  const catalog::Relation& relation);
std::vector<duckdb::column_t> RowIdOf(const catalog::Relation& relation);
std::unique_ptr<duckdb::BaseStatistics> StatisticsOf(
  duckdb::ClientContext& context, const catalog::Relation& relation,
  uint32_t column);
std::optional<uint64_t> RowsOf(duckdb::ClientContext& context,
                               const catalog::Relation& relation);
std::vector<RelationKey> KeysOf(const catalog::CatalogView& view,
                                const catalog::Relation& relation);
std::vector<catalog::ObjectPtr> TriggersOf(const catalog::CatalogView& view,
                                           const catalog::Relation& relation);
std::vector<catalog::ObjectPtr> ReferencingOf(
  const catalog::CatalogView& view, const catalog::Relation& relation);

duckdb::PhysicalOperator& PlanWrite(duckdb::ClientContext& context,
                                    duckdb::PhysicalPlanGenerator& planner,
                                    const catalog::Relation& relation,
                                    duckdb::LogicalOperator& write,
                                    duckdb::PhysicalOperator& child);

}  // namespace sdb::connector
