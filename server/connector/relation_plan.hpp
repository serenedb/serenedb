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
#include <iresearch/common/index_vector.hpp>
#include <iresearch/common/table_column.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/execution/row_id_deduplicator.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/planner/operator/logical_merge_into.hpp>
#include <iresearch/planner/tableref/bound_at_clause.hpp>
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <iresearch/utils/containers/node_hash_set.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "catalog/definition.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/relation.h"
#include "catalog/view.h"

namespace sdb::connector {

struct RelationColumn {
  static constexpr uint32_t kNotInRow = std::numeric_limits<uint32_t>::max();

  std::string_view name;
  const duckdb::LogicalType* type = nullptr;
  catalog::Oid oid = 0;
  uint32_t storage = 0;
  uint32_t in_row = kNotInRow;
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

struct ConflictReplace {
  bool in_place = false;
  bool exact_key = false;
};

std::string_view NameOf(const catalog::Relation& relation) noexcept;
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

bool UpdatesInPlace(duckdb::ClientContext& context,
                    const catalog::Relation& relation,
                    std::span<const duckdb::PhysicalIndex> columns);
ConflictReplace ReplaceOnConflict(
  duckdb::ClientContext& context, const catalog::Relation& relation,
  const irs::containers::NodeHashSet<duckdb::column_t>& key,
  std::span<const duckdb::PhysicalIndex> columns);
std::unique_ptr<duckdb::RowIdSet> MatchedRowsOf(
  duckdb::ClientContext& context, const catalog::Relation& relation,
  std::vector<duckdb::LogicalType> row_id);

duckdb::PhysicalOperator& PlanWrite(duckdb::ClientContext& context,
                                    duckdb::PhysicalPlanGenerator& planner,
                                    const catalog::Relation& relation,
                                    duckdb::LogicalOperator& write,
                                    duckdb::PhysicalOperator& child);
duckdb::PhysicalOperator& PlanMerge(duckdb::ClientContext& context,
                                    duckdb::PhysicalPlanGenerator& planner,
                                    duckdb::LogicalMergeInto& merge,
                                    duckdb::PhysicalOperator& child);

}  // namespace sdb::connector
