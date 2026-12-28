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
#include <iresearch/parser/parsed_expression.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/planner/operator/logical_merge_into.hpp>
#include <iresearch/planner/tableref/bound_at_clause.hpp>
#include <iresearch/storage/table_storage_info.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/definition.hpp"
#include "catalog/object.hpp"
#include "catalog/oid.hpp"
#include "catalog/relation.hpp"
#include "catalog/view.hpp"
#include "connector/relation_column.hpp"
#include "search/conflict_target.hpp"

namespace sdb::connector {

struct RelationKey {
  struct Computed {
    const duckdb::ParsedExpression* expression = nullptr;
    const duckdb::LogicalType* type = nullptr;
  };

  std::vector<uint32_t> columns;
  std::vector<Computed> computed;
  const duckdb::ParsedExpression* predicate = nullptr;
  catalog::Oid constraint = 0;
  bool primary = false;
  bool deferred = false;
};

struct RelationScan {
  duckdb::TableFunction function;
  std::unique_ptr<duckdb::FunctionData> bind_data;
  std::string location;
};

struct ConflictReplace {
  bool in_place = false;
  bool exact_key = false;
};

std::string_view NameOf(const catalog::Relation& relation) noexcept;
catalog::Kind KindOf(const catalog::Relation& relation) noexcept;
const catalog::TableDefinition* TableOf(const catalog::LocalRelation& relation);
uint32_t PositionOf(const catalog::TableDefinition& table, catalog::Oid oid);
std::vector<RelationColumn> ColumnsOf(duckdb::ClientContext& context,
                                      const catalog::Relation& relation);
RelationScan ScanOf(duckdb::ClientContext& context,
                    const catalog::Relation& relation,
                    const duckdb::BoundAtClause* at);
duckdb::virtual_column_map_t TableVirtualColumns();
duckdb::virtual_column_map_t VirtualColumnsOf(
  const catalog::Relation& relation);
std::vector<duckdb::column_t> RowIdOf(const catalog::Relation& relation);
std::vector<duckdb::column_t> RowAddressOf(const catalog::Relation& relation);
std::optional<uint64_t> RowsOf(duckdb::ClientContext& context,
                               const catalog::Relation& relation);
std::vector<RelationKey> KeysOf(const catalog::Relation& relation);
std::vector<RelationKey> ArbitersOf(const catalog::CatalogView& view,
                                    const catalog::Object& table,
                                    const search::ConflictTarget& target);
std::vector<const catalog::Object*> TriggersOf(
  const catalog::Relation& relation);
std::vector<duckdb::ColumnSegmentInfo> SegmentsOf(
  duckdb::ClientContext& context, const catalog::Relation& relation,
  bool details);

bool UpdatesInPlace(duckdb::ClientContext& context,
                    const catalog::Relation& relation,
                    std::span<const duckdb::PhysicalIndex> columns);
ConflictReplace ReplaceOnConflict(
  duckdb::ClientContext& context, const catalog::Relation& relation,
  std::span<const uint32_t> key,
  std::span<const duckdb::PhysicalIndex> columns);
std::unique_ptr<duckdb::RowIdSet> MatchedRowsOf(
  duckdb::ClientContext& context, catalog::Oid table,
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
