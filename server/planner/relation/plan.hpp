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
#include <vector>

#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/table_column.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/dml/row_id_deduplicator.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/function/table_function.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/planner/index_vector.hpp"
#include "server/planner/operator/merge_into.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/relation/column.hpp"
#include "server/planner/tableref/at_clause.hpp"
#include "server/storage/column_segment_info.hpp"
#include "server/storage/keys/conflict_target.hpp"
#include "server/storage/writes.hpp"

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
  bool deferrable = false;
};

struct RelationScan {
  duckdb::TableFunction function;
  std::unique_ptr<duckdb::FunctionData> bind_data;
  std::string location;
  std::string files_of_view;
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
std::vector<RelationKey> ArbitersOf(duckdb::ClientContext& context,
                                    const catalog::CatalogView& view,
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
std::unique_ptr<const search::RowsRemovedByStatement> RemovedRowsOf(
  duckdb::ClientContext& context, catalog::Oid table);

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
