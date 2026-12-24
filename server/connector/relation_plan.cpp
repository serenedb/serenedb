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

#include "connector/relation_plan.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>

#include <iresearch/common/fault_points.hpp>
#include <iresearch/execution/operator/persistent/physical_merge_into.hpp>
#include <iresearch/formats/column/column_patch.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/operator/logical_delete.hpp>
#include <iresearch/planner/operator/logical_insert.hpp>
#include <iresearch/planner/operator/logical_update.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <map>
#include <ranges>
#include <utility>
#include <variant>

#include "catalog/builtin.h"
#include "catalog/plan_uses.h"
#include "catalog/references.h"
#include "catalog/remote_plan.h"
#include "catalog/transaction.h"
#include "connector/column_id.h"
#include "connector/duckdb_physical_search_delete.h"
#include "connector/duckdb_physical_search_insert.h"
#include "connector/duckdb_physical_search_update.h"
#include "connector/row_checks.h"
#include "connector/row_position_deduplicator.h"
#include "connector/scan/scan_bind.h"
#include "connector/scan/scan_function.h"
#include "connector/segment_info.h"
#include "connector/table_columns.h"
#include "pg/catalog/engine/scan_function.h"
#include "search/store.h"
#include "search/writes.h"

namespace sdb::connector {
namespace {

using catalog::Kind;
using catalog::LocalRelation;
using catalog::RemoteRelation;
using catalog::SystemRelation;

const catalog::Object& HostOf(const LocalRelation& relation) {
  const auto& object = *relation.object;
  return object.header.kind == Kind::Index
           ? *relation.version->Find(object.header.parent)
           : object;
}

const catalog::TableDefinition* TableOf(const LocalRelation& relation) {
  return HostOf(relation).If<catalog::TableDefinition>();
}

search::Store& StoreOf(const LocalRelation& relation) {
  const auto& host = HostOf(relation);
  return (host.running ? host : *relation.object).RunningAs<search::Store>();
}

std::vector<const catalog::Column*> RowOf(
  const catalog::TableDefinition& table) {
  return RowColumns(table) |
         std::views::transform([](const catalog::Column& c) { return &c; }) |
         std::ranges::to<std::vector>();
}

uint32_t PositionOf(const catalog::TableDefinition& table, catalog::Oid oid) {
  const auto* column = ColumnOf(table, oid);
  SDB_ASSERT(column);
  return static_cast<uint32_t>(column - table.columns.data());
}

std::vector<RelationColumn> TableColumns(
  std::span<const catalog::Column> columns,
  std::span<const catalog::Constraint> constraints) {
  std::vector<RelationColumn> result;
  result.reserve(columns.size());
  uint32_t in_row = 0;
  for (const auto& column : columns) {
    const bool stored = column.content != catalog::Column::Content::Virtual;
    result.push_back({
      .name = column.name,
      .type = &column.type,
      .oid = column.oid,
      .storage = column.storage,
      .in_row = stored ? in_row++ : RelationColumn::kNotInRow,
      .generated = column.IsGenerated(),
      .not_null = IsNotNull(constraints, column.oid),
    });
  }
  return result;
}

std::vector<RelationColumn> ViewColumns(
  std::span<const catalog::ViewColumn> columns) {
  std::vector<RelationColumn> result;
  result.reserve(columns.size());
  for (const auto& column : columns) {
    const auto position = static_cast<uint32_t>(result.size());
    result.push_back({
      .name = column.name,
      .type = &column.type,
      .oid = column.oid,
      .storage = position,
      .in_row = position,
    });
  }
  return result;
}

std::vector<RelationColumn> RemoteColumns(
  std::span<const catalog::RemoteColumn> columns) {
  std::vector<RelationColumn> result;
  result.reserve(columns.size());
  for (const auto& column : columns) {
    const auto position = static_cast<uint32_t>(result.size());
    result.push_back({
      .name = column.name,
      .type = &column.type,
      .storage = position,
      .in_row = position,
      .generated = column.generated,
      .not_null = column.not_null,
    });
  }
  return result;
}

std::vector<RelationKey> KeysOfTable(const LocalRelation& relation) {
  std::vector<RelationKey> result;
  const auto* table = TableOf(relation);
  if (!table) {
    return result;
  }
  const auto& host = HostOf(relation);
  for (const auto& constraint : table->constraints) {
    if (!constraint.IsKey()) {
      continue;
    }
    auto& key = result.emplace_back();
    key.columns.reserve(constraint.columns.size());
    for (const auto column : constraint.columns) {
      key.columns.push_back(PositionOf(*table, column));
    }
    key.constraint = constraint.oid;
    key.primary = constraint.type == catalog::Constraint::Type::Primary;
    key.deferred = constraint.deferred;
  }
  catalog::Oid last = 0;
  relation.version->ForEachReference(
    host.header.oid, [&](const catalog::ReferenceKey& reference) {
      if (reference.kind != Kind::Index || reference.object == last) {
        return;
      }
      last = reference.object;
      const auto& index =
        relation.version->Find(last)->As<catalog::IndexDefinition>();
      if (!index.unique || index.predicate ||
          !absl::c_all_of(index.keys, [](const catalog::IndexKey& key) {
            return key.column != 0;
          })) {
        return;
      }
      auto& key = result.emplace_back();
      key.columns.reserve(index.keys.size());
      for (const auto& part : index.keys) {
        key.columns.push_back(PositionOf(*table, part.column));
      }
      key.constraint = last;
    });
  return result;
}

bool ExactKeyType(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::VARCHAR:
      return duckdb::StringType::GetCollation(type).empty();
    case duckdb::LogicalTypeId::BOOLEAN:
    case duckdb::LogicalTypeId::TINYINT:
    case duckdb::LogicalTypeId::SMALLINT:
    case duckdb::LogicalTypeId::INTEGER:
    case duckdb::LogicalTypeId::BIGINT:
    case duckdb::LogicalTypeId::HUGEINT:
    case duckdb::LogicalTypeId::UTINYINT:
    case duckdb::LogicalTypeId::USMALLINT:
    case duckdb::LogicalTypeId::UINTEGER:
    case duckdb::LogicalTypeId::UBIGINT:
    case duckdb::LogicalTypeId::UHUGEINT:
    case duckdb::LogicalTypeId::DECIMAL:
    case duckdb::LogicalTypeId::DATE:
    case duckdb::LogicalTypeId::TIME:
    case duckdb::LogicalTypeId::TIMESTAMP_SEC:
    case duckdb::LogicalTypeId::TIMESTAMP_MS:
    case duckdb::LogicalTypeId::TIMESTAMP:
    case duckdb::LogicalTypeId::TIMESTAMP_NS:
    case duckdb::LogicalTypeId::TIMESTAMP_TZ:
    case duckdb::LogicalTypeId::UUID:
    case duckdb::LogicalTypeId::BLOB:
    case duckdb::LogicalTypeId::BIT:
    case duckdb::LogicalTypeId::ENUM:
      return true;
    default:
      return false;
  }
}

bool PatchesColumns(duckdb::ClientContext& context, const LocalRelation& local,
                    std::span<const duckdb::PhysicalIndex> columns) {
  using Type = catalog::Constraint::Type;
  const auto& table = local.object->As<catalog::TableDefinition>();
  if (SDB_FAILURE_ARMED("force_update_to_del_and_insert") ||
      absl::c_any_of(table.columns,
                     [](const catalog::Column& column) {
                       return column.content ==
                              catalog::Column::Content::Virtual;
                     }) ||
      absl::c_any_of(table.constraints,
                     [](const catalog::Constraint& constraint) {
                       return constraint.type == Type::Check;
                     })) {
    return false;
  }
  const auto row = RowOf(table);
  const auto layout = StoreOf(local).CurrentLayout();
  const auto patched =
    absl::c_all_of(columns, [&](const duckdb::PhysicalIndex& index) {
      const auto& column = *row[index.index];
      return irs::ColumnPatch::Patchable(column.type) &&
             !column.type.ContainsDomain() &&
             !layout->ReadsColumn(column.storage) &&
             absl::c_none_of(table.sort, [&](const catalog::SortKey& key) {
               return absl::c_linear_search(catalog::UsesOf(*key.expression),
                                            column.oid);
             });
    });
  if (patched && context.uses) {
    context.uses->NoteWrittenInPlace(*local.object, columns);
  }
  return patched;
}

[[noreturn]] void RefuseSystemRelation(const SystemRelation& relation) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                  ERR_MSG("permission denied: \"", relation.object->header.name,
                          "\" is a system catalog"));
}

duckdb::PhysicalOperator& PlanInsert(duckdb::ClientContext& context,
                                     duckdb::PhysicalPlanGenerator& planner,
                                     const catalog::Object& table,
                                     duckdb::LogicalInsert& insert,
                                     duckdb::PhysicalOperator& child) {
  if (insert.action_type == duckdb::OnConflictAction::THROW) {
    auto& result = planner.Make<SereneDBSearchInsert>(
      table, RowRules{context, table}, std::move(insert.types),
      insert.estimated_cardinality, insert.return_chunk);
    result.children.emplace_back(child);
    ShareScanPayloads(child);
    return result;
  }
  const auto row = RowOf(table.As<catalog::TableDefinition>());
  std::vector<ColumnId> target;
  target.reserve(insert.on_conflict_filter.size());
  for (duckdb::column_t i = 0; i != row.size(); ++i) {
    if (insert.on_conflict_filter.contains(i)) {
      target.push_back(row[i]->storage);
    }
  }
  const bool replace =
    insert.action_type == duckdb::OnConflictAction::REPLACE;
  const bool in_place = replace && insert.replace_in_place;
  std::vector<PatchedColumn> patched;
  if (in_place) {
    patched.reserve(insert.set_columns.size());
    for (const auto index : insert.set_columns) {
      const auto& column = *row[index.index];
      patched.emplace_back(column.storage, column.type, index.index,
                           column.name);
    }
  }
  auto rules = replace ? RowRules{context, table, insert.set_columns}
                       : RowRules{context, table};
  auto& result = planner.Make<SereneDBSearchUpsert>(
    table, std::move(rules), std::move(insert.types),
    insert.estimated_cardinality, insert.return_chunk, replace, in_place,
    std::move(target), std::move(patched));
  result.children.emplace_back(child);
  return result;
}

duckdb::PhysicalOperator& PlanUpdate(duckdb::ClientContext& context,
                                     duckdb::PhysicalPlanGenerator& planner,
                                     const catalog::Object& table,
                                     duckdb::LogicalUpdate& update,
                                     duckdb::PhysicalOperator& child) {
  const auto assigned =
    std::span{update.columns}.first(update.update_column_count);
  auto& result = planner.Make<SereneDBSearchUpdate>(
    table, RowRules{context, table, assigned}, update, child);
  ShareScanPayloads(child);
  return result;
}

duckdb::PhysicalOperator& PlanTableWrite(duckdb::ClientContext& context,
                                         duckdb::PhysicalPlanGenerator& planner,
                                         const LocalRelation& relation,
                                         duckdb::LogicalOperator& write,
                                         duckdb::PhysicalOperator& child) {
  const auto& table = *relation.object;
  if (!context.View().Find(table.header.oid)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
      ERR_MSG("cannot write to foreign table \"", table.header.name, "\""),
      ERR_DETAIL("Its server reads the directory of another instance."));
  }
  switch (write.type) {
    case duckdb::LogicalOperatorType::LOGICAL_INSERT:
      return PlanInsert(context, planner, table,
                        write.Cast<duckdb::LogicalInsert>(), child);
    case duckdb::LogicalOperatorType::LOGICAL_UPDATE:
      return PlanUpdate(context, planner, table,
                        write.Cast<duckdb::LogicalUpdate>(), child);
    case duckdb::LogicalOperatorType::LOGICAL_DELETE:
      return planner.Make<SereneDBSearchDelete>(
        table, write.Cast<duckdb::LogicalDelete>(), child);
    default:
      SDB_UNREACHABLE();
  }
}

std::vector<std::unique_ptr<duckdb::Expression>> RowIdReferences(
  const duckdb::LogicalMergeInto& merge,
  const duckdb::PhysicalOperator& input) {
  std::vector<std::unique_ptr<duckdb::Expression>> result;
  result.reserve(input.types.size() - merge.row_id_start);
  for (auto i = merge.row_id_start; i != input.types.size(); ++i) {
    result.push_back(
      std::make_unique<duckdb::BoundReferenceExpression>(input.types[i], i));
  }
  return result;
}

std::vector<std::unique_ptr<duckdb::Expression>> CopyOf(
  std::span<const std::unique_ptr<duckdb::Expression>> expressions) {
  std::vector<std::unique_ptr<duckdb::Expression>> result;
  result.reserve(expressions.size());
  for (const auto& expression : expressions) {
    result.push_back(expression->Copy());
  }
  return result;
}

std::unique_ptr<duckdb::MergeIntoOperator> PlanMergeAction(
  duckdb::ClientContext& context, duckdb::PhysicalPlanGenerator& planner,
  duckdb::LogicalMergeInto& merge, duckdb::PhysicalOperator& input,
  std::span<const duckdb::LogicalType* const> row_types,
  duckdb::MergeActionCondition condition,
  duckdb::BoundMergeIntoAction& action) {
  auto result = std::make_unique<duckdb::MergeIntoOperator>();
  result->action_type = action.action_type;
  result->condition = std::move(action.condition);
  result->on_conflict_update = action.on_conflict_update;
  const auto cast_to = [&](std::unique_ptr<duckdb::Expression>& value,
                           duckdb::idx_t in_row) {
    value = duckdb::BoundCastExpression::AddCastToType(
      context, std::move(value), *row_types[in_row]);
  };
  const auto plan = [&](duckdb::LogicalOperator& write,
                        duckdb::PhysicalOperator& source) {
    write.estimated_cardinality = merge.estimated_cardinality;
    write.ResolveOperatorTypes();
    result->op = PlanWrite(context, planner, merge.relation, write, source);
  };
  switch (action.action_type) {
    case duckdb::MergeActionType::MERGE_UPDATE: {
      duckdb::LogicalUpdate update{merge.relation};
      update.expressions.reserve(action.expressions.size());
      result->expressions.reserve(action.expressions.size() +
                                  input.types.size() - merge.row_id_start);
      for (size_t i = 0; i != action.expressions.size(); ++i) {
        auto& value = action.expressions[i];
        cast_to(value, action.columns[i].index);
        update.expressions.push_back(
          std::make_unique<duckdb::BoundReferenceExpression>(
            value->GetReturnType(), i));
        result->expressions.push_back(std::move(value));
      }
      absl::c_move(RowIdReferences(merge, input),
                   std::back_inserter(result->expressions));
      auto& source = PlanMergeActionSource(planner, input, condition, *result);
      update.columns = std::move(action.columns);
      update.return_chunk = merge.return_chunk;
      update.update_is_del_and_insert = action.update_is_del_and_insert;
      update.update_column_count = action.update_column_count;
      update.bound_defaults = CopyOf(merge.bound_defaults);
      plan(update, source);
      break;
    }
    case duckdb::MergeActionType::MERGE_DELETE: {
      auto& source = PlanMergeActionSource(planner, input, condition, *result);
      duckdb::LogicalDelete del{merge.relation, duckdb::TableIndex{0}};
      del.expressions = RowIdReferences(merge, input);
      del.return_chunk = merge.return_chunk;
      del.return_columns.reserve(merge.delete_return_columns.size());
      for (const auto column : merge.delete_return_columns) {
        if (column == duckdb::DConstants::INVALID_INDEX) {
          del.return_columns.push_back(column);
          continue;
        }
        del.return_columns.push_back(del.expressions.size());
        del.expressions.push_back(
          std::make_unique<duckdb::BoundReferenceExpression>(
            input.types[column], column));
      }
      plan(del, source);
      break;
    }
    case duckdb::MergeActionType::MERGE_INSERT: {
      for (size_t i = 0; i != action.expressions.size(); ++i) {
        cast_to(action.expressions[i], i);
      }
      result->expressions = std::move(action.expressions);
      auto& source = PlanMergeActionSource(planner, input, condition, *result);
      duckdb::LogicalInsert insert{merge.relation, duckdb::TableIndex{0}};
      insert.return_chunk = merge.return_chunk;
      insert.bound_defaults = CopyOf(merge.bound_defaults);
      plan(insert, source);
      if (std::holds_alternative<LocalRelation>(merge.relation)) {
        result->op->Cast<SereneDBSearchInsert>().MarkMergeInsert(
          action.on_conflict_update ? search::KeyConflict::UpsertUpdate
                                    : search::KeyConflict::Upsert);
      }
      break;
    }
    case duckdb::MergeActionType::MERGE_ERROR:
      result->expressions = std::move(action.expressions);
      break;
    case duckdb::MergeActionType::MERGE_DO_NOTHING:
      break;
  }
  return result;
}

}  // namespace

std::string_view NameOf(const catalog::Relation& relation) noexcept {
  return std::visit(absl::Overload{
                      [](const RemoteRelation& remote) -> std::string_view {
                        return remote.object->path.back();
                      },
                      [](const auto& ours) -> std::string_view {
                        return ours.object->header.name;
                      },
                    },
                    relation);
}

std::vector<RelationColumn> ColumnsOf(duckdb::ClientContext& context,
                                      const catalog::Relation& relation) {
  const auto of_view = [&](const catalog::Object& view) {
    return ViewColumns(duckdb::Binder::ColumnsOfView(context, view));
  };
  return std::visit(
    absl::Overload{
      [&](const LocalRelation& local) {
        const auto* table = TableOf(local);
        return table ? TableColumns(table->columns, table->constraints)
                     : of_view(HostOf(local));
      },
      [](const RemoteRelation& remote) {
        return RemoteColumns(remote.object->columns);
      },
      [&](const SystemRelation& system) {
        const auto* table =
          system.object->If<catalog::SystemTableDefinition>();
        return table ? TableColumns(table->columns, {})
                     : of_view(*system.object);
      },
    },
    relation);
}

RelationScan ScanOf(duckdb::ClientContext& context,
                    const catalog::Relation& relation,
                    const duckdb::BoundAtClause* at) {
  const auto refuse_at = [&] {
    if (at) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("time travel queries on \"", NameOf(relation),
                              "\" are not supported"));
    }
  };
  return std::visit(
    absl::Overload{
      [&](const LocalRelation& local) {
        refuse_at();
        return RelationScan{
          .function = CreateIResearchScanFunction(),
          .bind_data = BindScan(context, *local.version, *local.object),
        };
      },
      [&](const RemoteRelation& remote) {
        return catalog::ScanRemote(context, remote, at);
      },
      [&](const SystemRelation& system) {
        refuse_at();
        return pg::ScanOf(system);
      },
    },
    relation);
}

duckdb::virtual_column_map_t TableVirtualColumns() {
  duckdb::virtual_column_map_t result;
  result.reserve(7);
  const auto add = [&](duckdb::column_t column, std::string_view name,
                       duckdb::LogicalType type) {
    result.try_emplace(column, duckdb::Identifier{name}, std::move(type));
  };
  add(kColumnIdentifierTableOid, "tableoid", duckdb::LogicalType::BIGINT);
  add(kColumnIdentifierDocAddress, "rowid", duckdb::LogicalType::ROW_TYPE);
  add(duckdb::COLUMN_IDENTIFIER_CTID, "ctid", irs::pg::TID());
  add(duckdb::COLUMN_IDENTIFIER_XMIN, "xmin", irs::pg::XID());
  add(duckdb::COLUMN_IDENTIFIER_XMAX, "xmax", irs::pg::XID());
  add(duckdb::COLUMN_IDENTIFIER_CMIN, "cmin", irs::pg::CID());
  add(duckdb::COLUMN_IDENTIFIER_CMAX, "cmax", irs::pg::CID());
  return result;
}

duckdb::virtual_column_map_t VirtualColumnsOf(
  const catalog::Relation& relation) {
  return std::visit(absl::Overload{
                      [](const LocalRelation&) { return TableVirtualColumns(); },
                      [](const RemoteRelation& remote) {
                        return remote.object->virtual_columns;
                      },
                      [](const SystemRelation&) {
                        return pg::SystemVirtualColumns();
                      },
                    },
                    relation);
}

std::vector<duckdb::column_t> RowIdOf(const catalog::Relation& relation) {
  using Columns = std::vector<duckdb::column_t>;
  return std::visit(
    absl::Overload{
      [](const LocalRelation&) { return Columns{kColumnIdentifierDocAddress}; },
      [](const RemoteRelation& remote) { return remote.object->row_id_columns; },
      [](const SystemRelation&) { return Columns{}; },
    },
    relation);
}

std::unique_ptr<duckdb::BaseStatistics> StatisticsOf(
  duckdb::ClientContext& context, const catalog::Relation& relation,
  uint32_t column) {
  using Statistics = std::unique_ptr<duckdb::BaseStatistics>;
  return std::visit(
    absl::Overload{
      [&](const LocalRelation& local) -> Statistics {
        const auto* table = TableOf(local);
        if (!table ||
            table->columns[column].content ==
              catalog::Column::Content::Virtual) {
          return nullptr;
        }
        const auto* statistics = context.Transaction()
                                   .Writes()
                                   .Read(context, StoreOf(local))
                                   .version->ColumnStats(
                                     table->columns[column].storage);
        return statistics ? statistics->ToUnique() : nullptr;
      },
      [](const auto&) -> Statistics { return nullptr; },
    },
    relation);
}

std::optional<uint64_t> RowsOf(duckdb::ClientContext& context,
                               const catalog::Relation& relation) {
  using Rows = std::optional<uint64_t>;
  return std::visit(
    absl::Overload{
      [&](const LocalRelation& local) -> Rows {
        return context.Transaction()
          .Writes()
          .Read(context, StoreOf(local))
          .version->LiveDocs();
      },
      [](const RemoteRelation& remote) -> Rows { return remote.object->rows; },
      [](const SystemRelation&) -> Rows { return std::nullopt; },
    },
    relation);
}

std::vector<RelationKey> KeysOf(const catalog::Relation& relation) {
  using Keys = std::vector<RelationKey>;
  return std::visit(
    absl::Overload{
      [](const LocalRelation& local) { return KeysOfTable(local); },
      [](const RemoteRelation& remote) {
        Keys keys;
        keys.reserve(remote.object->keys.size());
        for (const auto& columns : remote.object->keys) {
          keys.push_back({.columns = columns, .primary = keys.empty()});
        }
        return keys;
      },
      [](const SystemRelation&) { return Keys{}; },
    },
    relation);
}

std::vector<catalog::ObjectPtr> TriggersOf(const catalog::Relation& relation) {
  std::vector<catalog::ObjectPtr> result;
  if (const auto* local = std::get_if<LocalRelation>(&relation)) {
    local->version->ForEachIn(
      local->object->header.oid, catalog::NameSet::Triggers,
      [&](std::string_view, const catalog::ObjectPtr& trigger) {
        result.push_back(trigger);
      });
  }
  return result;
}

std::vector<catalog::ObjectPtr> ReferencingOf(
  const catalog::Relation& relation) {
  std::vector<catalog::ObjectPtr> result;
  const auto* local = std::get_if<LocalRelation>(&relation);
  if (!local) {
    return result;
  }
  const auto table = local->object->header.oid;
  local->version->ForEachReference(
    table, [&](const catalog::ReferenceKey& reference) {
      if (reference.kind != Kind::Table || reference.object == table ||
          (!result.empty() &&
           result.back()->header.oid == reference.object)) {
        return;
      }
      const auto& referencing = local->version->Find(reference.object);
      if (absl::c_any_of(
            referencing->As<catalog::TableDefinition>().constraints,
            [&](const catalog::Constraint& constraint) {
              return constraint.type == catalog::Constraint::Type::Foreign &&
                     constraint.referenced_table == table;
            })) {
        result.push_back(referencing);
      }
    });
  return result;
}

std::vector<duckdb::ColumnSegmentInfo> SegmentsOf(
  duckdb::ClientContext& context, const catalog::Relation& relation,
  bool details) {
  const auto* local = std::get_if<LocalRelation>(&relation);
  if (!local) {
    return {};
  }
  return SegmentsOf(*context.Transaction()
                       .Writes()
                       .Read(context, StoreOf(*local))
                       .version,
                    ColumnsOf(context, relation), details);
}

bool UpdatesInPlace(duckdb::ClientContext& context,
                    const catalog::Relation& relation,
                    std::span<const duckdb::PhysicalIndex> columns) {
  return std::visit(
    absl::Overload{
      [&](const LocalRelation& local) {
        return PatchesColumns(context, local, columns);
      },
      [](const RemoteRelation& remote) {
        return !catalog::SourceKindOf(*remote.server).update_needs_whole_row;
      },
      [](const SystemRelation&) { return true; },
    },
    relation);
}

ConflictReplace ReplaceOnConflict(
  duckdb::ClientContext& context, const catalog::Relation& relation,
  const irs::containers::NodeHashSet<duckdb::column_t>& key,
  std::span<const duckdb::PhysicalIndex> columns) {
  const auto* local = std::get_if<LocalRelation>(&relation);
  if (!local) {
    return {};
  }
  const auto row = RowOf(local->object->As<catalog::TableDefinition>());
  return {
    .in_place = PatchesColumns(context, *local, columns),
    .exact_key = absl::c_all_of(
      key,
      [&](duckdb::column_t column) { return ExactKeyType(row[column]->type); }),
  };
}

std::unique_ptr<duckdb::RowIdSet> MatchedRowsOf(
  duckdb::ClientContext& context, catalog::Oid table,
  std::vector<duckdb::LogicalType> row_id) {
  if (table == 0) {
    return std::make_unique<duckdb::LockedRowIdSet>(context, std::move(row_id));
  }
  const auto& object = context.View().Get(table);
  auto& writes = context.Transaction().Writes();
  auto store = std::static_pointer_cast<search::Store>(object.running);
  writes.RegisterWriter(store, object);
  return std::make_unique<RowPositionSet>(
    writes.PinnedVersion(context, *store).Segments());
}

duckdb::PhysicalOperator& PlanWrite(duckdb::ClientContext& context,
                                    duckdb::PhysicalPlanGenerator& planner,
                                    const catalog::Relation& relation,
                                    duckdb::LogicalOperator& write,
                                    duckdb::PhysicalOperator& child) {
  return std::visit(
    absl::Overload{
      [&](const LocalRelation& local) -> duckdb::PhysicalOperator& {
        return PlanTableWrite(context, planner, local, write, child);
      },
      [&](const RemoteRelation& remote) -> duckdb::PhysicalOperator& {
        return catalog::WriteRemote(context, planner, remote, write, child);
      },
      [](const SystemRelation& system) -> duckdb::PhysicalOperator& {
        RefuseSystemRelation(system);
      },
    },
    relation);
}

duckdb::PhysicalOperator& PlanMerge(duckdb::ClientContext& context,
                                    duckdb::PhysicalPlanGenerator& planner,
                                    duckdb::LogicalMergeInto& merge,
                                    duckdb::PhysicalOperator& child) {
  const auto columns = ColumnsOf(context, merge.relation);
  std::vector<const duckdb::LogicalType*> row_types;
  row_types.reserve(columns.size());
  for (const auto& column : columns) {
    if (column.in_row != RelationColumn::kNotInRow) {
      row_types.push_back(column.type);
    }
  }
  std::map<duckdb::MergeActionCondition,
           std::vector<std::unique_ptr<duckdb::MergeIntoOperator>>>
    actions;
  size_t appends = 0;
  for (auto& [condition, merge_actions] : merge.actions) {
    auto& planned = actions[condition];
    planned.reserve(merge_actions.size());
    for (auto& action : merge_actions) {
      using enum duckdb::MergeActionType;
      appends +=
        action->action_type == MERGE_INSERT ||
        (action->action_type == MERGE_UPDATE && action->update_is_del_and_insert);
      planned.push_back(PlanMergeAction(context, planner, merge, child,
                                        row_types, condition, *action));
    }
  }
  const bool serialize = appends > 1;
  const auto* local = std::get_if<LocalRelation>(&merge.relation);
  return planner.Make<duckdb::PhysicalMergeInto>(
    std::move(merge.types), child, std::move(actions), merge.row_id_start,
    merge.source_marker, !serialize && !merge.return_chunk, merge.return_chunk,
    serialize, local ? local->object->header.oid : catalog::Oid{0});
}

}  // namespace sdb::connector
