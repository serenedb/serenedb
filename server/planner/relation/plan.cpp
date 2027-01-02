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

#include "server/planner/relation/plan.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>

#include <map>
#include <ranges>
#include <type_traits>
#include <utility>
#include <variant>

#include "iresearch/formats/column/patch.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/system/scan_function.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/execution/dml/delete.hpp"
#include "server/execution/dml/insert.hpp"
#include "server/execution/dml/merge_into.hpp"
#include "server/execution/dml/row_checks.hpp"
#include "server/execution/dml/update.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/operator/delete.hpp"
#include "server/planner/operator/insert.hpp"
#include "server/planner/operator/update.hpp"
#include "server/remote/plan.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"
#include "server/storage/keys/table_keys.hpp"
#include "server/storage/row_position_deduplicator.hpp"
#include "server/storage/segment_info.hpp"
#include "server/storage/store.hpp"
#include "server/storage/writes.hpp"

namespace sdb::connector {
namespace {

using catalog::Kind;
using catalog::LocalRelation;
using catalog::RemoteRelation;
using catalog::SystemRelation;

bool HasRows(const catalog::Relation& relation) noexcept {
  switch (KindOf(relation)) {
    case Kind::Sequence:
    case Kind::Type:
      return false;
    case Kind::Index: {
      const auto* local = std::get_if<LocalRelation>(&relation);
      return local && local->part == 0;
    }
    default:
      return true;
  }
}

const catalog::Object& HostOf(const LocalRelation& relation) {
  const auto& object = *relation.object;
  return object.header.kind == Kind::Index
           ? *relation.version->Find(object.header.parent)
           : object;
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

std::vector<RelationColumn> TableColumns(
  std::span<const catalog::Column> columns,
  std::span<const catalog::Constraint> constraints) {
  const NotNullColumns required{constraints};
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
      .identity = column.identity,
      .generated = column.IsGenerated(),
      .not_null = required.Has(column.oid),
    });
  }
  return result;
}

template<typename Column>
std::vector<RelationColumn> ColumnsInOrder(std::span<const Column> columns) {
  std::vector<RelationColumn> result;
  result.reserve(columns.size());
  for (const auto& column : columns) {
    const auto position = static_cast<uint32_t>(result.size());
    result.push_back({
      .name = column.name,
      .type = &column.type,
      .storage = position,
      .in_row = position,
    });
    if constexpr (std::is_same_v<Column, catalog::ViewColumn>) {
      result.back().oid = column.oid;
    } else {
      result.back().generated = column.generated;
      result.back().not_null = column.not_null;
    }
  }
  return result;
}

RelationKey KeyOf(const catalog::TableDefinition& table,
                  const catalog::Constraint& constraint) {
  RelationKey key{
    .constraint = constraint.oid,
    .primary = constraint.type == catalog::Constraint::Type::Primary,
    .deferrable = constraint.IsDeferrable(),
  };
  key.columns.reserve(constraint.columns.size());
  for (const auto column : constraint.columns) {
    key.columns.push_back(PositionOf(table, column));
  }
  return key;
}

RelationKey KeyOf(const catalog::TableDefinition& table,
                  const catalog::Object& object) {
  const auto& index = object.As<catalog::IndexDefinition>();
  RelationKey key{
    .predicate = index.predicate.get(),
    .constraint = object.header.oid,
  };
  key.columns.reserve(index.keys.size());
  for (size_t i = 0; i != index.keys.size(); ++i) {
    const auto& part = index.keys[i];
    if (part.column != 0) {
      key.columns.push_back(PositionOf(table, part.column));
    } else {
      key.computed.push_back({
        .expression = part.expression.get(),
        .type = &index.form->keys[i].type,
      });
    }
  }
  return key;
}

std::vector<RelationKey> KeysOfTable(const LocalRelation& relation) {
  std::vector<RelationKey> result;
  const auto* table = TableOf(relation);
  if (!table) {
    return result;
  }
  for (const auto& constraint : table->constraints) {
    if (constraint.IsKey()) {
      result.push_back(KeyOf(*table, constraint));
    }
  }
  relation.version->ForEachIndex(
    HostOf(relation).header.oid, [&](const catalog::Object& object) {
      const auto& index = object.As<catalog::IndexDefinition>();
      if (index.unique && !index.predicate &&
          absl::c_all_of(index.keys, [](const catalog::IndexKey& key) {
            return key.column != 0;
          })) {
        result.push_back(KeyOf(*table, object));
      }
    });
  return result;
}

bool ExactKeyType(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::VARCHAR:
      return duckdb::StringType::GetCollation(type).empty();
    case duckdb::LogicalTypeId::BOOLEAN:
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
      return type.IsIntegral();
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
  std::vector<catalog::Oid> sorted_by;
  for (const auto& key : table.sort) {
    sorted_by.append_range(
      std::views::as_rvalue(catalog::UsesOf(*key.expression)));
  }
  const auto row = RowOf(table);
  const auto layout = StoreOf(local).CurrentLayout();
  const auto patched =
    absl::c_all_of(columns, [&](const duckdb::PhysicalIndex& index) {
      const auto& column = *row[index.index];
      return irs::ColumnPatch::Patchable(column.type) &&
             !column.type.ContainsDomain() &&
             !layout->ReadsColumn(column.storage) &&
             !absl::c_linear_search(sorted_by, column.oid);
    });
  if (auto* uses = patched ? ConnectionContext::Get(context).Uses() : nullptr) {
    uses->NoteWrittenInPlace(*local.object, columns);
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
  const auto* scope = insert.scope.get();
  const auto order =
    PlanInsertOrder(context, child, table.As<catalog::TableDefinition>());
  if (insert.action_type == duckdb::OnConflictAction::THROW) {
    auto& result = planner.Make<SereneDBSearchInsert>(
      table, RowRules{context, scope, table}, std::move(insert.types),
      insert.estimated_cardinality, insert.return_chunk, order,
      insert.row_id_handling);
    irs::utils::downCast<SereneDBSearchInsert>(result).Return(insert);
    result.children.emplace_back(child);
    ShareScanPayloads(child);
    return result;
  }
  const bool replace = insert.action_type == duckdb::OnConflictAction::REPLACE;
  const bool in_place = replace && insert.replace_in_place;
  std::vector<PatchedColumn> patched;
  if (in_place) {
    const auto row = RowOf(table.As<catalog::TableDefinition>());
    patched.reserve(insert.set_columns.size());
    for (const auto index : insert.set_columns) {
      const auto& column = *row[index.index];
      patched.emplace_back(column.storage, column.type, index.index,
                           column.name);
    }
  }
  auto rules = replace ? RowRules{context, scope, table, insert.set_columns}
                       : RowRules{context, scope, table};
  auto& result = planner.Make<SereneDBSearchUpsert>(
    table, std::move(rules), std::move(insert.types),
    insert.estimated_cardinality, insert.return_chunk, order,
    insert.row_id_handling, replace, in_place,
    std::move(insert.conflict_target), std::move(patched));
  irs::utils::downCast<SereneDBSearchInsert>(result).Return(insert);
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
    table, RowRules{context, update.scope.get(), table, assigned}, update,
    child);
  ShareScanPayloads(child);
  return result;
}

duckdb::PhysicalOperator& PlanTableWrite(duckdb::ClientContext& context,
                                         duckdb::PhysicalPlanGenerator& planner,
                                         const LocalRelation& relation,
                                         duckdb::LogicalOperator& write,
                                         duckdb::PhysicalOperator& child) {
  const auto& table = *relation.object;
  if (relation.directory) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
      ERR_MSG("cannot write to foreign table \"", table.header.name, "\""),
      ERR_DETAIL("Its server reads the directory of another instance."));
  }
  switch (write.type) {
    case duckdb::LogicalOperatorType::LOGICAL_INSERT:
      return PlanInsert(context, planner, table,
                        irs::utils::downCast<duckdb::LogicalInsert>(write),
                        child);
    case duckdb::LogicalOperatorType::LOGICAL_UPDATE:
      return PlanUpdate(context, planner, table,
                        irs::utils::downCast<duckdb::LogicalUpdate>(write),
                        child);
    case duckdb::LogicalOperatorType::LOGICAL_DELETE:
      return planner.Make<SereneDBSearchDelete>(
        table, irs::utils::downCast<duckdb::LogicalDelete>(write), child);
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

std::vector<std::unique_ptr<duckdb::Expression>> PassedReferences(
  const duckdb::LogicalMergeInto& merge) {
  std::vector<std::unique_ptr<duckdb::Expression>> result;
  result.reserve(merge.passed.size());
  for (const auto& type : merge.passed) {
    result.push_back(std::make_unique<duckdb::BoundReferenceExpression>(
      type, merge.passed_start + result.size()));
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
  result->shared = std::move(action.shared);
  const auto cast_to = [&](std::unique_ptr<duckdb::Expression>& value,
                           duckdb::idx_t in_row) {
    value = duckdb::BoundCastExpression::AddCastToType(
      context, std::move(value), *row_types[in_row]);
  };
  const auto carry =
    [&](std::vector<std::unique_ptr<duckdb::Expression>> columns) {
      if (!result->shared.empty()) {
        for (auto& column : columns) {
          auto carried = std::make_unique<duckdb::BoundReferenceExpression>(
            column->GetReturnType(), result->shared.size());
          result->shared.push_back(std::exchange(column, std::move(carried)));
        }
      }
      result->expressions.append_range(std::views::as_rvalue(columns));
    };
  const auto plan = [&](duckdb::LogicalWrite& write,
                        duckdb::PhysicalOperator& source) {
    write.return_chunk = merge.return_chunk;
    write.passed = merge.passed;
    write.estimated_cardinality = merge.estimated_cardinality;
    write.ResolveOperatorTypes();
    result->op = PlanWrite(context, planner, merge.relation, write, source);
  };
  switch (action.action_type) {
    case duckdb::MergeActionType::MERGE_UPDATE: {
      duckdb::LogicalUpdate update{merge.relation, merge.scope};
      update.expressions.reserve(action.expressions.size());
      result->expressions.reserve(action.expressions.size() +
                                  input.types.size() - merge.row_id_start);
      for (size_t i = 0; i != action.expressions.size(); ++i) {
        auto& value = action.expressions[i];
        if (value->GetExpressionType() ==
            duckdb::ExpressionType::VALUE_DEFAULT) {
          update.expressions.push_back(std::move(value));
          continue;
        }
        cast_to(value, action.columns[i].index);
        update.expressions.push_back(
          std::make_unique<duckdb::BoundReferenceExpression>(
            value->GetReturnType(), result->expressions.size()));
        result->expressions.push_back(std::move(value));
      }
      for (size_t i = 0; i != merge.passed.size(); ++i) {
        update.expressions.push_back(
          std::make_unique<duckdb::BoundReferenceExpression>(
            merge.passed[i], result->expressions.size() + i));
      }
      carry(PassedReferences(merge));
      carry(RowIdReferences(merge, input));
      auto& source = PlanMergeActionSource(planner, input, condition, *result);
      update.columns = std::move(action.columns);
      update.row_id_handling = merge.row_id_handling;
      update.update_is_del_and_insert = action.update_is_del_and_insert;
      update.update_column_count = action.update_column_count;
      plan(update, source);
      break;
    }
    case duckdb::MergeActionType::MERGE_DELETE: {
      auto& source = PlanMergeActionSource(planner, input, condition, *result);
      duckdb::LogicalDelete del{merge.relation, merge.scope,
                                duckdb::TableIndex{0}};
      del.expressions = RowIdReferences(merge, input);
      del.row_id_handling = merge.row_id_handling;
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
      absl::c_move(PassedReferences(merge),
                   std::back_inserter(del.expressions));
      plan(del, source);
      break;
    }
    case duckdb::MergeActionType::MERGE_INSERT: {
      for (size_t i = 0; i != action.expressions.size(); ++i) {
        cast_to(action.expressions[i],
                action.columns.empty() ? i : action.columns[i].index);
      }
      result->expressions = std::move(action.expressions);
      carry(PassedReferences(merge));
      auto& source = PlanMergeActionSource(planner, input, condition, *result);
      duckdb::LogicalInsert insert{merge.relation, merge.scope,
                                   duckdb::TableIndex{0}};
      insert.columns = std::move(action.columns);
      insert.row_id_handling = merge.row_id_handling;
      plan(insert, source);
      if (std::holds_alternative<LocalRelation>(merge.relation)) {
        auto& inserts = irs::utils::downCast<SereneDBSearchInsert>(*result->op);
        inserts.MarkMergeInsert();
        if (action.on_conflict_update) {
          inserts.MarkUpserted(merge.conflict_target);
        }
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

const catalog::TableDefinition* TableOf(const LocalRelation& relation) {
  return HostOf(relation).If<catalog::TableDefinition>();
}

uint32_t PositionOf(const catalog::TableDefinition& table, catalog::Oid oid) {
  const auto* column = ColumnOf(table, oid);
  SDB_ASSERT(column);
  return static_cast<uint32_t>(column - table.columns.data());
}

std::string_view NameOf(const catalog::Relation& relation) noexcept {
  return std::visit(
    absl::Overload{
      [](const LocalRelation& local) -> std::string_view {
        if (local.part == 0) {
          return local.object->header.name;
        }
        const auto& constraints =
          local.object->As<catalog::TableDefinition>().constraints;
        return absl::c_find_if(constraints,
                               [&](const auto& constraint) {
                                 return constraint.index == local.part;
                               })
          ->name;
      },
      [](const RemoteRelation& remote) -> std::string_view {
        return remote.object->path.back();
      },
      [](const SystemRelation& system) -> std::string_view {
        return system.object->header.name;
      },
    },
    relation);
}

Kind KindOf(const catalog::Relation& relation) noexcept {
  return std::visit(
    absl::Overload{
      [](const LocalRelation& local) {
        return local.part == 0 ? local.object->header.kind : Kind::Index;
      },
      [](const RemoteRelation& remote) {
        const auto& object = *remote.object;
        if (object.kind == catalog::RemoteKind::Index) {
          return Kind::Index;
        }
        return object.text.empty() && object.refused.empty() ? Kind::Table
                                                             : Kind::View;
      },
      [](const SystemRelation& system) { return system.object->header.kind; },
    },
    relation);
}

std::vector<RelationColumn> ColumnsOf(duckdb::ClientContext& context,
                                      const catalog::Relation& relation) {
  if (!HasRows(relation)) {
    catalog::ThrowCannotOpen(NameOf(relation), KindOf(relation));
  }
  return std::visit(
    absl::Overload{
      [&](const LocalRelation& local) {
        if (const auto* table = TableOf(local)) {
          return TableColumns(table->columns, table->constraints);
        }
        return ColumnsInOrder(
          duckdb::Binder::ColumnsOfView(context, HostOf(local)));
      },
      [](const RemoteRelation& remote) {
        return ColumnsInOrder(std::span{remote.object->columns});
      },
      [&](const SystemRelation& system) {
        const auto* table = system.object->If<catalog::SystemTableDefinition>();
        if (!table) {
          return ColumnsInOrder(
            duckdb::Binder::ColumnsOfView(context, *system.object));
        }
        auto columns = TableColumns(table->columns, {});
        const auto sql = pg::TableOf(*table).Sql().columns;
        for (size_t i = 0; i != columns.size(); ++i) {
          columns[i].not_null = sql[i].not_null;
        }
        return columns;
      },
    },
    relation);
}

RelationScan ScanOf(duckdb::ClientContext& context,
                    const catalog::Relation& relation,
                    const duckdb::BoundAtClause* at) {
  SDB_ASSERT(HasRows(relation));
  SDB_ASSERT(!at || std::holds_alternative<RemoteRelation>(relation));
  return std::visit(
    absl::Overload{
      [&](const LocalRelation& local) {
        auto bound = BindScan(context, local);
        RelationScan scan{.function = CreateIResearchScanFunction()};
        if (const auto& view = bound->view;
            view && view->fast_path && !view->fast_path->args.empty()) {
          scan.files_of_view =
            duckdb::StringValue::Get(view->fast_path->args.front());
        }
        scan.bind_data = std::move(bound);
        if (TableOf(local) &&
            duckdb::Settings::Get<duckdb::PreserveInsertionOrderSetting>(
              context)) {
          scan.function.order_preservation_type =
            duckdb::OrderPreservationType::INSERTION_ORDER;
        }
        return scan;
      },
      [&](const RemoteRelation& remote) {
        return catalog::ScanRemote(context, remote, at);
      },
      [&](const SystemRelation& system) { return pg::ScanOf(context, system); },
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
  add(kColumnIdentifierRowId, "rowid", duckdb::LogicalType::ROW_TYPE);
  add(duckdb::COLUMN_IDENTIFIER_CTID, "ctid", irs::pg::TID());
  add(duckdb::COLUMN_IDENTIFIER_XMIN, "xmin", irs::pg::XID());
  add(duckdb::COLUMN_IDENTIFIER_XMAX, "xmax", irs::pg::XID());
  add(duckdb::COLUMN_IDENTIFIER_CMIN, "cmin", irs::pg::CID());
  add(duckdb::COLUMN_IDENTIFIER_CMAX, "cmax", irs::pg::CID());
  return result;
}

duckdb::virtual_column_map_t VirtualColumnsOf(
  const catalog::Relation& relation) {
  return std::visit(
    absl::Overload{
      [](const LocalRelation&) { return TableVirtualColumns(); },
      [](const RemoteRelation& remote) {
        return remote.object->virtual_columns;
      },
      [](const SystemRelation&) { return pg::SystemVirtualColumns(); },
    },
    relation);
}

std::vector<duckdb::column_t> RowIdOf(const catalog::Relation& relation) {
  using Columns = std::vector<duckdb::column_t>;
  return std::visit(
    absl::Overload{
      [](const LocalRelation&) { return Columns{kColumnIdentifierRowId}; },
      [](const RemoteRelation& remote) {
        return remote.object->row_id_columns;
      },
      [](const SystemRelation&) { return Columns{}; },
    },
    relation);
}

std::vector<duckdb::column_t> RowAddressOf(const catalog::Relation& relation) {
  if (std::holds_alternative<LocalRelation>(relation)) {
    return {kColumnIdentifierDocAddress};
  }
  return RowIdOf(relation);
}

std::optional<uint64_t> RowsOf(duckdb::ClientContext& context,
                               const catalog::Relation& relation) {
  using Rows = std::optional<uint64_t>;
  return std::visit(
    absl::Overload{
      [&](const LocalRelation& local) -> Rows {
        return ConnectionContext::Get(context)
          .Transaction()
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
          keys.push_back({
            .columns = columns,
            .primary = remote.object->primary_key && keys.empty(),
          });
        }
        return keys;
      },
      [](const SystemRelation&) { return Keys{}; },
    },
    relation);
}

std::vector<RelationKey> ArbitersOf(duckdb::ClientContext& context,
                                    const catalog::CatalogView& view,
                                    const catalog::Object& table,
                                    const search::ConflictTarget& target) {
  const auto& definition = table.As<catalog::TableDefinition>();
  std::vector<RelationKey> result;
  for (const auto& key : search::ConflictKeys(context, view, table, target)) {
    result.push_back(key.index ? KeyOf(definition, *key.index)
                               : KeyOf(definition, *key.constraint));
  }
  return result;
}

std::vector<const catalog::Object*> TriggersOf(
  const catalog::Relation& relation) {
  std::vector<const catalog::Object*> result;
  if (const auto* local = std::get_if<LocalRelation>(&relation)) {
    local->version->ForEachIn(
      local->object->header.oid, catalog::NameSet::Triggers,
      [&](std::string_view, const catalog::ObjectPtr& trigger) {
        result.push_back(trigger.get());
      });
  }
  return result;
}

std::vector<duckdb::ColumnSegmentInfo> SegmentsOf(
  duckdb::ClientContext& context, const catalog::Relation& relation,
  bool details) {
  const auto* local = std::get_if<LocalRelation>(&relation);
  if (!local) {
    return {};
  }
  return SegmentsOf(*StoreOf(*local).State(), ColumnsOf(context, relation),
                    details);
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
  std::span<const uint32_t> key,
  std::span<const duckdb::PhysicalIndex> columns) {
  const auto* local = std::get_if<LocalRelation>(&relation);
  if (!local) {
    return {};
  }
  const auto& table = local->object->As<catalog::TableDefinition>();
  return {
    .in_place = PatchesColumns(context, *local, columns),
    .exact_key =
      absl::c_all_of(key,
                     [&](uint32_t column) {
                       return ExactKeyType(table.columns[column].type);
                     }),
  };
}

std::unique_ptr<const search::RowsRemovedByStatement> RemovedRowsOf(
  duckdb::ClientContext& context, catalog::Oid table) {
  if (table == 0) {
    return nullptr;
  }
  auto& connection = ConnectionContext::Get(context);
  auto store = std::static_pointer_cast<search::Store>(
    connection.View().Get(table).running);
  return connection.Transaction().Writes().RemovedByStatement(context, *store);
}

std::unique_ptr<duckdb::RowIdSet> MatchedRowsOf(
  duckdb::ClientContext& context, catalog::Oid table,
  std::vector<duckdb::LogicalType> row_id) {
  if (table == 0) {
    return std::make_unique<duckdb::LockedRowIdSet>(context, std::move(row_id));
  }
  const auto& object = ConnectionContext::Get(context).View().Get(table);
  auto& writes = ConnectionContext::Get(context).Transaction().Writes();
  auto store = std::static_pointer_cast<search::Store>(object.running);
  writes.RegisterWriter(store, object, false);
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
      appends += action->action_type == MERGE_INSERT ||
                 (action->action_type == MERGE_UPDATE &&
                  action->update_is_del_and_insert);
      planned.push_back(PlanMergeAction(context, planner, merge, child,
                                        row_types, condition, *action));
    }
  }
  const bool serialize = appends > 1;
  const auto* local = std::get_if<LocalRelation>(&merge.relation);
  return planner.Make<duckdb::PhysicalMergeInto>(
    std::move(merge.types), child, std::move(actions), merge.row_id_start,
    merge.source_marker, !serialize && !merge.return_chunk, merge.return_chunk,
    merge.passed.size(), serialize,
    local ? local->object->header.oid : catalog::Oid{0});
}

}  // namespace sdb::connector
