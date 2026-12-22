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

#include "connector/duckdb_physical_search_alter.h"

#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/planner/operator/logical_alter.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <memory>

#include "catalog/entry/search_table.h"
#include "connector/constraint_violations.h"
#include "pg/connection_context.h"
#include "search/row_constraints.h"
#include "search/store.h"
#include "search/writes.h"

namespace sdb::connector {
namespace {

using catalog::SearchTableEntry;

void NameCheckConstraint(const duckdb::TableCatalogEntry& table,
                         duckdb::Constraint& constraint) {
  auto definition =
    irs::utils::downCast<duckdb::CreateTableInfo>(table.GetInfo());
  definition->constraints.push_back(constraint.Copy());
  definition->NameConstraints();
  constraint.constraint_name = definition->constraints.back()->constraint_name;
}

const SearchTableEntry& TableToAlter(duckdb::ClientContext& context,
                                     const duckdb::AlterTableInfo& info) {
  return duckdb::Catalog::GetEntry<duckdb::TableCatalogEntry>(
           context, info.GetQualifiedName())
    .Cast<SearchTableEntry>();
}

class AlterGlobalState final : public duckdb::GlobalSinkState {
 public:
  AlterGlobalState(duckdb::ClientContext& context,
                   const SearchTableEntry& table,
                   const duckdb::AlterTableInfo& info,
                   const duckdb::Constraint& added)
    : _info{info},
      _added_constraint{
        table,
        duckdb::Binder::CreateTableBinder(context, table.ParentSchema(context))
          ->BindConstraint(added, table.name, table.GetColumns())} {}

  [[noreturn]] void ThrowViolation() const {
    _added_constraint.ThrowViolation();
  }

  void AddPendingCheck(duckdb::ClientContext& context) const {
    const auto& altered = TableToAlter(context, _info);
    const auto& added = *altered.GetConstraints().back();
    SDB_ASSERT(added.type == _added_constraint.Bound().type);
    ConnectionContext::Get(context).Transaction().SearchTxn().AddPendingCheck(
      altered, added.oid);
  }

 private:
  const duckdb::AlterTableInfo& _info;
  search::RowConstraint _added_constraint;
};

}  // namespace

std::unique_ptr<duckdb::LogicalOperator> BindConstraintAlter(
  duckdb::Binder& binder, const SearchTableEntry& table,
  std::unique_ptr<duckdb::AlterTableInfo> info) {
  const auto added = search::RowConstraintAddedBy(table, *info);
  if (added) {
    binder.BindConstraint(*added, table.name, table.GetColumns());
  }
  if (info->alter_table_type == duckdb::AlterTableType::ADD_CONSTRAINT) {
    auto& constraint = *info->Cast<duckdb::AddConstraintInfo>().constraint;
    SDB_ASSERT(constraint.type == duckdb::ConstraintType::CHECK);
    NameCheckConstraint(table, constraint);
  }
  auto alter = std::make_unique<duckdb::LogicalAlter>(
    std::unique_ptr<duckdb::AlterInfo>{std::move(info)});
  if (added) {
    alter->AddChild(PlanViolations(binder, table, {&added, 1}, 0));
  }
  return alter;
}

SereneDBSearchAlter::SereneDBSearchAlter(
  duckdb::PhysicalPlan& plan, duckdb::Catalog& catalog,
  std::unique_ptr<duckdb::AlterInfo> info, duckdb::idx_t estimated_cardinality)
  : duckdb::PhysicalOperator(plan, duckdb::PhysicalOperatorType::EXTENSION,
                             {duckdb::LogicalType::BOOLEAN},
                             estimated_cardinality),
    _catalog{catalog},
    _info{std::move(info)} {}

std::unique_ptr<duckdb::GlobalSinkState>
SereneDBSearchAlter::GetGlobalSinkState(duckdb::ClientContext& context) const {
  const auto& alter = _info->Cast<duckdb::AlterTableInfo>();
  const auto& table = TableToAlter(context, alter);
  table.Storage()->ClaimLayout(context, table.name.GetIdentifierName(),
                               search::TableChange::Layout);
  const auto added = search::RowConstraintAddedBy(table, alter);
  SDB_ENSURE(added, "table ", table.name.GetIdentifierName(),
             ": the ALTER checks rows for a constraint it does not add");
  return std::make_unique<AlterGlobalState>(context, table, alter, *added);
}

duckdb::SinkResultType SereneDBSearchAlter::Sink(
  duckdb::ExecutionContext&, duckdb::DataChunk&,
  duckdb::OperatorSinkInput& input) const {
  input.global_state.Cast<AlterGlobalState>().ThrowViolation();
}

duckdb::SinkFinalizeType SereneDBSearchAlter::Finalize(
  duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
  duckdb::OperatorSinkFinalizeInput& input) const {
  _catalog.Alter(context, *_info);
  // Writers are not blocked: rows they commit after the scan's snapshot are
  // checked by the COMMIT.
  input.global_state.Cast<AlterGlobalState>().AddPendingCheck(context);
  return duckdb::SinkFinalizeType::READY;
}

duckdb::SourceResultType SereneDBSearchAlter::GetDataInternal(
  duckdb::ExecutionContext&, duckdb::DataChunk&,
  duckdb::OperatorSourceInput&) const {
  return duckdb::SourceResultType::FINISHED;
}

}  // namespace sdb::connector
