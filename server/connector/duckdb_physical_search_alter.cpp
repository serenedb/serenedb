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

#include <absl/algorithm/container.h>

#include <iresearch/main/table_description.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/planner/operator/logical_alter.hpp>
#include <iresearch/planner/operator/logical_empty_result.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <memory>
#include <span>
#include <vector>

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
                   std::span<const std::unique_ptr<duckdb::Constraint>> added)
    : _declared_row_constraints{search::RowConstraintOids(table)}, _info{info} {
    auto binder =
      duckdb::Binder::CreateTableBinder(context, table.ParentSchema(context));
    for (const auto& constraint : added) {
      _added_constraints.emplace_back(
        table,
        binder->BindConstraint(*constraint, table.name, table.GetColumns()));
    }
  }

  // `violation` holds the number PlanViolations gives the violated
  // constraint.
  [[noreturn]] void ThrowViolation(duckdb::DataChunk& violation) const {
    _added_constraints[violation.GetValue(0, 0).GetValue<int32_t>()]
      .ThrowViolation();
  }

  void CompleteVerification(duckdb::ClientContext& context) {
    const auto& table = TableToAlter(context, _info);
    auto& writes = ConnectionContext::Get(context).Transaction().SearchTxn();
    std::vector<search::RowConstraint> added;
    for (auto& constraint : search::BindRowConstraints(context, table)) {
      if (!absl::c_linear_search(_declared_row_constraints, constraint.Oid())) {
        added.push_back(std::move(constraint));
      }
    }
    SDB_ASSERT(absl::c_is_permutation(
      added, _added_constraints, [](const auto& lhs, const auto& rhs) {
        return lhs.Type() == rhs.Type() && lhs.Name() == rhs.Name();
      }));
    for (auto& constraint : added) {
      writes.AddPendingCheck(table, std::move(constraint));
    }
  }

 private:
  std::vector<duckdb::idx_t> _declared_row_constraints;
  const duckdb::AlterTableInfo& _info;
  std::vector<search::RowConstraint> _added_constraints;
};

}  // namespace

bool ChecksInAlterPlan(const duckdb::AlterTableInfo& info) {
  switch (info.alter_table_type) {
    case duckdb::AlterTableType::SET_NOT_NULL:
      return true;
    case duckdb::AlterTableType::ADD_CONSTRAINT:
      return info.Cast<duckdb::AddConstraintInfo>().constraint->type ==
             duckdb::ConstraintType::CHECK;
    default:
      return false;
  }
}

std::unique_ptr<duckdb::LogicalOperator> BindConstraintAlter(
  duckdb::Binder& binder, const SearchTableEntry& table,
  std::unique_ptr<duckdb::AlterTableInfo> info) {
  SDB_ASSERT(ChecksInAlterPlan(*info));
  auto added = search::RowConstraintsAddedBy(table, *info);
  for (const auto& constraint : added) {
    binder.BindConstraint(*constraint, table.name, table.GetColumns());
  }
  if (info->alter_table_type == duckdb::AlterTableType::ADD_CONSTRAINT) {
    auto& constraint = *info->Cast<duckdb::AddConstraintInfo>().constraint;
    if (constraint.type == duckdb::ConstraintType::CHECK) {
      NameCheckConstraint(table, constraint);
    }
  }
  std::unique_ptr<duckdb::LogicalOperator> child;
  if (added.empty()) {
    duckdb::BaseTableRef ref{
      duckdb::TableDescription{info->GetQualifiedName()}};
    auto scan = binder.Bind(static_cast<duckdb::TableRef&>(ref));
    child = std::make_unique<duckdb::LogicalEmptyResult>(std::move(scan.plan));
  } else {
    child = PlanViolations(binder, table, added, 0, CheckPhase::Statement);
  }
  auto alter = std::make_unique<duckdb::LogicalAlter>(
    std::unique_ptr<duckdb::AlterInfo>{std::move(info)});
  alter->AddChild(std::move(child));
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
  const auto added = search::RowConstraintsAddedBy(table, alter);
  return std::make_unique<AlterGlobalState>(context, table, alter, added);
}

duckdb::SinkResultType SereneDBSearchAlter::Sink(
  duckdb::ExecutionContext&, duckdb::DataChunk& chunk,
  duckdb::OperatorSinkInput& input) const {
  input.global_state.Cast<AlterGlobalState>().ThrowViolation(chunk);
}

duckdb::SinkFinalizeType SereneDBSearchAlter::Finalize(
  duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
  duckdb::OperatorSinkFinalizeInput& input) const {
  _catalog.Alter(context, *_info);
  // Writers are not blocked: rows they commit after the scan's snapshot are
  // checked by the COMMIT.
  input.global_state.Cast<AlterGlobalState>().CompleteVerification(context);
  return duckdb::SinkFinalizeType::READY;
}

duckdb::SourceResultType SereneDBSearchAlter::GetDataInternal(
  duckdb::ExecutionContext&, duckdb::DataChunk&,
  duckdb::OperatorSourceInput&) const {
  return duckdb::SourceResultType::FINISHED;
}

}  // namespace sdb::connector
