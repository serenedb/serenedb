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

#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/main/table_description.hpp>
#include <iresearch/parser/constraints/check_constraint.hpp>
#include <iresearch/parser/constraints/foreign_key_constraint.hpp>
#include <iresearch/parser/constraints/not_null_constraint.hpp>
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/conjunction_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/planner/expression_binder.hpp>
#include <iresearch/planner/expression_binder/where_binder.hpp>
#include <iresearch/planner/operator/logical_alter.hpp>
#include <iresearch/planner/operator/logical_empty_result.hpp>
#include <iresearch/planner/operator/logical_filter.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <memory>
#include <span>
#include <vector>

#include "catalog/entry/search_table.h"
#include "pg/connection_context.h"
#include "search/compaction_claims.h"
#include "search/row_constraints.h"
#include "search/store.h"
#include "search/writes.h"

namespace sdb::connector {
namespace {

using catalog::SearchTableEntry;

duckdb::unique_ptr<duckdb::ParsedExpression> ConstraintViolationPredicate(
  duckdb::Binder& binder, const duckdb::TableCatalogEntry& table,
  const duckdb::Constraint& constraint) {
  if (constraint.type == duckdb::ConstraintType::NOT_NULL) {
    const auto& column = table.GetColumns().GetColumn(
      constraint.Cast<duckdb::NotNullConstraint>().index);
    return duckdb::make_uniq<duckdb::OperatorExpression>(
      duckdb::ExpressionType::OPERATOR_IS_NULL,
      duckdb::make_uniq<duckdb::ColumnRefExpression>(column.Name()));
  }
  auto check = constraint.Cast<duckdb::CheckConstraint>().expression->Copy();
  auto bound = check->Copy();
  if (duckdb::ExpressionBinder{binder, binder.context}
        .Bind(bound)
        ->GetReturnType()
        .id() == duckdb::LogicalTypeId::BOOLEAN) {
    return duckdb::make_uniq<duckdb::OperatorExpression>(
      duckdb::ExpressionType::OPERATOR_NOT, std::move(check));
  }
  return duckdb::make_uniq<duckdb::ComparisonExpression>(
    duckdb::ExpressionType::COMPARE_EQUAL,
    duckdb::make_uniq<duckdb::CastExpression>(duckdb::LogicalType::INTEGER,
                                              std::move(check)),
    duckdb::make_uniq<duckdb::ConstantExpression>(duckdb::Literal::Integer(0)));
}

void NameCheckConstraint(const duckdb::TableCatalogEntry& table,
                         duckdb::Constraint& constraint) {
  auto definition =
    duckdb::unique_ptr_cast<duckdb::CreateInfo, duckdb::CreateTableInfo>(
      table.GetInfo());
  definition->constraints.push_back(constraint.Copy());
  definition->NameConstraints();
  constraint.constraint_name = definition->constraints.back()->constraint_name;
}

duckdb::unique_ptr<duckdb::LogicalOperator> ViolationScanPlan(
  duckdb::Binder& binder, const SearchTableEntry& table,
  std::span<const duckdb::unique_ptr<duckdb::Constraint>> constraints,
  duckdb::unique_ptr<duckdb::LogicalOperator> scan) {
  duckdb::unique_ptr<duckdb::ParsedExpression> predicate;
  for (const auto& constraint : constraints) {
    auto violation = ConstraintViolationPredicate(binder, table, *constraint);
    predicate = predicate ? duckdb::make_uniq<duckdb::ConjunctionExpression>(
                              duckdb::ExpressionType::CONJUNCTION_OR,
                              std::move(predicate), std::move(violation))
                          : std::move(violation);
  }
  duckdb::WhereBinder where_binder{binder, binder.context};
  auto filter =
    duckdb::make_uniq<duckdb::LogicalFilter>(where_binder.Bind(predicate));
  filter->AddChild(std::move(scan));
  if (constraints.size() == 1) {
    return filter;
  }
  duckdb::ExpressionBinder column_binder{binder, binder.context};
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> projections;
  for (const auto& constraint : constraints) {
    duckdb::unique_ptr<duckdb::ParsedExpression> column =
      duckdb::make_uniq<duckdb::ColumnRefExpression>(
        table.GetColumns()
          .GetColumn(constraint->Cast<duckdb::NotNullConstraint>().index)
          .Name());
    projections.push_back(column_binder.Bind(column));
  }
  auto projection = duckdb::make_uniq<duckdb::LogicalProjection>(
    binder.GenerateTableIndex(), std::move(projections));
  projection->AddChild(std::move(filter));
  return projection;
}

const SearchTableEntry& TableToAlter(duckdb::ClientContext& context,
                                     const duckdb::AlterTableInfo& info) {
  return duckdb::Catalog::GetEntry<duckdb::TableCatalogEntry>(
           context, info.GetQualifiedName())
    .Cast<SearchTableEntry>();
}

bool AddsKey(const duckdb::AlterTableInfo& info) {
  if (info.IsAddUniqueConstraint()) {
    return true;
  }
  if (info.alter_table_type != duckdb::AlterTableType::ADD_CONSTRAINT) {
    return false;
  }
  const auto& constraint = *info.Cast<duckdb::AddConstraintInfo>().constraint;
  return constraint.type == duckdb::ConstraintType::FOREIGN_KEY &&
         constraint.Cast<duckdb::ForeignKeyConstraint>()
           .info.IsAppendConstraint();
}

class AlterGlobalState final : public duckdb::GlobalSinkState {
 public:
  AlterGlobalState(
    duckdb::ClientContext& context, const SearchTableEntry& table,
    const duckdb::AlterTableInfo& info,
    std::span<const duckdb::unique_ptr<duckdb::Constraint>> added)
    : _declared_row_constraints{search::RowConstraintOids(table)},
      _info{info},
      _store{table.Storage()},
      _adds_key{AddsKey(info)} {
    for (const auto& spec : table.KeySpecs()) {
      _declared_keys.push_back(spec.key.field);
    }
    auto binder =
      duckdb::Binder::CreateTableBinder(context, table.ParentSchema(context));
    for (const auto& constraint : added) {
      _added_constraints.emplace_back(
        table,
        binder->BindConstraint(*constraint, table.name, table.GetColumns()));
    }
    if (!_adds_key && !_added_constraints.empty()) {
      _floor = _store->ArmCompactionFloor(context);
    }
  }

  [[noreturn]] void ThrowViolation(duckdb::DataChunk& violating_rows) const {
    if (_added_constraints.size() == 1) {
      _added_constraints.front().ThrowViolation();
    }
    for (size_t i = 0; i != _added_constraints.size(); ++i) {
      if (duckdb::VectorOperations::HasNull(violating_rows.data[i])) {
        _added_constraints[i].ThrowViolation();
      }
    }
    SDB_UNREACHABLE();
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

    if (_adds_key) {
      table.RewriteRows(context);
      for (const auto& spec : table.KeySpecs()) {
        if (!absl::c_linear_search(_declared_keys, spec.key.field)) {
          table.VerifyKey(context, spec);
        }
      }
      table.AdoptAsWritten(context);
    }
    writes.CatchUpPendingChecks(context, *_store);
    _floor = {};
  }

 private:
  std::vector<duckdb::idx_t> _declared_row_constraints;
  std::vector<irs::field_id> _declared_keys;
  const duckdb::AlterTableInfo& _info;
  std::shared_ptr<search::Store> _store;
  bool _adds_key;
  std::vector<search::RowConstraint> _added_constraints;
  search::CompactionClaims::FloorGuard _floor;
};

}  // namespace

duckdb::unique_ptr<duckdb::LogicalOperator> BindConstraintAlter(
  duckdb::Binder& binder, const SearchTableEntry& table,
  duckdb::unique_ptr<duckdb::AlterTableInfo> info) {
  if (info->IsAddUniqueConstraint()) {
    binder.BindUniqueConstraint(
      *info->Cast<duckdb::AddConstraintInfo>().constraint, table.name,
      table.GetColumns());
  }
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
  duckdb::BaseTableRef ref{duckdb::TableDescription{info->GetQualifiedName()}};
  auto scan = binder.Bind(static_cast<duckdb::TableRef&>(ref));
  duckdb::unique_ptr<duckdb::LogicalOperator> child;
  if (added.empty()) {
    child = duckdb::make_uniq<duckdb::LogicalEmptyResult>(std::move(scan.plan));
  } else {
    child = ViolationScanPlan(binder, table, added, std::move(scan.plan));
  }
  auto alter = duckdb::make_uniq<duckdb::LogicalAlter>(
    duckdb::unique_ptr<duckdb::AlterInfo>{std::move(info)});
  alter->AddChild(std::move(child));
  return alter;
}

SereneDBSearchAlter::SereneDBSearchAlter(
  duckdb::PhysicalPlan& plan, duckdb::Catalog& catalog,
  duckdb::unique_ptr<duckdb::AlterInfo> info,
  duckdb::idx_t estimated_cardinality)
  : duckdb::PhysicalOperator(plan, duckdb::PhysicalOperatorType::EXTENSION,
                             {duckdb::LogicalType::BOOLEAN},
                             estimated_cardinality),
    _catalog{catalog},
    _info{std::move(info)} {}

duckdb::unique_ptr<duckdb::GlobalSinkState>
SereneDBSearchAlter::GetGlobalSinkState(duckdb::ClientContext& context) const {
  const auto& alter = _info->Cast<duckdb::AlterTableInfo>();
  const auto& table = TableToAlter(context, alter);
  table.Storage()->ClaimLayout(context, table.name.GetIdentifierName(),
                               search::TableChange::Layout);
  const auto added = search::RowConstraintsAddedBy(table, alter);
  return duckdb::make_uniq<AlterGlobalState>(context, table, alter, added);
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
  // checked here and at the commit.
  input.global_state.Cast<AlterGlobalState>().CompleteVerification(context);
  return duckdb::SinkFinalizeType::READY;
}

duckdb::SourceResultType SereneDBSearchAlter::GetDataInternal(
  duckdb::ExecutionContext&, duckdb::DataChunk&,
  duckdb::OperatorSourceInput&) const {
  return duckdb::SourceResultType::FINISHED;
}

}  // namespace sdb::connector
