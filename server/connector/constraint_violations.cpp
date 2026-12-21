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

#include "connector/constraint_violations.h"

#include <iresearch/common/fault_points.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/main/table_description.hpp>
#include <iresearch/main/valid_checker.hpp>
#include <iresearch/parser/constraints/check_constraint.hpp>
#include <iresearch/parser/constraints/not_null_constraint.hpp>
#include <iresearch/parser/expression/case_expression.hpp>
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/conjunction_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/planner/bound_result_modifier.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression_binder.hpp>
#include <iresearch/planner/expression_binder/where_binder.hpp>
#include <iresearch/planner/operator/logical_extension_operator.hpp>
#include <iresearch/planner/operator/logical_filter.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/planner/operator/logical_limit.hpp>
#include <iresearch/planner/operator/logical_order.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/planner/operator/logical_set_operation.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <string>
#include <vector>

#include "catalog/base_catalog.h"
#include "connector/scan/scan_bind.h"
#include "pg/connection_context.h"
#include "search/row_constraints.h"
#include "search/writes.h"

namespace sdb::connector {
namespace {

std::unique_ptr<duckdb::ParsedExpression> ViolationPredicate(
  duckdb::Binder& binder, const duckdb::TableCatalogEntry& table,
  const duckdb::Constraint& constraint) {
  if (constraint.type == duckdb::ConstraintType::NOT_NULL) {
    const auto& column = table.GetColumns().GetColumn(
      constraint.Cast<duckdb::NotNullConstraint>().index);
    return std::make_unique<duckdb::OperatorExpression>(
      duckdb::ExpressionType::OPERATOR_IS_NULL,
      std::make_unique<duckdb::ColumnRefExpression>(column.Name()));
  }
  SDB_ASSERT(constraint.type == duckdb::ConstraintType::CHECK);
  auto check = constraint.Cast<duckdb::CheckConstraint>().expression->Copy();
  auto bound = check->Copy();
  if (duckdb::ExpressionBinder{binder, binder.context}
        .Bind(bound)
        ->GetReturnType()
        .id() == duckdb::LogicalTypeId::BOOLEAN) {
    return std::make_unique<duckdb::OperatorExpression>(
      duckdb::ExpressionType::OPERATOR_NOT, std::move(check));
  }
  return std::make_unique<duckdb::ComparisonExpression>(
    duckdb::ExpressionType::COMPARE_EQUAL,
    std::make_unique<duckdb::CastExpression>(duckdb::LogicalType::INTEGER,
                                             std::move(check)),
    std::make_unique<duckdb::ConstantExpression>(duckdb::Literal::Integer(0)));
}

duckdb::LogicalGet& DescendToScan(duckdb::LogicalOperator& plan) {
  auto* op = &plan;
  while (op->type != duckdb::LogicalOperatorType::LOGICAL_GET) {
    SDB_ASSERT(op->children.size() == 1);
    op = op->children.front().get();
  }
  return op->Cast<duckdb::LogicalGet>();
}

std::unique_ptr<duckdb::LogicalOperator> LimitOne(
  std::unique_ptr<duckdb::LogicalOperator> plan) {
  auto first = std::make_unique<duckdb::LogicalLimit>(
    duckdb::BoundLimitNode::ConstantValue(1), duckdb::BoundLimitNode{});
  first->AddChild(std::move(plan));
  return first;
}

// The violation with the smallest constraint number among `violations`, the
// plans of several tables.
std::unique_ptr<duckdb::LogicalOperator> FirstViolation(
  duckdb::Binder& binder,
  std::vector<std::unique_ptr<duckdb::LogicalOperator>> violations) {
  std::unique_ptr<duckdb::LogicalOperator> all =
    violations.size() == 1
      ? std::move(violations.front())
      : std::make_unique<duckdb::LogicalSetOperation>(
          binder.GenerateTableIndex(), 1, std::move(violations),
          duckdb::LogicalOperatorType::LOGICAL_UNION, true);
  all->ResolveOperatorTypes();
  std::vector<duckdb::BoundOrderByNode> orders;
  orders.emplace_back(duckdb::OrderType::ASCENDING,
                      duckdb::OrderByNullType::NULLS_LAST,
                      std::make_unique<duckdb::BoundColumnRefExpression>(
                        all->types[0], all->GetColumnBindings()[0]));
  auto order = std::make_unique<duckdb::LogicalOrder>(std::move(orders));
  order->AddChild(std::move(all));
  return LimitOne(std::move(order));
}

// Fails the commit with the violation of the constraint whose number the
// COMMIT's checks yield.
class SereneDBCommitChecks final : public duckdb::PhysicalOperator {
 public:
  SereneDBCommitChecks(duckdb::PhysicalPlan& plan,
                       std::vector<search::RowConstraint> constraints_by_number,
                       duckdb::idx_t estimated_cardinality)
    : duckdb::PhysicalOperator(plan, duckdb::PhysicalOperatorType::EXTENSION,
                               {duckdb::LogicalType::BOOLEAN},
                               estimated_cardinality),
      _constraints_by_number{std::move(constraints_by_number)} {}

  std::string GetName() const final { return "COMMIT CHECKS"; }

  duckdb::SinkResultType Sink(duckdb::ExecutionContext& context,
                              duckdb::DataChunk& violation,
                              duckdb::OperatorSinkInput&) const final {
    try {
      _constraints_by_number[violation.GetValue(0, 0).GetValue<int32_t>()]
        .ThrowViolation();
    } catch (...) {
      // Thrown here, the error would leave the transaction open; the commit
      // fails with it instead.
      ConnectionContext::Get(context.client)
        .Transaction()
        .FailCommit(std::current_exception());
    }
    return duckdb::SinkResultType::FINISHED;
  }

  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext&, duckdb::DataChunk&,
    duckdb::OperatorSourceInput&) const final {
    return duckdb::SourceResultType::FINISHED;
  }

  bool IsSink() const final { return true; }
  bool IsSource() const final { return true; }

 private:
  std::vector<search::RowConstraint> _constraints_by_number;
};

class LogicalCommitChecks final : public duckdb::LogicalExtensionOperator {
 public:
  explicit LogicalCommitChecks(
    std::vector<search::RowConstraint> constraints_by_number)
    : _constraints_by_number{std::move(constraints_by_number)} {}

  duckdb::PhysicalOperator& CreatePlan(
    duckdb::ClientContext&, duckdb::PhysicalPlanGenerator& planner) final {
    auto& child = planner.CreatePlan(*children[0]);
    auto& checks = planner.Make<SereneDBCommitChecks>(
      std::move(_constraints_by_number), estimated_cardinality);
    checks.children.emplace_back(child);
    return checks;
  }

 protected:
  void ResolveTypes() final { types = {duckdb::LogicalType::BOOLEAN}; }

 private:
  std::vector<search::RowConstraint> _constraints_by_number;
};

}  // namespace

std::unique_ptr<duckdb::LogicalOperator> PlanViolations(
  duckdb::Binder& binder, const catalog::SearchTableEntry& table,
  std::span<const std::unique_ptr<duckdb::Constraint>> row_constraints,
  duckdb::idx_t first_constraint_number, CheckPhase phase) {
  SDB_ASSERT(!row_constraints.empty());
  auto scan_binder = duckdb::Binder::CreateBinder(binder.context, &binder);
  duckdb::BaseTableRef ref{
    duckdb::TableDescription{table.GetQualifiedName(table.name)}};
  auto scan = scan_binder->Bind(static_cast<duckdb::TableRef&>(ref));
  if (phase == CheckPhase::Commit) {
    DescendToScan(*scan.plan).bind_data->Cast<ScanBindData>().commit_check =
      true;
  }

  std::vector<std::unique_ptr<duckdb::ParsedExpression>> predicates;
  for (const auto& constraint : row_constraints) {
    predicates.push_back(ViolationPredicate(*scan_binder, table, *constraint));
  }

  auto number = [&] -> std::unique_ptr<duckdb::ParsedExpression> {
    if (predicates.size() == 1) {
      return duckdb::ConstantExpression::Integer(first_constraint_number);
    }
    auto first_violated = std::make_unique<duckdb::CaseExpression>();
    for (size_t i = 0; i != predicates.size(); ++i) {
      first_violated->CaseChecksMutable().emplace_back(
        predicates[i]->Copy(),
        duckdb::ConstantExpression::Integer(first_constraint_number + i));
    }
    first_violated->ElseMutable() = duckdb::ConstantExpression::Null();
    return first_violated;
  }();

  std::unique_ptr<duckdb::ParsedExpression> predicate =
    predicates.size() == 1
      ? std::move(predicates.front())
      : std::make_unique<duckdb::ConjunctionExpression>(
          duckdb::ExpressionType::CONJUNCTION_OR, std::move(predicates));
  auto filter = std::make_unique<duckdb::LogicalFilter>(
    duckdb::WhereBinder{*scan_binder, binder.context}.Bind(predicate));
  filter->AddChild(std::move(scan.plan));

  std::vector<std::unique_ptr<duckdb::Expression>> projections;
  projections.push_back(duckdb::BoundCastExpression::AddCastToType(
    binder.context,
    duckdb::ExpressionBinder{*scan_binder, binder.context}.Bind(number),
    duckdb::LogicalType::INTEGER));
  auto projection = std::make_unique<duckdb::LogicalProjection>(
    binder.GenerateTableIndex(), std::move(projections));
  projection->AddChild(std::move(filter));
  return LimitOne(std::move(projection));
}

void AttachCommitChecks(duckdb::Binder& binder,
                        duckdb::LogicalTransaction& commit) {
  auto& context = binder.context;
  if (commit.info->type != duckdb::TransactionType::COMMIT ||
      context.transaction.IsAutoCommit() ||
      duckdb::ValidChecker::IsInvalidated(
        context.transaction.ActiveTransaction())) {
    return;
  }
  auto* transaction = ConnectionContext::Get(context).CurrentTransaction();
  if (!transaction || !transaction->SearchTxn().HasPendingChecks()) {
    return;
  }
  SDB_PARK_ONCE_ON_FAILURE("pause_before_commit_checks");
  irs::containers::FlatHashSet<duckdb::idx_t> added_oids;
  irs::containers::FlatHashMap<duckdb::idx_t, const catalog::SearchTableEntry*>
    tables_by_oid;
  transaction->SearchTxn().ForEachPendingCheck([&](const auto& check) {
    added_oids.insert(check.constraint.Oid());
    tables_by_oid.try_emplace(check.table->oid, check.table);
  });
  std::vector<search::RowConstraint> constraints_by_number;
  std::vector<std::shared_ptr<search::Store>> tables_to_close;
  std::vector<std::pair<const catalog::SearchTableEntry*,
                        std::vector<std::unique_ptr<duckdb::Constraint>>>>
    checked_tables;
  for (const auto& [oid, entry] : tables_by_oid) {
    auto& base = entry->catalog.Cast<catalog::BaseCatalog>();
    // The constraints as the transaction leaves them: one it dropped again is
    // not checked.
    const auto* table = dynamic_cast<const catalog::SearchTableEntry*>(
      base.FindRelation(base.GetCatalogTransaction(context), oid).get());
    if (!table) {
      continue;
    }
    std::vector<std::unique_ptr<duckdb::Constraint>> row_constraints;
    for (const auto& constraint : table->GetConstraints()) {
      if (added_oids.contains(constraint->oid)) {
        row_constraints.push_back(constraint->Copy());
      }
    }
    if (!row_constraints.empty()) {
      tables_to_close.push_back(table->Storage());
      checked_tables.emplace_back(table, std::move(row_constraints));
    }
  }
  if (checked_tables.empty()) {
    return;
  }
  // Before the scans are bound: they take the latest version's config.
  transaction->SetTablesToClose(std::move(tables_to_close));
  std::vector<std::unique_ptr<duckdb::LogicalOperator>> violations;
  for (const auto& [table, row_constraints] : checked_tables) {
    const auto first_constraint_number = constraints_by_number.size();
    auto table_binder =
      duckdb::Binder::CreateTableBinder(context, table->ParentSchema(context));
    for (const auto& constraint : row_constraints) {
      constraints_by_number.emplace_back(
        *table,
        table_binder->BindConstraint(*constraint, table->name,
                                     table->GetColumns()),
        constraint->oid);
    }
    violations.push_back(PlanViolations(binder, *table, row_constraints,
                                        first_constraint_number,
                                        CheckPhase::Commit));
  }
  auto checks =
    std::make_unique<LogicalCommitChecks>(std::move(constraints_by_number));
  checks->AddChild(FirstViolation(binder, std::move(violations)));
  commit.AddChild(std::move(checks));
}

}  // namespace sdb::connector
