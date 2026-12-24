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

#include "connector/constraint_checks.h"

#include <absl/algorithm/container.h>

#include <iresearch/common/fault_points.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/main/table_description.hpp>
#include <iresearch/main/valid_checker.hpp>
#include <iresearch/parser/constraints/check_constraint.hpp>
#include <iresearch/parser/constraints/not_null_constraint.hpp>
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/planner/bound_result_modifier.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression_binder.hpp>
#include <iresearch/planner/expression_binder/where_binder.hpp>
#include <iresearch/planner/operator/logical_extension_operator.hpp>
#include <iresearch/planner/operator/logical_filter.hpp>
#include <iresearch/planner/operator/logical_limit.hpp>
#include <iresearch/planner/operator/logical_order.hpp>
#include <iresearch/planner/operator/logical_projection.hpp>
#include <iresearch/planner/operator/logical_set_operation.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <string>
#include <vector>

#include "catalog/base_catalog.h"
#include "pg/connection_context.h"
#include "search/row_constraints.h"
#include "search/store.h"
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

std::unique_ptr<duckdb::LogicalOperator> LimitOne(
  std::unique_ptr<duckdb::LogicalOperator> plan) {
  auto first = std::make_unique<duckdb::LogicalLimit>(
    duckdb::BoundLimitNode::ConstantValue(1), duckdb::BoundLimitNode{});
  first->AddChild(std::move(plan));
  return first;
}

std::unique_ptr<duckdb::LogicalOperator> ProjectConstant(
  duckdb::Binder& binder, std::unique_ptr<duckdb::LogicalOperator> plan,
  int32_t value) {
  std::vector<std::unique_ptr<duckdb::Expression>> projections;
  projections.push_back(std::make_unique<duckdb::BoundConstantExpression>(
    duckdb::Value::INTEGER(value)));
  auto projection = std::make_unique<duckdb::LogicalProjection>(
    binder.GenerateTableIndex(), std::move(projections));
  projection->AddChild(std::move(plan));
  return projection;
}

std::unique_ptr<duckdb::LogicalOperator> FirstViolation(
  duckdb::Binder& binder,
  std::vector<std::unique_ptr<duckdb::LogicalOperator>> violations) {
  if (violations.size() == 1) {
    return std::move(violations.front());
  }
  auto all = std::make_unique<duckdb::LogicalSetOperation>(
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

struct ConstraintToCheck {
  const catalog::SearchTableEntry& table;
  std::unique_ptr<duckdb::Constraint> constraint;
};

std::vector<ConstraintToCheck> ConstraintsToCheck(
  duckdb::ClientContext& context, const search::Writes& writes) {
  std::vector<ConstraintToCheck> constraints_to_check;
  for (const auto& check : writes.PendingChecks()) {
    auto& base = check.table->catalog.Cast<catalog::BaseCatalog>();
    const auto entry =
      base.FindRelation(base.GetCatalogTransaction(context), check.table->oid);
    if (!entry) {
      continue;
    }
    const auto& table = entry->Cast<catalog::SearchTableEntry>();
    const auto& constraints = table.GetConstraints();
    const auto added =
      absl::c_find_if(constraints, [&](const auto& constraint) {
        return constraint->oid == check.constraint_oid;
      });
    if (added != constraints.end()) {
      constraints_to_check.emplace_back(table, (*added)->Copy());
    }
  }
  return constraints_to_check;
}

class SereneDBConstraintChecks final : public duckdb::PhysicalOperator {
 public:
  SereneDBConstraintChecks(duckdb::PhysicalPlan& plan,
                           std::vector<ConstraintToCheck> constraints_to_check,
                           duckdb::idx_t estimated_cardinality)
    : duckdb::PhysicalOperator(plan, duckdb::PhysicalOperatorType::EXTENSION,
                               {duckdb::LogicalType::BOOLEAN},
                               estimated_cardinality),
      _constraints_to_check{std::move(constraints_to_check)} {}

  std::string GetName() const final { return "CONSTRAINT CHECKS"; }

  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const final {
    for (const auto& [table, constraint] : _constraints_to_check) {
      table.Storage()->ClaimLayout(context, table.name.GetIdentifierName(),
                                   search::TableChange::Layout);
    }
    return std::make_unique<duckdb::GlobalSinkState>();
  }

  duckdb::SinkResultType Sink(duckdb::ExecutionContext&,
                              duckdb::DataChunk& violation,
                              duckdb::OperatorSinkInput&) const final {
    const auto& [table, constraint] =
      _constraints_to_check[violation.GetValue(0, 0).GetValue<int32_t>()];
    search::ThrowRowConstraintViolation(table, *constraint);
  }

  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext&, duckdb::DataChunk&,
    duckdb::OperatorSourceInput&) const final {
    return duckdb::SourceResultType::FINISHED;
  }

  bool IsSink() const final { return true; }
  bool IsSource() const final { return true; }

 private:
  std::vector<ConstraintToCheck> _constraints_to_check;
};

class LogicalConstraintChecks final : public duckdb::LogicalExtensionOperator {
 public:
  explicit LogicalConstraintChecks(
    std::vector<ConstraintToCheck> constraints_to_check)
    : _constraints_to_check{std::move(constraints_to_check)} {}

  duckdb::PhysicalOperator& CreatePlan(
    duckdb::ClientContext&, duckdb::PhysicalPlanGenerator& planner) final {
    auto& child = planner.CreatePlan(*children[0]);
    auto& checks = planner.Make<SereneDBConstraintChecks>(
      std::move(_constraints_to_check), estimated_cardinality);
    checks.children.emplace_back(child);
    return checks;
  }

 protected:
  void ResolveTypes() final { types = {duckdb::LogicalType::BOOLEAN}; }

 private:
  std::vector<ConstraintToCheck> _constraints_to_check;
};

std::unique_ptr<duckdb::LogicalOperator> PlanViolation(
  duckdb::Binder& binder, const catalog::SearchTableEntry& table,
  const duckdb::Constraint& constraint, int32_t constraint_number) {
  auto scan_binder = duckdb::Binder::CreateBinder(binder.context, &binder);
  duckdb::BaseTableRef ref{
    duckdb::TableDescription{table.GetQualifiedName(table.name)}};
  auto scan = scan_binder->Bind(static_cast<duckdb::TableRef&>(ref));

  auto predicate = ViolationPredicate(*scan_binder, table, constraint);
  auto filter = std::make_unique<duckdb::LogicalFilter>(
    duckdb::WhereBinder{*scan_binder, binder.context}.Bind(predicate));
  filter->AddChild(std::move(scan.plan));
  return LimitOne(
    ProjectConstant(binder, std::move(filter), constraint_number));
}

std::unique_ptr<duckdb::LogicalOperator> PlanConstraintChecks(
  duckdb::Binder& binder, std::vector<ConstraintToCheck> constraints_to_check) {
  std::vector<std::unique_ptr<duckdb::LogicalOperator>> violations;
  violations.reserve(constraints_to_check.size());
  for (const auto& [table, constraint] : constraints_to_check) {
    violations.push_back(PlanViolation(
      binder, table, *constraint, static_cast<int32_t>(violations.size())));
  }
  auto checks =
    std::make_unique<LogicalConstraintChecks>(std::move(constraints_to_check));
  checks->AddChild(FirstViolation(binder, std::move(violations)));
  return checks;
}

}  // namespace

std::unique_ptr<duckdb::LogicalOperator> PlanConstraintCheck(
  duckdb::Binder& binder, const catalog::SearchTableEntry& table,
  std::unique_ptr<duckdb::Constraint> constraint) {
  std::vector<ConstraintToCheck> constraints_to_check;
  constraints_to_check.emplace_back(table, std::move(constraint));
  return PlanConstraintChecks(binder, std::move(constraints_to_check));
}

void AttachCommitChecks(duckdb::Binder& binder,
                        duckdb::LogicalTransaction& commit) {
  auto& context = binder.context;
  if (commit.info->type != duckdb::TransactionType::COMMIT ||
      !context.CommitRequiresStatement() ||
      duckdb::ValidChecker::IsInvalidated(
        context.transaction.ActiveTransaction())) {
    return;
  }
  // A failed COMMIT must end the transaction, not leave it open and aborted.
  context.transaction.SetAutoRollback(true);
  SDB_PARK_ONCE_ON_FAILURE("pause_before_commit_checks");
  auto& transaction = ConnectionContext::Get(context).Transaction();
  auto constraints_to_check =
    ConstraintsToCheck(context, transaction.SearchTxn());
  if (constraints_to_check.empty()) {
    return;
  }
  irs::containers::FlatHashSet<search::Store*> stores_to_check;
  for (const auto& [table, constraint] : constraints_to_check) {
    stores_to_check.insert(table.Storage().get());
  }
  // Before the scans are bound: they read the rows it takes.
  transaction.AcquireTableGatesForChecks(context, stores_to_check);
  commit.AddChild(
    PlanConstraintChecks(binder, std::move(constraints_to_check)));
}

}  // namespace sdb::connector
