////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/planner/planner.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/mapping.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/search/partial_index_scan.hpp"
#include "server/parser/query_node/query_outputs.hpp"
#include "server/parser/statement/delete.hpp"
#include "server/parser/statement/insert.hpp"
#include "server/parser/statement/merge_into.hpp"
#include "server/parser/statement/update.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/client_types.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/dependent_join.hpp"
#include "server/planner/operator/explain.hpp"
#include "server/planner/operator/join_side.hpp"
#include "server/planner/operator/trigger.hpp"
#include "server/planner/pass.hpp"
#include "server/planner/plan_verifier.hpp"
#include "server/planner/routine.hpp"
#include "server/planner/subquery/flatten_dependent_join.hpp"
#include "server/planner/subquery/recursive_dependent_join_planner.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/profiler/query_profiler.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

Planner::Planner(ClientContext& context)
  : context(context), binder(Binder::CreateBinder(context)) {}

static void RenderSQLExplain(std::unique_ptr<LogicalOperator>& op,
                             ClientContext& context, Binder& binder) {
  if (op->type == LogicalOperatorType::LOGICAL_PREPARE ||
      op->type == LogicalOperatorType::LOGICAL_EXECUTE) {
    for (auto& child : op->children) {
      RenderSQLExplain(child, context, binder);
    }
  } else if (op->type == LogicalOperatorType::LOGICAL_EXPLAIN) {
    auto& explain = downCast<LogicalExplain>(*op);
    if (explain.explain_type == ExplainType::EXPLAIN_SQL) {
      op = explain.CreateSQLResult(context, binder.GenerateTableIndex());
    }
  }
}

void Planner::Optimize() {
  auto& profiler = QueryProfiler::Get(context);
#ifdef DEBUG
  plan->Verify(context);
#endif
  const bool optimize = Settings::Get<EnableOptimizerSetting>(context);
  if (plan->RequireOptimizer()) {
    {
      auto optimizer_timer = profiler.StartTimer<MetricOptimizerTotalTime>();
      Optimizer optimizer(*binder, context);
      if (optimize) {
        plan = optimizer.Optimize(std::move(plan));
      } else {
        plan = optimizer.LowerMandatoryAggregateRewrites(std::move(plan));
      }
      D_ASSERT(plan);
    }
#ifdef DEBUG
    plan->Verify(context);
#endif
  }
  RenderSQLExplain(plan, context, *binder);
}

static void PrepareDependentJoins(Binder& binder,
                                  std::unique_ptr<LogicalOperator>& plan) {
  StackDepth::Check();
  auto& op = *plan;
  for (auto& child : op.children) {
    if (child) {
      PrepareDependentJoins(binder, child);
    }
  }
  for (idx_t i = 0; i < op.children.size(); i++) {
    if (!op.children[i] ||
        op.children[i]->type != LogicalOperatorType::LOGICAL_TRIGGER) {
      continue;
    }
    auto& trig = downCast<LogicalTrigger>(*op.children[i]);
    auto dep_join = std::make_unique<LogicalDependentJoin>(JoinType::INNER);
    dep_join->correlated_columns = std::move(trig.correlated_columns);
    // Trigger bodies have side effects and must fire once per row. Dedup on a
    // synthetic per-row row_number() key instead of the NEW columns, otherwise
    // rows with identical NEW values would underfire.
    auto binding =
      ColumnBinding(binder.GenerateTableIndex(), ProjectionIndex(0));
    dep_join->correlated_columns.AddRowNumber(
      CorrelatedColumnInfo(binding, LogicalType::BIGINT, "row_number", 0));
    dep_join->deduplicate = false;
    dep_join->children.push_back(std::move(trig.children[0]));
    dep_join->children.push_back(std::move(trig.children[1]));
    op.children[i] = std::move(dep_join);
  }
  if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    PlanSearchJoin(binder.context, plan);
  }
}

#ifdef D_ASSERT_IS_ENABLED
static bool ContainsDependentJoin(const LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    return true;
  }
  for (auto& child : op.children) {
    if (ContainsDependentJoin(*child)) {
      return true;
    }
  }
  return false;
}

static bool VerifyCanonicalComparisonJoins(const LogicalOperator& plan) {
  if (plan.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
      plan.type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
    auto& join = downCast<LogicalComparisonJoin>(plan);
    irs::containers::FlatHashSet<TableIndex> left_bindings;
    irs::containers::FlatHashSet<TableIndex> right_bindings;
    LogicalJoin::GetTableReferences(*join.children[0], left_bindings);
    LogicalJoin::GetTableReferences(*join.children[1], right_bindings);
    for (auto& condition : join.conditions) {
      if (!condition.IsComparison()) {
        continue;
      }
      auto left_side = JoinSide::GetCurrentJoinSide(
        condition.GetLHS(), left_bindings, right_bindings);
      auto right_side = JoinSide::GetCurrentJoinSide(
        condition.GetRHS(), left_bindings, right_bindings);
      // A condition side can be independent of both children, for example a
      // constant or an outer reference. It is non-canonical only when it
      // requires the opposite child or both children.
      if (left_side == JoinSide::RIGHT || left_side == JoinSide::BOTH ||
          right_side == JoinSide::LEFT || right_side == JoinSide::BOTH) {
        return false;
      }
    }
  }
  for (auto& child : plan.children) {
    if (!VerifyCanonicalComparisonJoins(*child)) {
      return false;
    }
  }
  return true;
}

static bool VerifyPlannedExpressions(const LogicalOperator& plan) {
  bool valid = true;
  LogicalOperatorVisitor::EnumerateExpressions(
    plan, [&](const std::unique_ptr<Expression>* expression) {
      if ((*expression)->HasSubquery()) {
        valid = false;
      }
      ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
        **expression, [&](const BoundColumnRefExpression& column_ref) {
          valid &= column_ref.Depth() == 0;
        });
    });
  if (!valid) {
    return false;
  }
  for (auto& child : plan.children) {
    if (!VerifyPlannedExpressions(*child)) {
      return false;
    }
  }
  return true;
}
#endif

static void CheckParameterGaps(const SQLStatement& statement) {
  const auto& parameters = statement.named_param_map;
  idx_t highest = 0;
  for (auto& entry : parameters) {
    highest = std::max(highest, entry.second);
  }
  if (highest == parameters.size()) {
    return;
  }
  idx_t unused = 1;
  while (parameters.contains(absl::StrCat(unused))) {
    unused++;
  }
  throw ParameterNotAllowedException(
    "could not determine data type of parameter $%d", unused);
}

std::unique_ptr<LogicalOperator> Planner::Decorrelate(
  Binder& binder, std::unique_ptr<LogicalOperator> bound) {
  PrepareDependentJoins(binder, bound);
  RecursiveDependentJoinPlanner::Plan(binder, bound);
  bound =
    FlattenDependentJoins::DecorrelateIndependent(binder, std::move(bound));
  sdb::connector::FilterPartialIndexScans(binder.context, bound);
  D_ASSERT_V(!ContainsDependentJoin(*bound));
  D_ASSERT_V(VerifyPlannedExpressions(*bound));
  D_ASSERT_V(VerifyCanonicalComparisonJoins(*bound));
  LogicalPlanVerifier::Verify(*bound);
  return bound;
}

static bool IsMissingName(const std::exception& exception) {
  if (!dynamic_cast<const irs::SqlException*>(&exception) &&
      !ErrorData{exception}.ExtraInfo().contains("sqlstate")) {
    return false;
  }
  switch (irs::pg::ToSqlError(exception).errcode) {
    case ERRCODE_UNDEFINED_COLUMN:
    case ERRCODE_UNDEFINED_FUNCTION:
    case ERRCODE_UNDEFINED_OBJECT:
    case ERRCODE_UNDEFINED_SCHEMA:
    case ERRCODE_UNDEFINED_TABLE:
      return true;
    default:
      return false;
  }
}

static StatementReturnType ReturnsWithoutPlan(const SQLStatement& statement,
                                              StatementReturnType known) {
  const auto of_write = [](const QueryNode& write) {
    return OutputsOf(write)->empty() ? StatementReturnType::CHANGED_ROWS
                                     : StatementReturnType::QUERY_RESULT;
  };
  switch (statement.type) {
    case StatementType::INSERT_STATEMENT:
      return of_write(*downCast<InsertStatement>(statement).node);
    case StatementType::UPDATE_STATEMENT:
      return of_write(*downCast<UpdateStatement>(statement).node);
    case StatementType::DELETE_STATEMENT:
      return of_write(*downCast<DeleteStatement>(statement).node);
    case StatementType::MERGE_INTO_STATEMENT:
      return of_write(*downCast<MergeIntoStatement>(statement).node);
    case StatementType::CREATE_STATEMENT:
      return StatementReturnType::CHANGED_ROWS;
    case StatementType::EXPLAIN_STATEMENT:
      return StatementReturnType::QUERY_RESULT;
    default:
      return known;
  }
}

void Planner::CreatePlan(std::unique_ptr<SQLStatement> statement) {
  for (auto& [name, type] : parameter_type_hints) {
    type = CurrentType(*binder, type);
  }
  BoundParameterMap parameters{parameter_data, &parameter_type_hints};
  binder->SetParameters(parameters);
  bool resolved = true;
  try {
    auto timer =
      QueryProfiler::Get(context).StartTimer<MetricPlannerBindingTime>();
    auto bound = binder->Bind(*statement);
    binder->CheckPrivileges();
    timer.EndTimer();
    resolved = !parameters.assumes_result_types;
    if (resolved) {
      PlannerPassInput input{context, *binder};
      sdb::optimizer::WrapVariantOutputs(input, bound);
      plan = std::move(bound.plan);
    }
    names = std::move(bound.names);
    types = std::move(bound.types);
  } catch (const std::exception& ex) {
    const auto type = ErrorData{ex}.Type();
    if (type != ExceptionType::PARAMETER_NOT_RESOLVED &&
        (!parameters.assumes_result_types || Exception::IsSystemError(type) ||
         IsMissingName(ex))) {
      throw;
    }
    names = {"unknown"};
    types = {LogicalTypeId::UNKNOWN};
    resolved = false;
    auto& returned = binder->GetStatementProperties().return_type;
    returned = ReturnsWithoutPlan(*statement, returned);
  }
  CheckParameterGaps(*statement);
  if (plan) {
    plan = Decorrelate(*binder, std::move(plan));
  }
  properties = binder->GetStatementProperties();
  properties.parameter_count = statement->named_param_map.size();
  properties.bound_all_parameters = !parameters.rebind && resolved;
  for (const auto& [name, parameter] : parameters.GetParameters()) {
    if (!parameter->return_type.IsValid()) {
      properties.bound_all_parameters = false;
      continue;
    }
    parameter->SetValue(Value{parameter->return_type});
    value_map.emplace(name, parameter);
  }
}

std::shared_ptr<PreparedStatementData> Planner::PrepareSQLStatement(
  std::unique_ptr<SQLStatement> statement, bool keep) {
  auto prepared = std::make_shared<PreparedStatementData>(statement->type);
  prepared->unbound_statement = statement->Copy();
  if (keep) {
    prepared->uses = std::make_shared<sdb::catalog::PlanUses>(context);
  }
  sdb::ConnectionContext::Get(context).SwapUses(prepared->uses);
  binder->SetBindingMode(BindingMode::PREPARE);
  CreatePlan(std::move(statement));
  prepared->names = names;
  prepared->types = types;
  prepared->value_map = std::move(value_map);
  prepared->parameter_type_hints = std::move(parameter_type_hints);
  prepared->properties = properties;
  return prepared;
}

}  // namespace duckdb
