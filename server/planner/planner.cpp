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
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/search/partial_index_scan.hpp"
#include "server/parser/query_node/query_outputs.hpp"
#include "server/parser/statement/visit_query.hpp"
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

// Pre-decorrelation pass: replace LogicalTrigger with LogicalDependentJoin so
// the standard FlattenDependentJoins machinery can decorrelate the trigger
// body.
static void RewriteTriggersToDependent(Binder& binder, LogicalOperator& op) {
  StackDepth::Check();
  for (auto& child : op.children) {
    if (child) {
      RewriteTriggersToDependent(binder, *child);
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
  RewriteTriggersToDependent(binder, *bound);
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

namespace {

StatementReturnType UnresolvedReturnType(const SQLStatement& statement) {
  switch (statement.type) {
    using enum StatementType;
    case DELETE_STATEMENT:
    case INSERT_STATEMENT:
    case MERGE_INTO_STATEMENT:
    case UPDATE_STATEMENT: {
      const QueryNode* write = nullptr;
      VisitQuery(statement, [&](const auto& node) { write = node.get(); });
      return OutputsOf(*write)->empty() ? StatementReturnType::CHANGED_ROWS
                                        : StatementReturnType::QUERY_RESULT;
    }
    case ALTER_STATEMENT:
    case ATTACH_STATEMENT:
    case CHECKPOINT_STATEMENT:
    case COPY_STATEMENT:
    case COPY_DATABASE_STATEMENT:
    case CREATE_STATEMENT:
    case DEALLOCATE_STATEMENT:
    case DETACH_STATEMENT:
    case DISCARD_STATEMENT:
    case DROP_STATEMENT:
    case EXECUTE_JOB_STATEMENT:
    case EXPORT_STATEMENT:
    case IMPORT_STATEMENT:
    case PREPARE_STATEMENT:
    case REINDEX_STATEMENT:
    case SET_STATEMENT:
    case TRANSACTION_STATEMENT:
    case TRUNCATE_STATEMENT:
    case USE_STATEMENT:
    case VACUUM_STATEMENT:
      return StatementReturnType::NOTHING;
    case CALL_STATEMENT:
    case EXECUTE_STATEMENT:
    case EXPLAIN_STATEMENT:
    case LOGICAL_PLAN_STATEMENT:
    case PRAGMA_STATEMENT:
    case SELECT_STATEMENT:
      return StatementReturnType::QUERY_RESULT;
    case ANALYZE_STATEMENT:
    case CREATE_FUNC_STATEMENT:
    case ENUM_SIZE:
    case INVALID_STATEMENT:
    case VARIABLE_SET_STATEMENT:
      break;
  }
  SDB_UNREACHABLE();
}

}  // namespace

void Planner::CreatePlan(std::unique_ptr<SQLStatement> statement) {
  BoundParameterMap parameters{parameter_data, &parameter_type_hints};
  binder->SetParameters(parameters);
  const auto unresolved = UnresolvedReturnType(*statement);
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
        (!parameters.assumes_result_types || Exception::IsSystemError(type))) {
      throw;
    }
    names = {"unknown"};
    types = {LogicalTypeId::UNKNOWN};
    resolved = false;
    binder->GetStatementProperties().return_type = unresolved;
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
  prepared->properties = properties;
  return prepared;
}

}  // namespace duckdb
