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

#include <utility>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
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
#include "server/session/prepared_statement.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/profiler/query_profiler.hpp"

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
  if (plan->RequireOptimizer()) {
    {
      auto optimizer_timer = profiler.StartTimer<MetricOptimizerTotalTime>();
      Optimizer optimizer(*binder, context);
      plan = optimizer.Optimize(std::move(plan));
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
  for (auto& child : op.children) {
    if (!child || child->type != LogicalOperatorType::LOGICAL_TRIGGER) {
      continue;
    }
    auto& trig = downCast<LogicalTrigger>(*child);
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
    child = std::move(dep_join);
  }
  if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    PlanSearchJoin(binder.context, plan);
  }
}

#ifdef DEBUG

static bool IsCanonicalComparisonJoin(const LogicalOperator& plan) {
  if (plan.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
      plan.type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
    auto& join = downCast<LogicalComparisonJoin>(plan);
    const JoinTables tables{*join.children[0], *join.children[1]};
    for (auto& condition : join.conditions) {
      if (!condition.IsComparison()) {
        continue;
      }
      auto left_side = JoinSide::GetCurrentJoinSide(condition.GetLHS(),
                                                    tables.left, tables.right);
      auto right_side = JoinSide::GetCurrentJoinSide(condition.GetRHS(),
                                                     tables.left, tables.right);
      // A condition side can be independent of both children, for example a
      // constant or an outer reference. It is non-canonical only when it
      // requires the opposite child or both children.
      if (left_side == JoinSide::RIGHT || left_side == JoinSide::BOTH ||
          right_side == JoinSide::LEFT || right_side == JoinSide::BOTH) {
        return false;
      }
    }
  }
  return true;
}

static bool VerifyPlannedExpressions(const LogicalOperator& plan) {
  return !LogicalOperatorVisitor::AnyOperator(
    plan, [](const LogicalOperator& op) {
      return LogicalOperatorVisitor::AnyExpression(
        op, [](const Expression& expression) {
          return expression.HasSubquery() ||
                 ExpressionIterator::AnyExpression<BoundColumnRefExpression>(
                   expression, [](const BoundColumnRefExpression& column_ref) {
                     return column_ref.Depth() != 0;
                   });
        });
    });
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
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE),
    ERR_MSG("could not determine data type of parameter $", unused));
}

void Planner::RequireValues() const {
  static const identifier_map_t<Value> kNoValues;
  PreparedStatement::VerifyParameters(kNoValues, value_map, &context);
}

std::unique_ptr<LogicalOperator> Planner::Decorrelate(
  Binder& binder, std::unique_ptr<LogicalOperator> bound) {
  PrepareDependentJoins(binder, bound);
  RecursiveDependentJoinPlanner::Plan(binder, bound);
  bound =
    FlattenDependentJoins::DecorrelateIndependent(binder, std::move(bound));
  sdb::connector::FilterPartialIndexScans(binder.context, bound);
  D_ASSERT_V(!LogicalOperatorVisitor::Contains(
    *bound, LogicalOperatorType::LOGICAL_DEPENDENT_JOIN));
  D_ASSERT_V(VerifyPlannedExpressions(*bound));
  D_ASSERT_V(
    LogicalOperatorVisitor::AllOperators(*bound, IsCanonicalComparisonJoin));
  LogicalPlanVerifier::Verify(*bound);
  return bound;
}

static bool IsMissingName(const irs::SqlError& error) {
  switch (error.Code()) {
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

void Planner::CreatePlan(std::unique_ptr<SQLStatement> statement,
                         const identifier_map_t<BoundParameterData>& arguments,
                         bool has_values) {
  for (auto& [name, type] : parameter_type_hints) {
    type = CurrentType(*binder, type);
  }
  BoundParameterMap parameters{.arguments = arguments,
                               .hints = parameter_type_hints};
  binder->SetParameters(parameters);
  bool resolved = true;
  const auto leave_unresolved = [&] {
    names = {"unknown"};
    types = {LogicalTypeId::UNKNOWN};
    resolved = false;
    auto& returned = binder->GetStatementProperties().return_type;
    returned = ReturnsWithoutPlan(*statement, returned);
  };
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
    } else {
      binder->Reads().Keep(std::move(bound.plan));
    }
    names = std::move(bound.names);
    types = std::move(bound.types);
  } catch (const irs::IndeterminateDatatype&) {
    if (has_values) {
      value_map = std::move(parameters.bindings);
      RequireValues();
      throw;
    }
    leave_unresolved();
  } catch (const irs::SqlError& error) {
    if (!parameters.assumes_result_types || IsMissingName(error)) {
      throw;
    }
    leave_unresolved();
  }
  CheckParameterGaps(*statement);
  if (plan) {
    plan = Decorrelate(*binder, std::move(plan));
  }
  properties = binder->GetStatementProperties();
  properties.parameter_count = statement->named_param_map.size();
  value_map = std::move(parameters.bindings);
  properties.bound_all_parameters =
    !parameters.rebind && resolved &&
    absl::c_all_of(value_map, [](const auto& entry) {
      return entry.second->return_type.IsValid();
    });
  if (has_values && !properties.bound_all_parameters) {
    RequireValues();
    LogicalType::ThrowUnresolved();
  }
  absl::erase_if(value_map, [](const auto& entry) {
    const auto& parameter = entry.second;
    if (!parameter->return_type.IsValid()) {
      return true;
    }
    parameter->SetValue(Value{parameter->return_type});
    return false;
  });
}

std::shared_ptr<PreparedStatementData> Planner::PrepareSQLStatement(
  std::unique_ptr<SQLStatement> statement, bool keep,
  const identifier_map_t<BoundParameterData>* values) {
  static const identifier_map_t<BoundParameterData> kNoValues;
  auto prepared = std::make_shared<PreparedStatementData>(statement->type);
  prepared->unbound_statement = statement->Copy();
  if (keep) {
    prepared->uses = std::make_shared<sdb::catalog::PlanUses>(context);
  }
  sdb::ConnectionContext::Get(context).SwapUses(prepared->uses);
  binder->SetBindingMode(BindingMode::PREPARE);
  CreatePlan(std::move(statement), values ? *values : kNoValues,
             values != nullptr);
  properties.always_require_rebind |= prepared->uses && prepared->uses->files;
  prepared->names = std::move(names);
  prepared->types = std::move(types);
  prepared->value_map = std::move(value_map);
  prepared->parameter_type_hints = std::move(parameter_type_hints);
  prepared->properties = properties;
  return prepared;
}

}  // namespace duckdb
