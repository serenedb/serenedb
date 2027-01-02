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

#include "server/optimizer/optimizer.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <span>
#include <utility>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/optimizer/aggregate_function_rewriter.hpp"
#include "server/optimizer/aggregate_reuse.hpp"
#include "server/optimizer/build_probe_side.hpp"
#include "server/optimizer/column_lifetime_analyzer.hpp"
#include "server/optimizer/common_aggregate.hpp"
#include "server/optimizer/common_subplan.hpp"
#include "server/optimizer/constant_or_null_simplification.hpp"
#include "server/optimizer/cse.hpp"
#include "server/optimizer/cte_filter_pusher.hpp"
#include "server/optimizer/cte_inlining.hpp"
#include "server/optimizer/distance_filters.hpp"
#include "server/optimizer/distinct_pushdown.hpp"
#include "server/optimizer/empty_result_pullup.hpp"
#include "server/optimizer/execution_rewrites.hpp"
#include "server/optimizer/expression_heuristics.hpp"
#include "server/optimizer/filter_pullup.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/filter_statistics.hpp"
#include "server/optimizer/grouping_sets.hpp"
#include "server/optimizer/in_clause_rewriter.hpp"
#include "server/optimizer/join_elimination.hpp"
#include "server/optimizer/join_filter_pushdown.hpp"
#include "server/optimizer/join_order/optimizer.hpp"
#include "server/optimizer/late_materialization.hpp"
#include "server/optimizer/limit_pushdown.hpp"
#include "server/optimizer/multi_stage_aggregate_rewriter.hpp"
#include "server/optimizer/outer_join_simplification.hpp"
#include "server/optimizer/partial_aggregate_pushdown.hpp"
#include "server/optimizer/partitioned_execution.hpp"
#include "server/optimizer/pass.hpp"
#include "server/optimizer/projection_placement.hpp"
#include "server/optimizer/projection_pullup.hpp"
#include "server/optimizer/read_axes.hpp"
#include "server/optimizer/regex_range_filter.hpp"
#include "server/optimizer/remove_duplicate_groups.hpp"
#include "server/optimizer/remove_redundant_order_keys.hpp"
#include "server/optimizer/remove_unused_columns.hpp"
#include "server/optimizer/row_group_pruner.hpp"
#include "server/optimizer/row_number_rewriter.hpp"
#include "server/optimizer/sampling_pushdown.hpp"
#include "server/optimizer/scalar_fn_pushdown.hpp"
#include "server/optimizer/semi_join_reduction.hpp"
#include "server/optimizer/spatial_join.hpp"
#include "server/optimizer/statistics_propagator.hpp"
#include "server/optimizer/topn.hpp"
#include "server/optimizer/topn_window_elimination.hpp"
#include "server/optimizer/type.hpp"
#include "server/optimizer/type_pushdown.hpp"
#include "server/optimizer/unnest_rewriter.hpp"
#include "server/optimizer/window_self_join.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/operator/execute.hpp"
#include "server/planner/operator/explain.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/prepare.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/secure_view.hpp"
#include "server/planner/plan_verifier.hpp"
#include "server/remote/sql/pushdown.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/profiler/query_profiler.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

Optimizer::Optimizer(Binder& binder, ClientContext& context)
  : context(context),
    binder(binder),
    rewriter(context),
    enable_optimizer(Settings::Get<EnableOptimizerSetting>(context)) {}

void Optimizer::OptimizeExpressions(
  ClientContext& context,
  std::vector<std::unique_ptr<Expression>>& expressions) {
  if (OptimizerDisabled(context, OptimizerType::EXPRESSION_REWRITER)) {
    return;
  }
  ExpressionRewriter rewriter(context);
  LogicalProjection projection(TableIndex(0), std::move(expressions));
  rewriter.VisitOperator(projection);
  expressions = std::move(projection.expressions);
}

std::unique_ptr<Expression> Optimizer::OptimizeExpression(
  ClientContext& context, std::unique_ptr<Expression> expr) {
  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.push_back(std::move(expr));
  OptimizeExpressions(context, expressions);
  return std::move(expressions[0]);
}

static bool WritesPlanAsSQL(const LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PREPARE:
    case LogicalOperatorType::LOGICAL_EXECUTE:
      return absl::c_any_of(
        op.children, [](const auto& child) { return WritesPlanAsSQL(*child); });
    case LogicalOperatorType::LOGICAL_EXPLAIN:
      return downCast<LogicalExplain>(op).explain_type ==
             ExplainType::EXPLAIN_SQL;
    default:
      return false;
  }
}

static bool HasSQLForm(OptimizerType type) {
  switch (type) {
    case OptimizerType::COMPRESSED_MATERIALIZATION:
    case OptimizerType::JOIN_FILTER_PUSHDOWN:
    case OptimizerType::LATE_MATERIALIZATION:
    case OptimizerType::PARTITIONED_EXECUTION:
    case OptimizerType::REMOTE_PUSHDOWN:
    case OptimizerType::ROW_GROUP_PRUNER:
    case OptimizerType::WINDOW_REWRITER:
    case OptimizerType::SCALAR_FN_PUSHDOWN:
    case OptimizerType::SEARCH_CALL_REWRITE:
    case OptimizerType::SPATIAL_JOIN:
    case OptimizerType::TYPE_PUSHDOWN:
      return false;
    default:
      return true;
  }
}

bool Optimizer::OptimizerDisabled(OptimizerType type) {
  if (!enable_optimizer) {
    // all optimizers are disabled
    return true;
  }
  return (becomes_sql && !HasSQLForm(type)) ||
         OptimizerDisabledInternal(context, type);
}

bool Optimizer::OptimizerDisabled(ClientContext& context_p,
                                  OptimizerType type) {
  if (!Settings::Get<EnableOptimizerSetting>(context_p)) {
    // all optimizes are disabled
    return true;
  }
  return OptimizerDisabledInternal(context_p, type);
}

bool Optimizer::OptimizerDisabledInternal(ClientContext& context_p,
                                          OptimizerType type) {
  return (Settings::Get<DisabledOptimizersSetting>(context_p) >>
          std::to_underlying(type)) &
         1;
}

void Optimizer::RunOptimizer(OptimizerType type,
                             absl::FunctionRef<void()> callback) {
  context.InterruptCheck();

  if (OptimizerDisabled(type)) {
    // optimizer is marked as disabled: skip
    return;
  }
  auto& profiler = QueryProfiler::Get(context);
  {
    MetricsTimer optimizer_timer;
    if (profiler.IsEnabled()) {
      auto timer_name = absl::StrCat("optimizer.", magic_enum::enum_name(type));
      absl::AsciiStrToLower(&timer_name);
      optimizer_timer = profiler.StartTimerInternal(std::move(timer_name));
    }
    callback();
  }
  if (plan) {
    Verify(*plan);
  }
}

void Optimizer::Verify(LogicalOperator& op) { LogicalPlanVerifier::Verify(op); }

static bool ContainsDML(const LogicalOperator& op) {
  return LogicalOperatorVisitor::AnyOperator(
    op, [](const LogicalOperator& op) { return op.IsDML(); });
}

static void CollectPointReads(const LogicalOperator& plan,
                              std::vector<TableIndex>& point_reads) {
  LogicalOperatorVisitor::EnumerateOperators(
    plan, [&](const LogicalOperator& op) {
      if (op.type == LogicalOperatorType::LOGICAL_GET) {
        auto& get = downCast<LogicalGet>(op);
        if (get.bind_data && get.bind_data->IsPointRead()) {
          point_reads.push_back(get.table_index);
        }
      }
    });
}

static bool ReadsPointsOnly(const LogicalOperator& plan,
                            std::span<const sdb::catalog::UsedData> reads) {
  if (reads.empty()) {
    return false;
  }
  std::vector<TableIndex> point_reads;
  CollectPointReads(plan, point_reads);
  return absl::c_all_of(reads, [&](const sdb::catalog::UsedData& read) {
    return absl::c_linear_search(point_reads, read.scan);
  });
}

static bool PrunesByLayout(const LogicalOperator& op) {
  return LogicalOperatorVisitor::AnyOperator(op, [](const LogicalOperator& op) {
    if (op.type != LogicalOperatorType::LOGICAL_GET) {
      return false;
    }
    auto& get = downCast<LogicalGet>(op);
    auto& options = get.row_group_order_options;
    // the row groups a partial precomputation skips are numbered by the
    // layout
    return (options && (options->row_group_offset != 0 ||
                        options->leading_null_group_offset != 0)) ||
           !get.scan_partition_indices.empty();
  });
}

static void PlanAgainEveryTime(LogicalOperator& plan) {
  for (optional_ptr<LogicalOperator> op = &plan; op;
       op = op->children.empty() ? nullptr : op->children[0].get()) {
    if (op->type == LogicalOperatorType::LOGICAL_PREPARE) {
      downCast<LogicalPrepare>(*op).prepared->properties.always_require_rebind =
        true;
    } else if (op->type == LogicalOperatorType::LOGICAL_EXECUTE) {
      downCast<LogicalExecute>(*op).prepared->properties.always_require_rebind =
        true;
    } else if (op->type != LogicalOperatorType::LOGICAL_EXPLAIN) {
      break;
    }
  }
}

// Returns true if the plan contains a DML statement inside a CTE body. A
// top-level DML statement is not flagged. COPY TO is side-effecting, but does
// not invalidate table statistics and is deliberately excluded here.
static bool CTEContainsDML(const LogicalOperator& op) {
  return LogicalOperatorVisitor::AnyOperator(op, [](const LogicalOperator& op) {
    return (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
            op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) &&
           !op.children.empty() && ContainsDML(*op.children[0]);
  });
}

void Optimizer::RunBuiltInOptimizers() {
  switch (plan->type) {
    case LogicalOperatorType::LOGICAL_COMMAND:
    case LogicalOperatorType::LOGICAL_PRAGMA:
    case LogicalOperatorType::LOGICAL_SET:
      // skip optimizing simple & often-occurring plans unaffected by rewrites
      if (plan->children.empty()) {
        return;
      }
      break;
    default:
      break;
  }
  const bool compares_lookup = FilterStatisticsOptimizer::ComparesLookup(*plan);
  OptimizerPassInput input{GetContext(), *this};
  RunOptimizer(OptimizerType::SEARCH_CONSTANT_FOLDING,
               [&] { FoldSearchConstants(input, plan); });

  // determine which secure views may expose the statistics of their contents -
  // this runs before any rewrites so that the filters the optimizer pushes into
  // a view are not mistaken for the view restricting its own rows
  LogicalSecureView::AnalyzeStatistics(*plan);

  // first we perform expression rewrites using the ExpressionRewriter
  // this does not change the logical plan structure, but only simplifies the
  // expression trees
  RunOptimizer(OptimizerType::EXPRESSION_REWRITER, [&] {
    rewriter.VisitOperator(*plan);
    ConstantOrNullSimplification constant_or_null_simplification(context);
    plan = constant_or_null_simplification.Optimize(std::move(plan));
    sdb::optimizer::SimplifyDistanceFilters(context, *plan);
  });

  // try to inline CTEs instead of materialization
  RunOptimizer(OptimizerType::CTE_INLINING, [&] {
    CTEInlining cte_inlining(*this);
    plan = cte_inlining.Optimize(std::move(plan));
  });

  // Rewrites AVG(x) -> SUM(x)/COUNT(x) and SUM(x+C) -> SUM(x) + C*COUNT(x)
  RunOptimizer(OptimizerType::AGGREGATE_FUNCTION_REWRITER, [&] {
    AggregateFunctionRewriter aggregate_function_rewriter(*this);
    aggregate_function_rewriter.Optimize(plan);
  });

  // perform filter pullup
  RunOptimizer(OptimizerType::FILTER_PULLUP, [&] {
    FilterPullup filter_pullup(context);
    plan = filter_pullup.Rewrite(std::move(plan));
  });

  RunOptimizer(OptimizerType::SEARCH_CALL_REWRITE,
               [&] { RewriteSearchCalls(input, plan); });

  // perform filter pushdown
  RunOptimizer(OptimizerType::FILTER_PUSHDOWN, [&] {
    FilterPushdown filter_pushdown(
      *this, {.projection_mode =
                FilterPushdown::ProjectionMode::REWRITE_COMPUTED_EXPRESSIONS});
    irs::containers::FlatHashSet<TableIndex> top_bindings;
    filter_pushdown.CheckMarkToSemi(*plan, top_bindings);
    plan = filter_pushdown.Rewrite(std::move(plan));
  });

  FilterStatisticsOptimizer filter_statistics(*this, compares_lookup);
  if (!CTEContainsDML(*plan)) {
    filter_statistics.Optimize(plan);
  }
  filter_statistics.UnwrapJoinConditions(*plan);

  // derive and push filters into materialized CTEs
  RunOptimizer(OptimizerType::CTE_FILTER_PUSHER, [&] {
    CTEFilterPusher cte_filter_pusher(*this);
    plan = cte_filter_pusher.Optimize(std::move(plan));
  });
  CTEFilterPusher::ClearDependencies(*plan);

  RunOptimizer(OptimizerType::SEARCH_SCAN_FINISH,
               [&] { FinishSearchScans(input, plan); });

  RunOptimizer(OptimizerType::REGEX_RANGE, [&] {
    RegexRangeFilter regex_opt;
    plan = regex_opt.Rewrite(std::move(plan));
  });

  RunOptimizer(OptimizerType::IN_CLAUSE, [&] {
    InClauseRewriter ic_rewriter(context, *this);
    plan = ic_rewriter.Rewrite(std::move(plan));
  });

  // rewrite aggregates over multiple grouping sets (ROLLUP/CUBE/GROUPING SETS)
  // into explicit aggregate plans
  bool expands_at_end = OptimizerDisabled(OptimizerType::GROUPING_SETS);
  RunOptimizer(OptimizerType::GROUPING_SETS, [&] {
    GroupingSetsOptimizer grouping_sets_optimizer(
      *this, GroupingSetsOptimizer::Expands::ALL);
    grouping_sets_optimizer.VisitOperator(plan);
    expands_at_end = grouping_sets_optimizer.ExpandsLater();
  });

  // Optional aggregate recipes own their optimizer strategy; DISTINCT
  // aggregates only run as GROUP BYs, so they are always rewritten.
  MultiStageAggregateRewriter aggregate_rewriter(
    *this, AggregateRewritePolicy::UNCONDITIONAL, true);
  aggregate_rewriter.VisitOperator(plan);

  const auto inline_ctes = [&] {
    CTEInlining cte_inlining(*this);
    plan = cte_inlining.Optimize(std::move(plan));
  };
  const auto pull_up_empty_results = [&] {
    EmptyResultPullup empty_result_pullup;
    plan = empty_result_pullup.Optimize(std::move(plan));
  };
  // try to inline CTEs instead of materialization
  RunOptimizer(OptimizerType::CTE_INLINING, inline_ctes);

  // Pulls up empty results
  RunOptimizer(OptimizerType::EMPTY_RESULT_PULLUP, pull_up_empty_results);

  // Replaces some window computations with self-joins
  bool has_window_aggregates = false;
  RunOptimizer(OptimizerType::WINDOW_SELF_JOIN, [&] {
    WindowSelfJoinOptimizer window_self_join_optimizer(*this);
    plan = window_self_join_optimizer.Optimize(std::move(plan));
    has_window_aggregates = window_self_join_optimizer.WasChanged();
  });

  // Pull up projection from joins
  RunOptimizer(OptimizerType::PROJECTION_PULLUP, [&] {
    plan->ResolveOperatorTypes();
    ProjectionPullup projection_pullup(*this, plan);
    projection_pullup.Optimize(plan);
  });

  // Simplifies FULL OUTER -> LEFT/RIGHT OUTER -> INNER if NULLs are filtered
  // anyway
  RunOptimizer(OptimizerType::OUTER_JOIN_SIMPLIFICATION, [&] {
    OuterJoinSimplification outer_join_simplification;
    outer_join_simplification.VisitOperator(*plan);
  });

  // then we perform the join ordering optimization
  // this also rewrites cross products + filters into joins and performs filter
  // pushdowns
  RunOptimizer(OptimizerType::JOIN_ORDER, [&] {
    JoinOrderOptimizer optimizer(context);
    plan = optimizer.Optimize(std::move(plan));
  });

  // Reuse exact aggregate payloads exposed by filtering SEMI joins.
  RunOptimizer(OptimizerType::AGGREGATE_REUSE, [&] {
    plan->ResolveOperatorTypes();
    AggregateReuseOptimizer aggregate_reuse(*this);
    aggregate_reuse.CollectCTEs(*plan);
    aggregate_reuse.VisitOperator(plan);
  });

  RunOptimizer(OptimizerType::SEMI_JOIN_REDUCTION, [&] {
    SemiJoinReduction semi_join_reduction(*this);
    semi_join_reduction.VisitOperator(plan);
  });

  // Pre-aggregate SUM/COUNT below joins when GROUP BY is on dimension columns
  // and the fact side dominates cardinality -- reduces probe-side work.
  RunOptimizer(OptimizerType::PARTIAL_AGGREGATE_PUSHDOWN, [&] {
    PartialAggregatePushdown partial_aggregate_pushdown(*this);
    partial_aggregate_pushdown.VisitOperator(plan);
  });

  RunOptimizer(OptimizerType::JOIN_ELIMINATION, [&] {
    bool removed_join;
    do {
      JoinElimination join_elimination;
      plan = join_elimination.Optimize(std::move(plan));
      removed_join = join_elimination.RemovedJoin();
    } while (removed_join);
  });

  RunOptimizer(OptimizerType::REDUNDANT_ORDER_KEYS, [&] {
    RemoveRedundantOrderKeys remove_redundant_order_keys;
    remove_redundant_order_keys.Optimize(*plan);
  });

  // rewrites UNNESTs over the distinct keys of correlated rows by moving them
  // to the projection
  RunOptimizer(OptimizerType::UNNEST_REWRITER, [&] {
    UnnestRewriter unnest_rewriter{context};
    plan = unnest_rewriter.Optimize(std::move(plan));
  });

  // removes unused columns
  RunOptimizer(OptimizerType::UNUSED_COLUMNS, [&] {
    RemoveUnusedColumns unused(*this);
    unused.VisitOperator(plan);
  });
  if (has_window_aggregates) {
    plan = LowerMandatoryAggregateRewrites(std::move(plan), true);
  }

  // Remove duplicate groups from aggregates
  RunOptimizer(OptimizerType::DUPLICATE_GROUPS, [&] {
    RemoveDuplicateGroups remove(*this);
    remove.VisitOperator(*plan);
  });

  // then we extract common subexpressions inside the different operators
  RunOptimizer(OptimizerType::COMMON_SUBEXPRESSIONS, [&] {
    CommonSubExpressionOptimizer cse_optimizer(binder);
    cse_optimizer.VisitOperator(*plan);
  });

  // creates projection maps so unused columns are projected out early
  RunOptimizer(OptimizerType::COLUMN_LIFETIME, [&] {
    ColumnLifetimeAnalyzer column_lifetime(*this, *plan, true);
    column_lifetime.VisitOperator(*plan);
  });

  // Once we know the column lifetime, we have more information regarding
  // what relations should be the build side/probe side.
  RunOptimizer(OptimizerType::BUILD_SIDE_PROBE_SIDE, [&] {
    BuildProbeSideOptimizer build_probe_side_optimizer(context, *plan);
    build_probe_side_optimizer.VisitOperator(*plan);
  });

  // convert common subplans into materialized CTEs
  // Skip when the plan contains a DML CTE: table statistics are stale at plan
  // time and could cause incorrect deduplication of scans across a DML
  // boundary.
  if (!CTEContainsDML(*plan)) {
    RunOptimizer(OptimizerType::COMMON_SUBPLAN, [&] {
      CommonSubplanOptimizer common_subplan_optimizer(*this);
      plan = common_subplan_optimizer.Optimize(std::move(plan));
    });
  }

  // pushes LIMIT below PROJECTION
  RunOptimizer(OptimizerType::LIMIT_PUSHDOWN, [&] {
    LimitPushdown limit_pushdown;
    plan = limit_pushdown.Optimize(std::move(plan));
  });

  RunOptimizer(OptimizerType::ROW_GROUP_PRUNER, [&] {
    RowGroupPruner row_group_pruner(context);
    plan = row_group_pruner.Optimize(std::move(plan));
  });

  // perform sampling pushdown
  RunOptimizer(OptimizerType::SAMPLING_PUSHDOWN, [&] {
    SamplingPushdown sampling_pushdown(context);
    plan = sampling_pushdown.Optimize(std::move(plan));
  });

  // transform ORDER BY + LIMIT to TopN
  RunOptimizer(OptimizerType::TOP_N, [&] {
    TopN topn(context);
    plan = topn.Optimize(std::move(plan));
  });

  // try to use late materialization
  RunOptimizer(OptimizerType::LATE_MATERIALIZATION, [&] {
    LateMaterialization late_materialization(*this);
    plan = late_materialization.Optimize(std::move(plan));
  });

  // perform statistics propagation
  // DML CTEs can invalidate the table statistics captured during planning.
  column_binding_map_t<std::unique_ptr<BaseStatistics>> statistics_map;
  bool propagated_statistics = false;
  bool removed_expressions = false;
  bool emptied_operators = false;
  if (!CTEContainsDML(*plan)) {
    RunOptimizer(OptimizerType::STATISTICS_PROPAGATION, [&] {
      StatisticsPropagator propagator(*this, plan);
      propagator.PropagateStatistics(plan);
      statistics_map = propagator.GetStatisticsMap();
      propagated_statistics = true;
      removed_expressions = propagator.HasRemovedExpressions();
      emptied_operators = propagator.HasEmptiedOperators();
    });
  }
  if (emptied_operators) {
    RunOptimizer(OptimizerType::EMPTY_RESULT_PULLUP, pull_up_empty_results);
    RunOptimizer(OptimizerType::CTE_INLINING, inline_ctes);
    removed_expressions = true;
  }
  if (propagated_statistics) {
    MultiStageAggregateRewriter costed_rewriter(
      *this, AggregateRewritePolicy::COST_BASED, false, statistics_map);
    costed_rewriter.VisitOperator(plan);
    if (costed_rewriter.WasChanged()) {
      StatisticsPropagator propagator(*this, plan);
      propagator.PropagateStatistics(plan);
      statistics_map = propagator.GetStatisticsMap();
      removed_expressions |= propagator.HasRemovedExpressions();
    }
    RunOptimizer(OptimizerType::PROJECTION_PLACEMENT, [&] {
      ProjectionPlacementOptimizer projection_placement(*this, statistics_map);
      projection_placement.Optimize(plan);
    });
  }

  // rewrite row_number window function + filter on row_number to aggregate
  RunOptimizer(OptimizerType::TOP_N_WINDOW_ELIMINATION, [&] {
    TopNWindowElimination topn_window_elimination(context, *this);
    plan = topn_window_elimination.Optimize(std::move(plan));
  });

  // remove duplicate aggregates
  RunOptimizer(OptimizerType::COMMON_AGGREGATE, [&] {
    CommonAggregateOptimizer common_aggregate;
    common_aggregate.VisitOperator(*plan);
  });

  if (FilterPushdown::ExtendScanFilters(*this, plan)) {
    LogicalOperatorVisitor::ClearProjectionMaps(*plan);
    removed_expressions = true;
  }

  // statistics propagation removes filters, join conditions and aggregate
  // children that it proves redundant. this can leave columns in a scan that
  // nothing references any more - prune them again
  if (removed_expressions) {
    RunOptimizer(OptimizerType::UNUSED_COLUMNS, [&] {
      // RemoveUnusedColumns renumbers bindings, so RemapProjectionMap can match
      // a stale binding to a different column rather than dropping it
      LogicalOperatorVisitor::ClearProjectionMaps(*plan);
      RemoveUnusedColumns unused(*this);
      unused.VisitOperator(plan);
    });
  }

  // creates projection maps so unused columns are projected out early
  RunOptimizer(OptimizerType::COLUMN_LIFETIME, [&] {
    ColumnLifetimeAnalyzer column_lifetime(*this, *plan, true);
    column_lifetime.VisitOperator(*plan);
  });

  // apply simple expression heuristics to get an initial reordering
  RunOptimizer(OptimizerType::REORDER_FILTER, [&] {
    ExpressionHeuristics expression_heuristics(*this);
    plan = expression_heuristics.Rewrite(std::move(plan));
  });

  // split pipelines into partitions and union them back together
  RunOptimizer(OptimizerType::PARTITIONED_EXECUTION, [&] {
    PartitionedExecution partitioned_execution(*this, plan);
    partitioned_execution.Optimize(plan);
  });

  // Generate join filters before row-number and scan-expression rewrites.
  RunOptimizer(OptimizerType::JOIN_FILTER_PUSHDOWN, [&] {
    JoinFilterPushdownOptimizer join_filter_pushdown(*this);
    join_filter_pushdown.Optimize(*plan);
  });

  // Rewrite ROW_NUMBER() OVER() window functions to use the row_number virtual
  // column
  RunOptimizer(OptimizerType::WINDOW_REWRITER, [&] {
    RowNumberRewriter window_rewriter(context);
    plan = window_rewriter.Optimize(std::move(plan));
  });

  // Push down type casts in SELECT e.g. SELECT num::UHUGEINT to file readers.
  RunOptimizer(OptimizerType::TYPE_PUSHDOWN, [&] {
    TypePushdown type_pushdown(context);
    plan = type_pushdown.Optimize(std::move(plan));
  });

  // Pushdown scalar functions in SELECT like SELECT strlen(str) to readers
  RunOptimizer(OptimizerType::SCALAR_FN_PUSHDOWN, [&] {
    ScalarFnPushdown fn_pushdown(context);
    plan = fn_pushdown.Optimize(std::move(plan));
  });

  RunOptimizer(OptimizerType::SPATIAL_JOIN,
               [&] { sdb::optimizer::PlanSpatialJoins(context, plan); });
  RunOptimizer(OptimizerType::REMOTE_PUSHDOWN,
               [&] { sdb::remote::PushOrderAndLimit(input, plan); });
  RunOptimizer(OptimizerType::EXPRESSION_REWRITER,
               [&] { ExecutionRewrites().VisitOperator(*plan); });
  RunOptimizer(OptimizerType::SCALAR_FN_PUSHDOWN,
               [&] { sdb::optimizer::PlanReadAxes(*plan); });
  RunOptimizer(OptimizerType::DISTINCT_PUSHDOWN,
               [&] { DistinctPushdown::Optimize(*plan); });
  if (expands_at_end) {
    plan = LowerMandatoryAggregateRewrites(std::move(plan), true);
  }
}

std::unique_ptr<LogicalOperator> Optimizer::LowerMandatoryAggregateRewrites(
  std::unique_ptr<LogicalOperator> plan_p, bool lower_distinct) {
  Verify(*plan_p);
  GroupingSetsOptimizer grouping_sets_optimizer(
    *this, lower_distinct ? GroupingSetsOptimizer::Expands::DISTINCT
                          : GroupingSetsOptimizer::Expands::MANDATORY);
  grouping_sets_optimizer.VisitOperator(plan_p);
  MultiStageAggregateRewriter aggregate_rewriter(
    *this, AggregateRewritePolicy::MANDATORY, lower_distinct);
  aggregate_rewriter.VisitOperator(plan_p);
  Verify(*plan_p);
  return plan_p;
}

std::unique_ptr<LogicalOperator> Optimizer::Optimize(
  std::unique_ptr<LogicalOperator> plan_p) {
  plan_p =
    LowerMandatoryAggregateRewrites(std::move(plan_p), !enable_optimizer);
  if (!enable_optimizer) {
    CTEFilterPusher::ClearDependencies(*plan_p);
    return plan_p;
  }
  Verify(*plan_p);

  becomes_sql = WritesPlanAsSQL(*plan_p);
  this->plan = std::move(plan_p);

  RunBuiltInOptimizers();

  if (binder.GetStatementProperties().always_require_rebind) {
    PlanAgainEveryTime(*plan);
  }
  if (auto* uses = sdb::ConnectionContext::Get(context).Uses()) {
    if (ReadsPointsOnly(*plan, uses->Data())) {
      uses->ReadsPointsOnly();
    }
    if (PrunesByLayout(*plan)) {
      uses->DependsOnSegments();
    }
  }
  Verify(*plan);

  return std::move(plan);
}

std::unique_ptr<Expression> Optimizer::BindBuiltin(
  std::string_view name, std::vector<std::unique_ptr<Expression>> children) {
  return BindBuiltinScalarExpression(context, name, std::move(children));
}

}  // namespace duckdb
