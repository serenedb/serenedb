#include "iresearch/optimizer/optimizer.hpp"

#include "iresearch/common/enums/optimizer_type.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/optimizer/build_probe_side_optimizer.hpp"
#include "iresearch/optimizer/column_lifetime_analyzer.hpp"
#include "iresearch/optimizer/common_aggregate_optimizer.hpp"
#include "iresearch/optimizer/constant_or_null_simplification.hpp"
#include "iresearch/optimizer/cse_optimizer.hpp"
#include "iresearch/optimizer/cte_inlining.hpp"
#include "iresearch/optimizer/cte_filter_pusher.hpp"
#include "iresearch/optimizer/deliminator.hpp"
#include "iresearch/optimizer/multi_stage_aggregate_rewriter.hpp"
#include "iresearch/optimizer/empty_result_pullup.hpp"
#include "iresearch/optimizer/expression_heuristics.hpp"
#include "iresearch/optimizer/filter_statistics.hpp"
#include "iresearch/optimizer/filter_pullup.hpp"
#include "iresearch/optimizer/filter_pushdown.hpp"
#include "iresearch/optimizer/grouping_sets_optimizer.hpp"
#include "iresearch/optimizer/in_clause_rewriter.hpp"
#include "iresearch/optimizer/join_elimination.hpp"
#include "iresearch/optimizer/join_filter_pushdown_optimizer.hpp"
#include "iresearch/optimizer/join_order/join_order_optimizer.hpp"
#include "iresearch/optimizer/limit_pushdown.hpp"
#include "iresearch/optimizer/regex_range_filter.hpp"
#include "iresearch/optimizer/remove_duplicate_groups.hpp"
#include "iresearch/optimizer/remove_redundant_order_keys.hpp"
#include "iresearch/optimizer/remove_unused_columns.hpp"
#include "iresearch/optimizer/row_group_pruner.hpp"
#include "iresearch/optimizer/rule/distinct_aggregate_optimizer.hpp"
#include "iresearch/optimizer/rule/equal_or_null_simplification.hpp"
#include "iresearch/optimizer/rule/empty_needle_removal.hpp"
#include "iresearch/optimizer/rule/in_clause_simplification.hpp"
#include "iresearch/optimizer/rule/join_dependent_filter.hpp"
#include "iresearch/optimizer/rule/list.hpp"
#include "iresearch/optimizer/sampling_pushdown.hpp"
#include "iresearch/optimizer/scalar_fn_pushdown.hpp"
#include "iresearch/optimizer/statistics_propagator.hpp"
#include "iresearch/optimizer/aggregate_function_rewriter.hpp"
#include "iresearch/optimizer/aggregate_reuse.hpp"
#include "iresearch/optimizer/topn_optimizer.hpp"
#include "iresearch/optimizer/topn_window_elimination.hpp"
#include "iresearch/optimizer/type_pushdown.hpp"
#include "iresearch/optimizer/unnest_rewriter.hpp"
#include "iresearch/optimizer/late_materialization.hpp"
#include "iresearch/optimizer/common_subplan_optimizer.hpp"
#include "iresearch/optimizer/partitioned_execution.hpp"
#include "iresearch/optimizer/window_self_join.hpp"
#include "iresearch/optimizer/row_number_rewriter.hpp"
#include "iresearch/optimizer/optimizer_extension.hpp"
#include "iresearch/optimizer/outer_join_simplification.hpp"
#include "iresearch/optimizer/partial_aggregate_pushdown.hpp"
#include "iresearch/optimizer/projection_pullup.hpp"
#include "iresearch/optimizer/projection_placement.hpp"
#include "iresearch/optimizer/rule/contains_to_in_clause.hpp"
#include "iresearch/optimizer/rule/monotone_preimage.hpp"
#include "iresearch/optimizer/rule/predicate_factoring.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/logical_plan_verifier.hpp"
#include "iresearch/planner/planner.hpp"
#include "iresearch/planner/operator/logical_execute.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_prepare.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_secure_view.hpp"
#include "iresearch/optimizer/remote_pushdown_optimizer.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/settings.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

Optimizer::Optimizer(Binder &binder, ClientContext &context)
    : context(context), binder(binder), rewriter(context),
      enable_optimizer(Settings::Get<EnableOptimizerSetting>(context)),
      optimizer_extensions(OptimizerExtension::Iterate(context)) {
	AddExpressionRules(rewriter);
}

void Optimizer::AddExpressionRules(ExpressionRewriter &rewriter) {
	rewriter.rules.push_back(std::make_unique<ConstantFoldingRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<ConcatFlatteningRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<StructExtractStructPackFoldingRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<ListExtractListValueFoldingRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<InvokeInliningRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<ListTransformUnrollingRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<DistributivityRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<ArithmeticSimplificationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<LeastGreatestSimplificationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<CaseSimplificationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<ConjunctionSimplificationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<DatePartSimplificationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<MonotonePredicateRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<DateTruncSimplificationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<ComparisonSimplificationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<RowComparisonSimplificationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<InClauseSimplificationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<InEnumSimplificationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<EnumCompareSimplificationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<EqualOrNullSimplification>(rewriter));
	rewriter.rules.push_back(std::make_unique<MoveConstantsRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<MoveUnaryMinusRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<MonotonePreimageRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<LikeOptimizationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<StringPrefixRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<InstrPrefixRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<OctetLengthRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<EmptinessRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<OrderedAggregateOptimizer>(rewriter));
	rewriter.rules.push_back(std::make_unique<DistinctAggregateOptimizer>(rewriter));
	rewriter.rules.push_back(std::make_unique<DistinctWindowedOptimizer>(rewriter));
	rewriter.rules.push_back(std::make_unique<RegexOptimizationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<RegexpReplaceExtractRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<EmptyNeedleRemovalRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<NoopReplaceRemovalRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<EnumComparisonRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<JoinDependentFilterRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<TimeStampComparison>(rewriter));
	rewriter.rules.push_back(std::make_unique<PredicateFactoringRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<ListComprehensionRewriteRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<ContainsToInClauseRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<NotComparisonSimplificationRule>(rewriter));
	rewriter.rules.push_back(std::make_unique<NotConjunctionSimplificationRule>(rewriter));

#ifdef DEBUG
	for (auto &rule : rewriter.rules) {
		// root not defined in rule
		D_ASSERT(rule->root);
	}
#endif
}

void Optimizer::OptimizeExpressions(ClientContext &context, std::vector<std::unique_ptr<Expression>> &expressions) {
	if (OptimizerDisabled(context, OptimizerType::EXPRESSION_REWRITER)) {
		return;
	}
	ExpressionRewriter rewriter(context);
	AddExpressionRules(rewriter);
	LogicalProjection projection(TableIndex(0), std::move(expressions));
	rewriter.VisitOperator(projection);
	expressions = std::move(projection.expressions);
}

std::unique_ptr<Expression> Optimizer::OptimizeExpression(ClientContext &context, std::unique_ptr<Expression> expr) {
	std::vector<std::unique_ptr<Expression>> expressions;
	expressions.push_back(std::move(expr));
	OptimizeExpressions(context, expressions);
	return std::move(expressions[0]);
}

ClientContext &Optimizer::GetContext() {
	return context;
}

bool Optimizer::OptimizerDisabled(OptimizerType type) {
	if (!enable_optimizer) {
		// all optimizers are disabled
		return true;
	}
	return OptimizerDisabledInternal(context, type);
}

bool Optimizer::OptimizerDisabled(ClientContext &context_p, OptimizerType type) {
	if (!Settings::Get<EnableOptimizerSetting>(context_p)) {
		// all optimizes are disabled
		return true;
	}
	return OptimizerDisabledInternal(context_p, type);
}

bool Optimizer::OptimizerDisabledInternal(ClientContext &context_p, OptimizerType type) {
	auto &client_config = ClientConfig::GetConfig(context_p);
	if (client_config.has_disabled_optimizers) {
		return client_config.disabled_optimizers.contains(type);
	}
	auto &config = DBConfig::GetConfig(context_p);
	return config.options.disabled_optimizers.contains(type);
}

void Optimizer::RunOptimizer(OptimizerType type, const std::function<void()> &callback) {
	context.InterruptCheck();

	if (OptimizerDisabled(type)) {
		// optimizer is marked as disabled: skip
		return;
	}
	auto &profiler = QueryProfiler::Get(context);
	{
		MetricsTimer optimizer_timer;
		if (profiler.IsEnabled()) {
			auto timer_name = absl::StrCat("optimizer.", magic_enum::enum_name(type));
			absl::AsciiStrToLower(&timer_name);
			optimizer_timer = profiler.StartTimerInternal(std::move(timer_name));
		}
		// Fire anchored Before-rules registered for this built-in pass.
		for (auto &ext : optimizer_extensions) {
			if (!ext.rule || ext.anchor != type || ext.where != OptimizerHookPosition::Before) {
				continue;
			}
			OptimizerExtensionInput input {GetContext(), *this, ext.optimizer_info.get()};
			ext.rule(input, plan);
			if (plan) {
				Verify(*plan);
			}
		}
		callback();
		// Fire anchored After-rules registered for this built-in pass.
		for (auto &ext : optimizer_extensions) {
			if (!ext.rule || ext.anchor != type || ext.where != OptimizerHookPosition::After) {
				continue;
			}
			OptimizerExtensionInput input {GetContext(), *this, ext.optimizer_info.get()};
			ext.rule(input, plan);
			if (plan) {
				Verify(*plan);
			}
		}
	}
	if (plan) {
		Verify(*plan);
	}
}

void Optimizer::Verify(LogicalOperator &op) {
	LogicalPlanVerifier::Verify(context, op);
}

// RemoveUnusedColumns renumbers bindings, so RemapProjectionMap can match a stale binding to a
// different column rather than dropping it
static void ClearProjectionMaps(LogicalOperator &op) {
	for (idx_t child_index = 0; child_index < op.children.size(); child_index++) {
		if (auto projection_map = LogicalOperatorVisitor::GetProjectionMap(op, child_index)) {
			projection_map->clear();
		}
		ClearProjectionMaps(*op.children[child_index]);
	}
}

static bool ContainsDML(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_INSERT:
	case LogicalOperatorType::LOGICAL_UPDATE:
	case LogicalOperatorType::LOGICAL_DELETE:
	case LogicalOperatorType::LOGICAL_MERGE_INTO:
		return true;
	default:
		break;
	}
	for (auto &child : op.children) {
		if (ContainsDML(*child)) {
			return true;
		}
	}
	return false;
}

static bool ContainsUnversionedData(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		if (!get.bind_data || !get.bind_data->RegistersDataVersions()) {
			return true;
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_EXECUTE && op.children.empty() &&
	    op.Cast<LogicalExecute>().prepared->properties.always_require_rebind) {
		return true;
	}
	for (auto &child : op.children) {
		if (ContainsUnversionedData(*child)) {
			return true;
		}
	}
	return false;
}

static void CollectPointReads(const LogicalOperator &op, std::vector<TableIndex> &point_reads) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		if (get.bind_data && get.bind_data->IsPointRead()) {
			point_reads.push_back(get.table_index);
		}
	}
	for (auto &child : op.children) {
		CollectPointReads(*child, point_reads);
	}
}

static bool ReadsPointsOnly(const LogicalOperator &plan, const std::vector<StatementProperties::DataRead> &reads) {
	if (reads.empty()) {
		return false;
	}
	std::vector<TableIndex> point_reads;
	CollectPointReads(plan, point_reads);
	return absl::c_all_of(reads, [&](const StatementProperties::DataRead &read) {
		return absl::c_linear_search(point_reads, read.table_index);
	});
}

static bool PrunesByLayout(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto &options = get.row_group_order_options;
		if (options && (options->row_group_offset != 0 || options->leading_null_group_offset != 0)) {
			return true;
		}
		if (!get.scan_partition_indices.empty()) {
			// the row groups a partial precomputation skips are numbered by the layout
			return true;
		}
	}
	for (auto &child : op.children) {
		if (PrunesByLayout(*child)) {
			return true;
		}
	}
	return false;
}

template <class VISIT>
static void VisitPreparedStatements(LogicalOperator &plan, VISIT &&visit) {
	for (optional_ptr<LogicalOperator> op = &plan; op; op = op->children.empty() ? nullptr : op->children[0].get()) {
		if (op->type == LogicalOperatorType::LOGICAL_PREPARE) {
			visit(plan, *op->Cast<LogicalPrepare>().prepared);
		} else if (op->type == LogicalOperatorType::LOGICAL_EXECUTE) {
			if (op->Cast<LogicalExecute>().replaces_plan) {
				visit(*op->children[0], *op->Cast<LogicalExecute>().prepared);
			}
		} else if (op->type != LogicalOperatorType::LOGICAL_EXPLAIN) {
			break;
		}
	}
}

void Optimizer::TrackDataVersions(LogicalOperator &plan) {
	VisitPreparedStatements(plan, [](const LogicalOperator &planned, PreparedStatementData &prepared) {
		if (!prepared.properties.read_databases.empty() && ContainsUnversionedData(planned)) {
			prepared.properties.always_require_rebind = true;
		}
	});
}

// Returns true if the plan contains a DML statement inside a CTE body. A top-level
// DML statement is not flagged. COPY TO is side-effecting, but does not invalidate
// table statistics and is deliberately excluded here.
static bool CTEContainsDML(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
	    op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		if (!op.children.empty() && ContainsDML(*op.children[0])) {
			return true;
		}
	}
	for (auto &child : op.children) {
		if (CTEContainsDML(*child)) {
			return true;
		}
	}
	return false;
}

void Optimizer::OptimizeStatement(Binder &binder, ClientContext &context, std::unique_ptr<SQLStatement> &statement) {
	if (!Settings::Get<EnableOptimizerSetting>(context) || DatabaseManager::Get(context).GetRemoteCatalogCount() == 0) {
		return;
	}
	// if we have any remote catalogs attached then pushdown into remote
	Optimizer optimizer(binder, context);
	optimizer.RunOptimizer(OptimizerType::REMOTE_PUSHDOWN, [&] {
		RemotePushdownOptimizer pushdown(binder);
		pushdown.Rewrite(statement);
		pushdown.RevertUnshippedFolds();
	});
}

void Optimizer::RunBuiltInOptimizers() {
	switch (plan->type) {
	case LogicalOperatorType::LOGICAL_TRANSACTION:
	case LogicalOperatorType::LOGICAL_PRAGMA:
	case LogicalOperatorType::LOGICAL_SET:
	case LogicalOperatorType::LOGICAL_ATTACH:
	case LogicalOperatorType::LOGICAL_CREATE_SECRET:
	case LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR:
		// skip optimizing simple & often-occurring plans unaffected by rewrites
		if (plan->children.empty()) {
			return;
		}
		break;
	default:
		break;
	}
	// determine which secure views may expose the statistics of their contents - this runs before any rewrites so
	// that the filters the optimizer pushes into a view are not mistaken for the view restricting its own rows
	LogicalSecureView::AnalyzeStatistics(*plan);

	// first we perform expression rewrites using the ExpressionRewriter
	// this does not change the logical plan structure, but only simplifies the expression trees
	RunOptimizer(OptimizerType::EXPRESSION_REWRITER, [&]() {
		rewriter.VisitOperator(*plan);
		ConstantOrNullSimplification constant_or_null_simplification(context);
		plan = constant_or_null_simplification.Optimize(std::move(plan));
	});

	// try to inline CTEs instead of materialization
	RunOptimizer(OptimizerType::CTE_INLINING, [&]() {
		CTEInlining cte_inlining(*this);
		plan = cte_inlining.Optimize(std::move(plan));
	});

	// Rewrites AVG(x) -> SUM(x)/COUNT(x) and SUM(x+C) -> SUM(x) + C*COUNT(x)
	RunOptimizer(OptimizerType::AGGREGATE_FUNCTION_REWRITER, [&]() {
		AggregateFunctionRewriter aggregate_function_rewriter(*this);
		aggregate_function_rewriter.Optimize(plan);
	});

	// perform filter pullup
	RunOptimizer(OptimizerType::FILTER_PULLUP, [&]() {
		FilterPullup filter_pullup;
		plan = filter_pullup.Rewrite(std::move(plan));
	});

	// perform filter pushdown
	RunOptimizer(OptimizerType::FILTER_PUSHDOWN, [&]() {
		FilterPushdown filter_pushdown(*this, true, FilterPushdown::ProjectionMode::REWRITE_COMPUTED_EXPRESSIONS);
		irs::containers::NodeHashSet<TableIndex> top_bindings;
		filter_pushdown.CheckMarkToSemi(*plan, top_bindings);
		plan = filter_pushdown.Rewrite(std::move(plan));
	});

	if (!CTEContainsDML(*plan)) {
		FilterStatisticsOptimizer filter_statistics(*this);
		filter_statistics.Optimize(plan);
	}

	// derive and push filters into materialized CTEs
	RunOptimizer(OptimizerType::CTE_FILTER_PUSHER, [&]() {
		CTEFilterPusher cte_filter_pusher(*this);
		plan = cte_filter_pusher.Optimize(std::move(plan));
	});
	CTEFilterPusher::ClearDependencies(*plan);

	RunOptimizer(OptimizerType::REGEX_RANGE, [&]() {
		RegexRangeFilter regex_opt;
		plan = regex_opt.Rewrite(std::move(plan));
	});

	RunOptimizer(OptimizerType::IN_CLAUSE, [&]() {
		InClauseRewriter ic_rewriter(context, *this);
		plan = ic_rewriter.Rewrite(std::move(plan));
	});

	// removes any redundant DelimGets/DelimJoins
	RunOptimizer(OptimizerType::DELIMINATOR, [&]() {
		Deliminator deliminator(context);
		plan = deliminator.Optimize(std::move(plan));
	});

	// rewrite aggregates over multiple grouping sets (ROLLUP/CUBE/GROUPING SETS) into explicit aggregate plans
	RunOptimizer(OptimizerType::GROUPING_SETS, [&]() {
		GroupingSetsOptimizer grouping_sets_optimizer(*this);
		grouping_sets_optimizer.VisitOperator(plan);
	});

	// Optional aggregate recipes own their optimizer strategy; DISTINCT remains controlled by its dedicated setting.
	MultiStageAggregateRewriter aggregate_rewriter(*this, AggregateRewritePolicy::UNCONDITIONAL,
	                                               !OptimizerDisabled(OptimizerType::DISTINCT_AGGREGATE_REWRITE));
	aggregate_rewriter.VisitOperator(plan);

	// try to inline CTEs instead of materialization
	RunOptimizer(OptimizerType::CTE_INLINING, [&]() {
		CTEInlining cte_inlining(*this);
		plan = cte_inlining.Optimize(std::move(plan));
	});

	// Pulls up empty results
	RunOptimizer(OptimizerType::EMPTY_RESULT_PULLUP, [&]() {
		EmptyResultPullup empty_result_pullup;
		plan = empty_result_pullup.Optimize(std::move(plan));
	});

	// Replaces some window computations with self-joins
	RunOptimizer(OptimizerType::WINDOW_SELF_JOIN, [&]() {
		WindowSelfJoinOptimizer window_self_join_optimizer(*this);
		plan = window_self_join_optimizer.Optimize(std::move(plan));
	});

	// Pull up projection from joins
	RunOptimizer(OptimizerType::PROJECTION_PULLUP, [&]() {
		plan->ResolveOperatorTypes();
		ProjectionPullup projection_pullup(*this, plan);
		projection_pullup.Optimize(plan);
	});

	// Simplifies FULL OUTER -> LEFT/RIGHT OUTER -> INNER if NULLs are filtered anyway
	RunOptimizer(OptimizerType::OUTER_JOIN_SIMPLIFICATION, [&]() {
		OuterJoinSimplification outer_join_simplification;
		outer_join_simplification.VisitOperator(*plan);
	});

	// then we perform the join ordering optimization
	// this also rewrites cross products + filters into joins and performs filter pushdowns
	RunOptimizer(OptimizerType::JOIN_ORDER, [&]() {
		JoinOrderOptimizer optimizer(context);
		plan = optimizer.Optimize(std::move(plan));
	});

	// Reuse exact aggregate payloads exposed by filtering SEMI joins.
	RunOptimizer(OptimizerType::AGGREGATE_REUSE, [&]() {
		plan->ResolveOperatorTypes();
		AggregateReuseOptimizer aggregate_reuse(*this);
		aggregate_reuse.CollectCTEs(*plan);
		aggregate_reuse.VisitOperator(plan);
	});

	// Pre-aggregate SUM/COUNT below joins when GROUP BY is on dimension columns
	// and the fact side dominates cardinality — reduces probe-side work.
	RunOptimizer(OptimizerType::PARTIAL_AGGREGATE_PUSHDOWN, [&]() {
		PartialAggregatePushdown partial_aggregate_pushdown(*this);
		partial_aggregate_pushdown.VisitOperator(plan);
	});

	RunOptimizer(OptimizerType::JOIN_ELIMINATION, [&]() {
		JoinElimination join_elimination;
		plan = join_elimination.Optimize(std::move(plan));
	});

	RunOptimizer(OptimizerType::REDUNDANT_ORDER_KEYS, [&]() {
		RemoveRedundantOrderKeys remove_redundant_order_keys;
		remove_redundant_order_keys.Optimize(*plan);
	});

	// rewrites UNNESTs in DelimJoins by moving them to the projection
	RunOptimizer(OptimizerType::UNNEST_REWRITER, [&]() {
		UnnestRewriter unnest_rewriter;
		plan = unnest_rewriter.Optimize(std::move(plan));
	});

	// removes unused columns
	RunOptimizer(OptimizerType::UNUSED_COLUMNS, [&]() {
		RemoveUnusedColumns unused(*this);
		unused.VisitOperator(plan);
	});

	// Remove duplicate groups from aggregates
	RunOptimizer(OptimizerType::DUPLICATE_GROUPS, [&]() {
		RemoveDuplicateGroups remove(*this);
		remove.VisitOperator(*plan);
	});

	// then we extract common subexpressions inside the different operators
	RunOptimizer(OptimizerType::COMMON_SUBEXPRESSIONS, [&]() {
		CommonSubExpressionOptimizer cse_optimizer(binder);
		cse_optimizer.VisitOperator(*plan);
	});

	// creates projection maps so unused columns are projected out early
	RunOptimizer(OptimizerType::COLUMN_LIFETIME, [&]() {
		ColumnLifetimeAnalyzer column_lifetime(*this, *plan, true);
		column_lifetime.VisitOperator(*plan);
	});

	// Once we know the column lifetime, we have more information regarding
	// what relations should be the build side/probe side.
	RunOptimizer(OptimizerType::BUILD_SIDE_PROBE_SIDE, [&]() {
		BuildProbeSideOptimizer build_probe_side_optimizer(context, *plan);
		build_probe_side_optimizer.VisitOperator(*plan);
	});

	// convert common subplans into materialized CTEs
	// Skip when the plan contains a DML CTE: table statistics are stale at plan
	// time and could cause incorrect deduplication of scans across a DML boundary.
	if (!CTEContainsDML(*plan)) {
		RunOptimizer(OptimizerType::COMMON_SUBPLAN, [&]() {
			CommonSubplanOptimizer common_subplan_optimizer(*this);
			plan = common_subplan_optimizer.Optimize(std::move(plan));
		});
	}

	// pushes LIMIT below PROJECTION
	RunOptimizer(OptimizerType::LIMIT_PUSHDOWN, [&]() {
		LimitPushdown limit_pushdown;
		plan = limit_pushdown.Optimize(std::move(plan));
	});

	RunOptimizer(OptimizerType::ROW_GROUP_PRUNER, [&]() {
		RowGroupPruner row_group_pruner(context);
		plan = row_group_pruner.Optimize(std::move(plan));
	});

	// perform sampling pushdown
	RunOptimizer(OptimizerType::SAMPLING_PUSHDOWN, [&]() {
		SamplingPushdown sampling_pushdown(context);
		plan = sampling_pushdown.Optimize(std::move(plan));
	});

	// transform ORDER BY + LIMIT to TopN
	RunOptimizer(OptimizerType::TOP_N, [&]() {
		TopN topn(context);
		plan = topn.Optimize(std::move(plan));
	});

	// try to use late materialization
	RunOptimizer(OptimizerType::LATE_MATERIALIZATION, [&]() {
		LateMaterialization late_materialization(*this);
		plan = late_materialization.Optimize(std::move(plan));
	});

	// perform statistics propagation
	// DML CTEs can invalidate the table statistics captured during planning.
	column_binding_map_t<std::unique_ptr<BaseStatistics>> statistics_map;
	bool propagated_statistics = false;
	bool removed_expressions = false;
	if (!CTEContainsDML(*plan)) {
		RunOptimizer(OptimizerType::STATISTICS_PROPAGATION, [&]() {
			StatisticsPropagator propagator(*this, plan);
			propagator.PropagateStatistics(plan);
			statistics_map = propagator.GetStatisticsMap();
			propagated_statistics = true;
			removed_expressions = propagator.HasRemovedExpressions();
		});
	}
	if (propagated_statistics) {
		MultiStageAggregateRewriter costed_rewriter(*this, AggregateRewritePolicy::COST_BASED, false, statistics_map);
		costed_rewriter.VisitOperator(plan);
		if (costed_rewriter.WasChanged()) {
			StatisticsPropagator propagator(*this, plan);
			propagator.PropagateStatistics(plan);
			statistics_map = propagator.GetStatisticsMap();
			removed_expressions |= propagator.HasRemovedExpressions();
		}
		RunOptimizer(OptimizerType::PROJECTION_PLACEMENT, [&]() {
			ProjectionPlacementOptimizer projection_placement(*this, statistics_map);
			projection_placement.Optimize(plan);
		});
	}

	// rewrite row_number window function + filter on row_number to aggregate
	RunOptimizer(OptimizerType::TOP_N_WINDOW_ELIMINATION, [&]() {
		TopNWindowElimination topn_window_elimination(context, *this, &statistics_map);
		plan = topn_window_elimination.Optimize(std::move(plan));
	});

	// remove duplicate aggregates
	RunOptimizer(OptimizerType::COMMON_AGGREGATE, [&]() {
		CommonAggregateOptimizer common_aggregate;
		common_aggregate.VisitOperator(*plan);
	});

	// statistics propagation removes filters, join conditions and aggregate children that it proves redundant.
	// this can leave columns in a scan that nothing references any more - prune them again
	if (removed_expressions) {
		RunOptimizer(OptimizerType::UNUSED_COLUMNS, [&]() {
			ClearProjectionMaps(*plan);
			RemoveUnusedColumns unused(*this);
			unused.VisitOperator(plan);
		});
	}

	// creates projection maps so unused columns are projected out early
	RunOptimizer(OptimizerType::COLUMN_LIFETIME, [&]() {
		ColumnLifetimeAnalyzer column_lifetime(*this, *plan, true);
		column_lifetime.VisitOperator(*plan);
	});

	// apply simple expression heuristics to get an initial reordering
	RunOptimizer(OptimizerType::REORDER_FILTER, [&]() {
		ExpressionHeuristics expression_heuristics(*this);
		plan = expression_heuristics.Rewrite(std::move(plan));
	});

	// split pipelines into partitions and union them back together
	RunOptimizer(OptimizerType::PARTITIONED_EXECUTION, [&]() {
		PartitionedExecution partitioned_execution(*this, plan);
		partitioned_execution.Optimize(plan);
	});

	// perform join filter pushdown after the dust has settled
	RunOptimizer(OptimizerType::JOIN_FILTER_PUSHDOWN, [&]() {
		JoinFilterPushdownOptimizer join_filter_pushdown(*this);
		join_filter_pushdown.VisitOperator(*plan);
	});

	// Rewrite ROW_NUMBER() OVER() window functions to use the row_number virtual column
	RunOptimizer(OptimizerType::ROW_NUMBER_REWRITER, [&]() {
		RowNumberRewriter window_rewriter;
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
}

std::unique_ptr<LogicalOperator> Optimizer::LowerMandatoryAggregateRewrites(std::unique_ptr<LogicalOperator> plan_p) {
	Verify(*plan_p);
	GroupingSetsOptimizer grouping_sets_optimizer(*this, true);
	grouping_sets_optimizer.VisitOperator(plan_p);
	MultiStageAggregateRewriter aggregate_rewriter(*this, AggregateRewritePolicy::MANDATORY);
	aggregate_rewriter.VisitOperator(plan_p);
	Verify(*plan_p);
	return plan_p;
}

std::unique_ptr<LogicalOperator> Optimizer::Optimize(std::unique_ptr<LogicalOperator> plan_p) {
	plan_p = LowerMandatoryAggregateRewrites(std::move(plan_p));
	if (!enable_optimizer) {
		CTEFilterPusher::ClearDependencies(*plan_p);
		return plan_p;
	}
	Verify(*plan_p);

	this->plan = std::move(plan_p);

	for (auto &pre_optimizer_extension : optimizer_extensions) {
		if (pre_optimizer_extension.anchor != OptimizerType::INVALID) {
			continue; // anchored: fires inside RunOptimizer instead
		}
		RunOptimizer(OptimizerType::EXTENSION, [&]() {
			OptimizerExtensionInput input {GetContext(), *this, pre_optimizer_extension.optimizer_info.get()};
			if (pre_optimizer_extension.pre_optimize_function) {
				CTEFilterPusher::ClearDependencies(*plan);
				pre_optimizer_extension.pre_optimize_function(input, plan);
			}
		});
	}

	RunBuiltInOptimizers();

	for (auto &optimizer_extension : optimizer_extensions) {
		if (optimizer_extension.anchor != OptimizerType::INVALID) {
			continue; // anchored: fires inside RunOptimizer instead
		}
		RunOptimizer(OptimizerType::EXTENSION, [&]() {
			OptimizerExtensionInput input {GetContext(), *this, optimizer_extension.optimizer_info.get()};
			if (optimizer_extension.optimize_function) {
				optimizer_extension.optimize_function(input, plan);
			}
		});
	}

	if (binder.GetStatementProperties().always_require_rebind) {
		VisitPreparedStatements(*plan, [](const LogicalOperator &, PreparedStatementData &prepared) {
			prepared.properties.always_require_rebind = true;
		});
	}
	VisitPreparedStatements(*plan, [&](const LogicalOperator &planned, PreparedStatementData &prepared) {
		auto &properties = prepared.properties;
		properties.point_reads_only = ReadsPointsOnly(planned, properties.data_reads);
		if (!PrunesByLayout(planned)) {
			return;
		}
		properties.layout_dependent = true;
		for (auto &read : properties.data_reads) {
			const auto layout = read.entry->GetLayoutVersion(context);
			if (!layout.IsValid()) {
				properties.always_require_rebind = true;
				return;
			}
			read.layout_version = layout.GetIndex();
		}
	});

	Planner::VerifyPlan(context, plan);

	return std::move(plan);
}

std::unique_ptr<Expression> Optimizer::BindScalarFunction(const Identifier &name, std::unique_ptr<Expression> c1) {
	std::vector<std::unique_ptr<Expression>> children;
	children.push_back(std::move(c1));
	return BindScalarFunction(name, std::move(children));
}

std::unique_ptr<Expression> Optimizer::BindScalarFunction(const Identifier &name, std::unique_ptr<Expression> c1,
                                                     std::unique_ptr<Expression> c2) {
	std::vector<std::unique_ptr<Expression>> children;
	children.push_back(std::move(c1));
	children.push_back(std::move(c2));
	return BindScalarFunction(name, std::move(children));
}

std::unique_ptr<Expression> Optimizer::BindScalarFunction(const Identifier &name, std::unique_ptr<Expression> c1,
                                                     std::unique_ptr<Expression> c2, std::unique_ptr<Expression> c3) {
	std::vector<std::unique_ptr<Expression>> children;
	children.push_back(std::move(c1));
	children.push_back(std::move(c2));
	children.push_back(std::move(c3));
	return BindScalarFunction(name, std::move(children));
}

std::unique_ptr<Expression> Optimizer::BindScalarFunction(const Identifier &name, std::vector<std::unique_ptr<Expression>> children) {
	FunctionBinder binder(context);
	ErrorData error;
	auto expr = binder.BindScalarFunction(Identifier::DefaultSchema(), name, std::move(children), error);
	if (error.HasError()) {
		throw InternalException("Optimizer exception - failed to bind function %s: %s", name, error.Message());
	}
	return expr;
}

} // namespace duckdb
