#include "iresearch/postgres/storage/postgres_optimizer.hpp"

#include <string_view>

#include "iresearch/planner/logical_operator.hpp"

#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"

#include "iresearch/database_connector/optimizer/order_by_and_limit_optimizer.hpp"
#include "iresearch/database_connector/optimizer/optimizer_util.hpp"

#include "iresearch/postgres/postgres_scanner.hpp"
#include "iresearch/postgres/storage/postgres_index_set.hpp"
#include "iresearch/postgres/storage/postgres_schema_entry.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

struct PostgresOperators {
	irs::containers::FlatHashMap<std::string_view, std::vector<std::reference_wrapper<LogicalGet>>> scans;
};

static void GatherPostgresScans(LogicalOperator &op, PostgresOperators &result) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto &table_scan = get.function;
		if (!PostgresCatalog::IsPostgresScan(table_scan.GetName().GetIdentifierName())) {
			// not a postgres scan - skip
			return;
		}
		auto &bind_data = get.bind_data->Cast<PostgresBindData>();
		if (bind_data.catalog_name.empty()) {
			// "postgres_scan" functions are fully independent - we can always stream them
			return;
		}
		result.scans[bind_data.catalog_name.GetIdentifierName()].push_back(get);
	}
	// recurse into children
	for (auto &child : op.children) {
		GatherPostgresScans(*child, result);
	}
}

static void DisableParallelLimit(LogicalOperator &op) {
	LogicalGet *get = nullptr;
	dbconnector::BindData *bind_data = nullptr;
	if (op.type == LogicalOperatorType::LOGICAL_GET &&
	    dbconnector::optimizer::OptimizerUtil::FindExtensionGet("postgres_scan", op, get, bind_data)) {
		auto &pg_bind_data = bind_data->Cast<PostgresBindData>();
		if (!pg_bind_data.order_by_and_limit_bind_data.limit_clause.empty()) {
			// When LIMIT is pushed down to Postgres, we must ensure single-task execution
			// to avoid each task (whether parallel or sequential) applying the LIMIT independently.
			// Setting pages_approx = 0 disables CTID-based task splitting, ensuring a single query.
			pg_bind_data.pages_approx = 0;
			pg_bind_data.max_threads = 1;
		}
	}

	for (auto &child : op.children) {
		DisableParallelLimit(*child);
	}
}

void PostgresOptimizer::Optimize(OptimizerExtensionInput &input, std::unique_ptr<LogicalOperator> &plan) {
	using namespace dbconnector;
	// look at query plan and check if we can find LIMIT/OFFSET to pushdown
	// OptimizePostgresScanLimitPushdown(plan);

	auto order_config = optimizer::OrderByAndLimitOptimizer::CreateConfig(input.context, "pg_order_pushdown", '"',
	                                                                      query::QuoteEscapeStyle::DOUBLE_QUOTE,
	                                                                      "postgres_scan", query::Dialect::Postgres);
	optimizer::OrderByAndLimitOptimizer::Optimize(order_config, input, plan);
	DisableParallelLimit(*plan);

	// look at the query plan and check if we can enable streaming query scans
	PostgresOperators operators;
	GatherPostgresScans(*plan, operators);
	if (operators.scans.empty()) {
		// no scans
		return;
	}
	for (auto &entry : operators.scans) {
		auto multiple_scans = entry.second.size() > 1;
		for (auto &scan : entry.second) {
			auto &bind_data = scan.get().bind_data->Cast<PostgresBindData>();
			// if there is a single scan in the plan we can always stream using the main thread
			// if there is more than one scan we either (1) need to materialize, or (2) cannot use the main thread
			if (multiple_scans) {
				if (bind_data.max_threads > 1 && bind_data.read_only) {
					bind_data.requires_materialization = false;
					bind_data.can_use_main_thread = false;
				} else {
					bind_data.requires_materialization = true;
					bind_data.can_use_main_thread = true;
				}
			} else {
				bind_data.requires_materialization = false;
				bind_data.can_use_main_thread = true;
			}
		}
	}
}

} // namespace duckdb
