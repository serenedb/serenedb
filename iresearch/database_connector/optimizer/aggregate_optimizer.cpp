#include "iresearch/database_connector/optimizer/aggregate_optimizer.hpp"

#include "fmt/format.h"

#include "iresearch/common/types/value.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/planner/operator/logical_top_n.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"

#include "iresearch/database_connector/bind_data.hpp"
#include "iresearch/database_connector/optimizer/aggregate_bind_data.hpp"
#include "iresearch/database_connector/optimizer/optimizer_util.hpp"
#include "iresearch/database_connector/query/query_writer.hpp"
#include "iresearch/database_connector/table_scan/filter_pushdown.hpp"

namespace dbconnector {
namespace optimizer {

using namespace duckdb;

static const unordered_set<string> PUSHABLE_AGGREGATES = {"count_star", "count", "sum", "avg", "min", "max"};

struct PushedAggregate {
	string select_list;
	string group_by_clause;
	string where_clause;
	bool success = false;

	bool PushedDown() {
		return success;
	}
};

struct AggregateRewriteInfo {
	TableIndex group_index;
	TableIndex aggregate_index;
	TableIndex scan_table_index;
	idx_t num_groups;
};

} // namespace optimizer
} // namespace dbconnector
