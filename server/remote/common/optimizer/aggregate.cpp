#include "server/remote/common/optimizer/aggregate.hpp"

#include "fmt/format.h"

#include "iresearch/types/value.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/top_n.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"

#include "server/remote/common/bind_data.hpp"
#include "server/remote/common/optimizer/aggregate_bind_data.hpp"
#include "server/remote/common/optimizer/util.hpp"
#include "server/remote/common/query/writer.hpp"
#include "server/remote/common/table_scan/filter_pushdown.hpp"

namespace dbconnector {
namespace optimizer {

using namespace duckdb;

static const irs::containers::NodeHashSet<std::string> PUSHABLE_AGGREGATES = {"count_star", "count", "sum", "avg", "min", "max"};

struct PushedAggregate {
	std::string select_list;
	std::string group_by_clause;
	std::string where_clause;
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
