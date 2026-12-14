#pragma once

#include <string>
#include <string_view>

#include "iresearch/common/types.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/column_binding.hpp"

#include "iresearch/database_connector/bind_data.hpp"

namespace dbconnector {
namespace optimizer {

struct TracedBindingColumn {
	std::string col_name;
	duckdb::LogicalType col_type;

	bool Found() {
		return !col_name.empty();
	}
};

class OptimizerUtil {
public:
	static bool FindExtensionGet(std::string_view table_scan_name, duckdb::LogicalOperator &start,
	                             duckdb::LogicalGet *&get_out, dbconnector::BindData *&bind_out);

	static TracedBindingColumn TraceBindingToColumn(duckdb::ColumnBinding binding, duckdb::LogicalOperator &child,
	                                                duckdb::LogicalGet &get);
};

} // namespace optimizer
} // namespace dbconnector
