#pragma once

#include "iresearch/types/identifier.hpp"
#include "iresearch/utils/basics.hpp"
#include <string>
#include "server/parser/tableref/base_table.hpp"

namespace duckdb {

struct DescribeTarget {
	bool is_table_name = false;
	Identifier table_name;
	std::unique_ptr<BaseTableRef> table_ref;
};

} // namespace duckdb
