#pragma once

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/common.hpp"
#include <string>
#include "iresearch/parser/tableref/basetableref.hpp"

namespace duckdb {

struct DescribeTarget {
	bool is_table_name = false;
	Identifier table_name;
	std::unique_ptr<BaseTableRef> table_ref;
};

} // namespace duckdb
