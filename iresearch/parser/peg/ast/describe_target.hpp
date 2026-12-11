#pragma once

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"

namespace duckdb {

struct DescribeTarget {
	bool is_table_name = false;
	Identifier table_name;
	unique_ptr<BaseTableRef> table_ref;
};

} // namespace duckdb
