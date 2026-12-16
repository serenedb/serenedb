#pragma once
#include "iresearch/common/query_location.hpp"
#include "iresearch/parser/qualified_name.hpp"

namespace duckdb {
struct CallTarget {
	QualifiedName name;
	QueryLocation location;
};
} // namespace duckdb
