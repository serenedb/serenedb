#pragma once
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/query_location.hpp"

namespace duckdb {
struct InsertTargetColumn {
	Identifier name;
	QueryLocation location;
};
} // namespace duckdb
