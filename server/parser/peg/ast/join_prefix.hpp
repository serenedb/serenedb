#pragma once
#include "server/planner/join_type.hpp"
#include "server/parser/joinref_type.hpp"

namespace duckdb {
struct JoinPrefix {
	JoinRefType ref_type;
	JoinType join_type = JoinType::INNER; // Inner is default, unless otherwise explicitly set
};
} // namespace duckdb
