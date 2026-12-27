//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/cast_rules.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/common/types/value.hpp"

namespace duckdb {
//! Contains a list of rules for casting
class CastRules {
public:
	//! Returns the cost of performing an implicit cost from "from" to "to", or -1 if an implicit cast is not possible
	static int64_t ImplicitCast(const LogicalType &from, const LogicalType &to);
	static int64_t ImplicitCastOfInteger(const Value &literal, const LogicalType &to);
	static int64_t WithBaseCost(int64_t cost_of_bases, const LogicalType &from, const LogicalType &to);
};

} // namespace duckdb
