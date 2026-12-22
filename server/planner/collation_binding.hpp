//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/collation_binding.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/types/cast/default.hpp"
#include "server/planner/collation_type.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {
struct MapCastInfo;
struct MapCastNode;
struct DBConfig;

//! Returns the (ordered) list of scalar functions that need to be applied to a value of the given type to make it
//! byte-comparable under its collation. Returns an empty list if no collation needs to be applied.
typedef std::vector<std::string> (*get_collation_functions_t)(ClientContext &context, const LogicalType &sql_type,
                                                    CollationType type);

class CollationBinding {
public:
	DUCKDB_API static bool PushCollation(ClientContext &context, std::unique_ptr<Expression> &source,
	                                     const LogicalType &sql_type, CollationType type);
};

} // namespace duckdb
