#pragma once

#include "server/planner/filter/expression_filter.hpp"

#include "server/remote/iceberg/expression/transform.hpp"
#include "server/remote/iceberg/expression/predicate_stats.hpp"

namespace duckdb {

struct IcebergPredicate {
public:
	IcebergPredicate() = delete;

public:
	static bool MatchBounds(ClientContext &context, const ExpressionFilter &filter, const IcebergPredicateStats &stats,
	                        const IcebergTransform &transform);
};

} // namespace duckdb
