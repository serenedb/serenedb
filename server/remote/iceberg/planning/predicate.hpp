////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/planner/filter/expression_filter.hpp"
#include "server/remote/iceberg/expression/transform.hpp"
#include "server/remote/iceberg/statistics/predicate_stats.hpp"

namespace duckdb {

struct IcebergPredicate {
 public:
  IcebergPredicate() = delete;

 public:
  static bool MatchBounds(ClientContext& context,
                          const ExpressionFilter& filter,
                          const IcebergPredicateStats& stats,
                          const IcebergTransform& transform);
};

}  // namespace duckdb
