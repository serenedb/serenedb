////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/iceberg/core/expression/iceberg_predicate_stats.hpp"
#include "iresearch/iceberg/core/expression/iceberg_transform.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"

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
