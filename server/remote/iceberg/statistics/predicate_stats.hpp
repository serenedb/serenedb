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

#include <memory>
#include <optional>

#include "iresearch/types/value.hpp"

namespace duckdb {

class BaseStatistics;
class ClientContext;

struct IcebergPredicateStats {
 public:
  static IcebergPredicateStats DeserializeBounds(ClientContext& context,
                                                 const Value& lower_bound,
                                                 const Value& upper_bound,
                                                 const std::string& name,
                                                 const LogicalType& type);
  static IcebergPredicateStats DeserializeBoundsForPruning(
    ClientContext& context, const Value& lower_bound, const Value& upper_bound,
    const std::string& name, const LogicalType& type);
  void SetLowerBound(const Value& new_lower_bound) {
    lower_bound = new_lower_bound;
  }
  void SetUpperBound(const Value& new_upper_bound) {
    upper_bound = new_upper_bound;
  }
  bool BoundsAreNull() const;

 public:
  std::optional<Value> lower_bound;
  std::optional<Value> upper_bound;
  bool has_null = true;
  bool has_not_null = true;
  //! Unset means NaN presence is unknown.
  std::optional<bool> has_nan;
  //! For GEOMETRY columns: a GEOMETRY_STATS BaseStatistics carrying the file's
  //! bounding-box extent, used to delegate spatial predicate pruning to
  //! GeometryStats::CheckZonemap. Null for non-geometry columns.
  std::shared_ptr<BaseStatistics> geometry_stats;
};

}  // namespace duckdb
