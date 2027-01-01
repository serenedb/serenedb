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

#include <absl/functional/function_ref.h>

#include "iresearch/types/cast/default.hpp"

namespace duckdb {

struct CastStatistics {
  static bool CanPropagate(const LogicalType& source,
                           const LogicalType& target);
  static std::unique_ptr<BaseStatistics> TryPropagate(
    const BaseStatistics& stats, const LogicalType& source,
    const LogicalType& target);
  static std::unique_ptr<BaseStatistics> Propagate(CastStatisticsInput& input);
  static std::unique_ptr<BaseStatistics> PropagateBounds(
    const BaseStatistics& stats, const LogicalType& target,
    absl::FunctionRef<bool(BaseStatistics&)> cast_bounds);
};

}  // namespace duckdb
