//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/cast/cast_statistics.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/cast/default_casts.hpp"

#include <absl/functional/function_ref.h>

namespace duckdb {

struct CastStatistics {
	static bool CanPropagate(const LogicalType &source, const LogicalType &target);
	static std::unique_ptr<BaseStatistics> TryPropagate(const BaseStatistics &stats, const LogicalType &source,
	                                               const LogicalType &target);
	static std::unique_ptr<BaseStatistics> Propagate(CastStatisticsInput &input);
	static std::unique_ptr<BaseStatistics> PropagateBounds(const BaseStatistics &stats, const LogicalType &target,
	                                                       absl::FunctionRef<bool(BaseStatistics &)> cast_bounds);
};

} // namespace duckdb
