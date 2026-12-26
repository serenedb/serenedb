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

#include "iresearch/function/cast/default_casts.hpp"

namespace duckdb {

struct CastStatistics {
	static bool CanPropagate(const LogicalType &source, const LogicalType &target);
	static std::unique_ptr<BaseStatistics> TryPropagate(const BaseStatistics &stats, const LogicalType &source,
	                                               const LogicalType &target);
	static std::unique_ptr<BaseStatistics> Propagate(CastStatisticsInput &input);
};

} // namespace duckdb
