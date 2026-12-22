//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/statistics/array_stats.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/storage/statistics/list_stats.hpp"

namespace duckdb {

struct ArrayStats : ElementStats<ArrayType> {
	static void Verify(const BaseStatistics &stats, const Vector &vector, const SelectionVector &sel, idx_t count);
};

} // namespace duckdb
