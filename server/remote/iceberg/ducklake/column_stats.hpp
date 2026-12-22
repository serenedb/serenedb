#pragma once

#include "server/remote/iceberg/expression/predicate_stats.hpp"

#include "iresearch/utils/constants.hpp"
#include "iresearch/types/value.hpp"
#include "server/remote/iceberg/ducklake/column.hpp"

namespace duckdb {

namespace iceberg {

namespace ducklake {

struct DuckLakeColumnStats {
public:
	DuckLakeColumnStats(DuckLakeColumn &column);

public:
	void AddStats(IcebergPredicateStats &stats);

public:
	DuckLakeColumn &column;

	bool contains_nan = false;
	bool contains_null = false;
	Value min_value;
	Value max_value;
};

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb
