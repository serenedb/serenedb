//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/filter_statistics.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/tree_delete.hpp"

namespace duckdb {

class Optimizer;

class FilterStatisticsOptimizer {
public:
	explicit FilterStatisticsOptimizer(Optimizer &optimizer);

	void Optimize(std::unique_ptr<LogicalOperator> &plan);

private:
	bool HasMultiBindingFilter(const LogicalOperator &op) const;
	bool ContainsDelimJoin(const LogicalOperator &op) const;

private:
	Optimizer &optimizer;
};

} // namespace duckdb
