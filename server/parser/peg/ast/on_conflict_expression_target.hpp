#pragma once

#include "iresearch/common/enums/set_scope.hpp"
#include <string>
#include <vector>

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/tree_delete.hpp"
namespace duckdb {

struct OnConflictExpressionTarget {
	std::vector<Identifier> indexed_columns;
	std::unique_ptr<ParsedExpression> where_clause; // Default value is defined here
};

} // namespace duckdb
