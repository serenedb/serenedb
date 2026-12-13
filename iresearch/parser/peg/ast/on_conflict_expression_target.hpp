#pragma once

#include "iresearch/common/enums/set_scope.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {

struct OnConflictExpressionTarget {
	vector<Identifier> indexed_columns;
	unique_ptr<ParsedExpression> where_clause; // Default value is defined here
};

} // namespace duckdb
