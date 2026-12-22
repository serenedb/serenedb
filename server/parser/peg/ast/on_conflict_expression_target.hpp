#pragma once

#include "server/session/settings/set_scope.hpp"
#include <string>
#include <vector>

#include "iresearch/types/identifier.hpp"
#include "server/parser/tree_delete.hpp"
namespace duckdb {

struct OnConflictExpressionTarget {
	std::vector<Identifier> indexed_columns;
	std::unique_ptr<ParsedExpression> where_clause; // Default value is defined here
};

} // namespace duckdb
