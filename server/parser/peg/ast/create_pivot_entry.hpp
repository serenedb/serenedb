#pragma once
#include "server/parser/query_node/select.hpp"

namespace duckdb {

struct CreatePivotEntry {
	std::string enum_name;
	std::unique_ptr<SelectNode> base;
	std::unique_ptr<ParsedExpression> column;
	std::unique_ptr<QueryNode> subquery;
	bool has_parameters;
};

} // namespace duckdb
