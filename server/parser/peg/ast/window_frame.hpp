#pragma once
#include "iresearch/parser/expression/window_expression.hpp"

namespace duckdb {

struct WindowFrame {
	WindowBoundary start;
	WindowBoundary end;
	WindowExcludeMode exclude_clause = WindowExcludeMode::NO_OTHER;

	std::unique_ptr<ParsedExpression> start_expr;
	std::unique_ptr<ParsedExpression> end_expr;
};

struct WindowBoundaryExpression {
	WindowBoundary boundary;
	std::unique_ptr<ParsedExpression> expr;
};

} // namespace duckdb
