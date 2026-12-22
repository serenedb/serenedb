#pragma once

#include "iresearch/utils/basics.hpp"
#include "iresearch/types/logical_type.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

struct CastArguments {
	std::unique_ptr<ParsedExpression> expression;
	LogicalType type;
};

} // namespace duckdb
