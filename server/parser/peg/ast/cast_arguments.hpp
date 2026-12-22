#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct CastArguments {
	std::unique_ptr<ParsedExpression> expression;
	LogicalType type;
};

} // namespace duckdb
