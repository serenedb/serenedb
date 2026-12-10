#pragma once

#include "iresearch/common/optional.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct TrimArguments {
	optional<string> trim_direction;
	vector<unique_ptr<ParsedExpression>> expressions;
};

} // namespace duckdb
