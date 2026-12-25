#pragma once

#include <optional>
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct TrimArguments {
	std::optional<std::string> trim_direction;
	std::vector<std::unique_ptr<ParsedExpression>> expressions;
};

} // namespace duckdb
