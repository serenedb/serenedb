#pragma once
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/types/value.hpp"
#include "server/parser/parsed_expression.hpp"

#include <optional>

namespace duckdb {

struct IndexOpclassDefinition {
	std::string name;
	std::optional<case_insensitive_map_t<Value>> options;
};

struct IndexElementDefinition {
	std::unique_ptr<ParsedExpression> expr;
	std::string opclass;
	std::optional<case_insensitive_map_t<Value>> opclass_options;
};

struct IncludedColumnDefinition {
	std::string name;
	std::string opclass;
	std::optional<case_insensitive_map_t<Value>> opclass_options;
};

struct IndexColumnsDefinition {
	std::vector<IndexElementDefinition> elements;
	std::vector<IncludedColumnDefinition> included;
};

} // namespace duckdb
