#pragma once
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/parser/parsed_expression.hpp"

#include <optional>

namespace duckdb {

struct IndexOpclassDefinition {
	string name;
	std::optional<case_insensitive_map_t<Value>> options;
};

struct IndexElementDefinition {
	unique_ptr<ParsedExpression> expr;
	string opclass;
	std::optional<case_insensitive_map_t<Value>> opclass_options;
};

struct IncludedColumnDefinition {
	string name;
	string opclass;
	std::optional<case_insensitive_map_t<Value>> opclass_options;
};

struct IndexColumnsDefinition {
	vector<IndexElementDefinition> elements;
	vector<IncludedColumnDefinition> included;
};

} // namespace duckdb
