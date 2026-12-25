#pragma once

#include "iresearch/parser/peg/ast/generated_column_definition.hpp"

namespace duckdb {
struct CreateTableColumnElement {
	std::unique_ptr<ConstraintColumnDefinition> column_definition;
	std::unique_ptr<Constraint> constraint;
};
} // namespace duckdb
