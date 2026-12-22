#pragma once
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include <vector>
#include "server/parser/column_list.hpp"
#include "server/parser/constraint.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {
struct ColumnElements {
	ColumnList columns {false, true};
	std::vector<std::unique_ptr<Constraint>> constraints;
	std::vector<std::unique_ptr<ParsedExpression>> partition_keys;
	std::vector<std::unique_ptr<ParsedExpression>> sort_keys;
	case_insensitive_map_t<std::unique_ptr<ParsedExpression>> options;
	// PG-compat: column names that mixed an explicit NULL with NOT NULL /
	// PRIMARY KEY in their definition. The CreateTable transformer reads
	// these out and raises a single error per column with the table name.
	std::vector<std::string> null_conflict_columns;
	std::vector<Identifier> serial_columns;
	// PG-compat: column names that declared
	// DEFAULT more than once. Same deferred-error pattern as the null conflict
	// list above; the CreateTable transformer raises the canonical PG message
	// once the table name is known.
	std::vector<std::string> duplicate_default_columns;
};
} // namespace duckdb
