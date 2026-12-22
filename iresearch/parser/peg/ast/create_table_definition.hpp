#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include <optional>
#include "iresearch/parser/column_list.hpp"
#include "iresearch/parser/constraint.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/statement/select_statement.hpp"

namespace duckdb {
struct CreateTableDefinition {
	std::unique_ptr<SelectStatement> select_statement;
	ColumnList columns {false, true};
	std::vector<std::unique_ptr<Constraint>> constraints;
	std::vector<std::unique_ptr<ParsedExpression>> partition_keys;
	std::vector<OrderByNode> sort_keys;
	case_insensitive_map_t<std::unique_ptr<ParsedExpression>> options;
	std::vector<std::string> null_conflict_columns;
	std::vector<std::string> duplicate_default_columns;
	std::vector<Identifier> serial_columns;
	std::optional<Identifier> tablespace;
	bool with_no_data = false;
};
} // namespace duckdb
