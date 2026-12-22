#pragma once

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include <optional>
#include "server/parser/column_list.hpp"
#include "server/parser/constraint.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/result_modifier.hpp"
#include "server/parser/statement/select.hpp"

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
};
} // namespace duckdb
