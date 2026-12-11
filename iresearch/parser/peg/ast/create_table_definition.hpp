#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/parser/column_list.hpp"
#include "iresearch/parser/constraint.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/statement/select_statement.hpp"

namespace duckdb {
struct CreateTableDefinition {
	unique_ptr<SelectStatement> select_statement;
	ColumnList columns {false, true};
	vector<unique_ptr<Constraint>> constraints;
	vector<unique_ptr<ParsedExpression>> partition_keys;
	vector<OrderByNode> sort_keys;
	case_insensitive_map_t<unique_ptr<ParsedExpression>> options;
	vector<string> null_conflict_columns;
	vector<string> duplicate_default_columns;
	vector<Identifier> serial_columns;
	optional<Identifier> tablespace;
};
} // namespace duckdb
