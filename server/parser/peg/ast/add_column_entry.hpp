#pragma once

#include "iresearch/types/value.hpp"
#include "server/parser/column_definition.hpp"
#include "server/parser/constraint.hpp"
#include "server/parser/parsed_data/alter_table_info.hpp"

#include "iresearch/types/identifier.hpp"
namespace duckdb {

struct AddColumnEntry {
	LogicalType type;
	std::vector<Identifier> column_path;
	std::unique_ptr<ParsedExpression> default_value;
	//! Constraints applied via extra ALTER statements after the column is added
	AddColumnConstraints add_column_constraints;
	CompressionType compression_type = CompressionType::COMPRESSION_AUTO;
	uint8_t compression_level = 0;
};

} // namespace duckdb
