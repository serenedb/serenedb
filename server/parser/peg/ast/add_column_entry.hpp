#pragma once

#include "iresearch/common/types/value.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/parser/constraint.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"

#include "iresearch/common/identifier.hpp"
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
