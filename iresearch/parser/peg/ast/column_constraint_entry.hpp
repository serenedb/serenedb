#pragma once

#include "iresearch/common/enums/compression_type.hpp"
#include <string>
#include "iresearch/parser/constraint.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct ColumnConstraintTypeInfo {
	bool is_primary_key = false;
	ConstraintType type = ConstraintType::INVALID;
	ConstraintCheckMode check_mode = ConstraintCheckMode::DEFAULT;
	std::string name;
};

struct ColumnConstraintEntry {
	std::string constraint_name;
	ColumnConstraintTypeInfo constraint_type_info;
	std::unique_ptr<ParsedExpression> expression;
	std::unique_ptr<Constraint> constraint;
	CompressionType compression_type;
	uint8_t compression_level;

	ColumnConstraintEntry() : compression_type(CompressionType::COMPRESSION_AUTO), compression_level(0) {
	}
};

} // namespace duckdb
