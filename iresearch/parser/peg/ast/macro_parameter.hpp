#pragma once
#include "iresearch/parser/parsed_expression.hpp"

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types.hpp"
namespace duckdb {
struct MacroParameter {
	std::unique_ptr<ParsedExpression> expression;
	Identifier name;
	LogicalType type = LogicalType::UNKNOWN;
	bool is_default = false;
	char mode = 'i';
	// PG-compat: bare `TYPE` (no name part) collides with DuckDB's named
	// parameter form. We mark `(TYPE)` as ambiguous in TransformSimpleParameter
	// and resolve later: with LANGUAGE present, treat it as a positional type
	// (auto-name $N); without LANGUAGE, keep as a parameter named TYPE.
	bool ambiguous_bare_type = false;
};

} // namespace duckdb
