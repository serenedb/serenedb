////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/parser/parsed_expression.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {
struct JoinQualifier {
	std::unique_ptr<ParsedExpression> on_clause;
	std::vector<Identifier> using_columns;
};

} // namespace duckdb
