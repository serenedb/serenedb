////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/types/name/identifier.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

struct JoinQualifier {
  std::unique_ptr<ParsedExpression> on_clause;
  std::vector<Identifier> using_columns;
};

}  // namespace duckdb
