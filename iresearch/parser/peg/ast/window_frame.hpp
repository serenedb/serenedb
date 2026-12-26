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

#include "iresearch/parser/expression/window_expression.hpp"

namespace duckdb {

struct WindowFrame {
  WindowBoundary start;
  WindowBoundary end;
  WindowExcludeMode exclude_clause = WindowExcludeMode::NO_OTHER;

  std::unique_ptr<ParsedExpression> start_expr;
  std::unique_ptr<ParsedExpression> end_expr;
};

struct WindowBoundaryExpression {
  WindowBoundary boundary;
  std::unique_ptr<ParsedExpression> expr;
};

}  // namespace duckdb
