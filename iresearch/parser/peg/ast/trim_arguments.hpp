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

#include <optional>

#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct TrimArguments {
  std::optional<std::string> trim_direction;
  std::vector<std::unique_ptr<ParsedExpression>> expressions;
};

}  // namespace duckdb
