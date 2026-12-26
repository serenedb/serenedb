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

#include "iresearch/parser/statement/select_statement.hpp"

namespace duckdb {

struct InsertValues {
  bool default_values = false;
  std::unique_ptr<SelectStatement> select_statement;
};

}  // namespace duckdb
