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

#include "server/parser/statement/select.hpp"

namespace duckdb {

struct InsertValues {
  bool default_values = false;
  std::unique_ptr<SelectStatement> select_statement;
};

}  // namespace duckdb
