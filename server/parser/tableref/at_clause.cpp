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

#include "server/parser/tableref/at_clause.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

std::string AtClause::ToString() const {
  return absl::StrCat("AT (", unit.GetIdentifierName(), " => ",
                      expr->ToString(), ")");
}

}  // namespace duckdb
