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

AtClause::AtClause(Identifier unit_p, std::unique_ptr<ParsedExpression> expr_p)
  : unit(std::move(unit_p)), expr(std::move(expr_p)) {}

std::string AtClause::ToString() const {
  return absl::StrCat("AT (", unit.GetIdentifierName(), " => ",
                      expr->ToString(), ")");
}

bool AtClause::Equals(const AtClause& other) const {
  return unit == other.unit && expr->Equals(*other.expr);
}

std::unique_ptr<AtClause> AtClause::Copy() const {
  return std::make_unique<AtClause>(unit, expr->Copy());
}

bool AtClause::Equals(optional_ptr<AtClause> lhs, optional_ptr<AtClause> rhs) {
  if (lhs.get() == rhs.get()) {
    // same pointer OR both are null
    return true;
  }
  if (!lhs || !rhs) {
    // one is NULL other is not - always not equal
    return false;
  }
  return lhs->Equals(*rhs);
}

}  // namespace duckdb
