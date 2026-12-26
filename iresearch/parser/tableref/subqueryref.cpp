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

#include "iresearch/parser/tableref/subqueryref.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::string SubqueryRef::ToString() const {
  return BaseToString(
    absl::StrCat(lateral ? "LATERAL (" : "(", subquery->ToString(), ")"),
    column_name_alias);
}

SubqueryRef::SubqueryRef() : TableRef(TableReferenceType::SUBQUERY) {}

SubqueryRef::SubqueryRef(std::unique_ptr<SelectStatement> subquery_p,
                         Identifier alias_p)
  : TableRef(TableReferenceType::SUBQUERY), subquery(std::move(subquery_p)) {
  this->alias = std::move(alias_p);
}

bool SubqueryRef::Equals(const TableRef& other_p) const {
  if (!TableRef::Equals(other_p)) {
    return false;
  }
  auto& other = other_p.Cast<SubqueryRef>();
  return lateral == other.lateral && subquery->Equals(*other.subquery);
}

std::unique_ptr<TableRef> SubqueryRef::Copy() {
  auto copy = std::make_unique<SubqueryRef>(
    irs::utils::downCast<SelectStatement>(subquery->Copy()), alias);
  copy->lateral = lateral;
  CopyProperties(*copy);
  return std::move(copy);
}

}  // namespace duckdb
