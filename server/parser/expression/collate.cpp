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

#include "server/parser/expression/collate.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

CollateExpression::CollateExpression(std::string collation_p,
                                     std::unique_ptr<ParsedExpression> child)
  : ParsedExpression(ExpressionType::COLLATE, ExpressionClass::COLLATE),
    collation(std::move(collation_p)) {
  D_ASSERT(child);
  this->child = std::move(child);
}

CollateExpression::CollateExpression()
  : ParsedExpression(ExpressionType::COLLATE, ExpressionClass::COLLATE) {}

std::string CollateExpression::ToString() const {
  return absl::StrCat(child->ToString(), " COLLATE ",
                      SQLIdentifier::ToString(collation));
}

}  // namespace duckdb
