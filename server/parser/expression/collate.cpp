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

#include "iresearch/utils/debug/d_assert.hpp"

namespace duckdb {

CollateExpression::CollateExpression(std::string collation_p,
                                     std::unique_ptr<ParsedExpression> child)
  : ParsedExpression(ExpressionType::COLLATE, ExpressionClass::COLLATE),
    collation(std::move(collation_p)) {
  D_ASSERT(child);
  this->child = std::move(child);
}

}  // namespace duckdb
