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

#include "server/parser/expression/cast.hpp"

#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/constant.hpp"

namespace duckdb {

CastExpression::CastExpression(std::unique_ptr<TypeExpression> target,
                               std::unique_ptr<ParsedExpression> child_p,
                               bool try_cast_p)
  : ParsedExpression(ExpressionType::OPERATOR_CAST, ExpressionClass::CAST),
    try_cast(try_cast_p),
    cast_type(std::move(target)) {
  D_ASSERT(child_p);
  D_ASSERT(cast_type);
  this->child = std::move(child_p);
}

CastExpression::CastExpression(const LogicalType& target,
                               std::unique_ptr<ParsedExpression> child_p,
                               bool try_cast_p)
  : CastExpression(TypeExpression::FromLogicalType(target), std::move(child_p),
                   try_cast_p) {}

}  // namespace duckdb
