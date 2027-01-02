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

#include "server/parser/expression/constant.hpp"

#include <memory>
#include <utility>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/system/stack_depth.hpp"

namespace duckdb {

static_assert(sizeof(ConstantExpression) == 80);

std::unique_ptr<ParsedExpression> ConstantExpression::Copy() const {
  StackDepth::Check();
  auto copy = std::make_unique<ConstantExpression>(std::in_place,
                                                   [&] { return literal; });
  copy->CopyBase(*this);
  return copy;
}

}  // namespace duckdb
