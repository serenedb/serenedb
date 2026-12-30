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

#include "server/planner/expression/expanded.hpp"

namespace duckdb {

std::unique_ptr<Expression> BoundExpandedExpression::Copy() const {
  throw SerializationException("Cannot copy BoundExpandedExpression");
}

}  // namespace duckdb
