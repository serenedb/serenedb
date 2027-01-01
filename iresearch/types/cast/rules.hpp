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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"

namespace duckdb {

//! Contains a list of rules for casting
class CastRules {
 public:
  //! Returns the cost of performing an implicit cost from "from" to "to", or -1
  //! if an implicit cast is not possible
  static int64_t ImplicitCast(const LogicalType& from, const LogicalType& to);
  static int64_t ImplicitCastOfInteger(const Value& literal,
                                       const LogicalType& to);
  static int64_t WithBaseCost(int64_t cost_of_bases, const LogicalType& from,
                              const LogicalType& to);
};

}  // namespace duckdb
