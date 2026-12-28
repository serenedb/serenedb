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

#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/optional_idx.hpp"

namespace duckdb {

class ParsedExpression;

class QueryErrorContext {
 public:
  QueryErrorContext(
    const ParsedExpression&
      expr);  // NOLINT: allow implicit conversion from expression
  explicit QueryErrorContext(QueryLocation query_location_p = QueryLocation())
    : query_location(query_location_p) {}

  //! The source location in which the error should be thrown
  QueryLocation query_location;

 public:
  static std::string Format(std::string_view query,
                            std::string_view error_message,
                            optional_idx error_loc, idx_t error_length = 0,
                            bool add_line_indicator = true);
};

}  // namespace duckdb
