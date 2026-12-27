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

#pragma once

#include <span>

#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/table_filter_set.hpp"

namespace duckdb {

struct IcebergRowFilter {
  //! NOTE: Replace SQL transport with a versioned, typed expression using
  //! Iceberg field IDs. SQL replay rebinds names, casts and functions and can
  //! change meaning with session settings or engine versions. A typed format
  //! would preserve literal types and field identity without depending on SQL
  //! rebinding.
  static std::unique_ptr<Expression> Bind(ClientContext& context,
                                          const std::string& sql,
                                          const LogicalType& schema);
  static TableFilterSet TableFilters(ClientContext& context,
                                     const Expression& expression,
                                     std::span<const ColumnIndex> columns,
                                     bool& always_false);
};

}  // namespace duckdb
