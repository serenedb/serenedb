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

#include <vector>

#include "iresearch/execution/operator/csv_scanner/csv_state_machine.hpp"

namespace duckdb {

//! Struct to store the result of the Sniffer
struct SnifferResult {
  SnifferResult(std::vector<LogicalType> return_types_p,
                std::vector<Identifier> names_p)
    : return_types(std::move(return_types_p)), names(std::move(names_p)) {}
  //! Return Types that were detected
  std::vector<LogicalType> return_types;
  //! Column Names that were detected
  std::vector<Identifier> names;
};

struct AdaptiveSnifferResult : SnifferResult {
  AdaptiveSnifferResult(std::vector<LogicalType> return_types_p,
                        std::vector<Identifier> names_p,
                        bool more_than_one_row_p)
    : SnifferResult(std::move(return_types_p), std::move(names_p)),
      more_than_one_row(more_than_one_row_p) {}
  bool more_than_one_row;
  SnifferResult ToSnifferResult() { return {return_types, names}; }
};

}  // namespace duckdb
