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

#include <vector>

#include "server/formats/csv/reader/state_machine.hpp"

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
  bool more_than_one_row = false;
  bool other_dialect = false;
  std::shared_ptr<CSVStateMachine> state_machine;
};

}  // namespace duckdb
