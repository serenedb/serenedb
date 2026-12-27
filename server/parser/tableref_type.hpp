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

#include <magic_enum/magic_enum.hpp>

#include "iresearch/utils/constants.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Table Reference Types
//===--------------------------------------------------------------------===//
enum class TableReferenceType : uint8_t {
  INVALID = 0,           // invalid table reference type
  BASE_TABLE = 1,        // base table reference
  SUBQUERY = 2,          // output of a subquery
  JOIN = 3,              // output of join
  TABLE_FUNCTION = 5,    // table producing function
  EXPRESSION_LIST = 6,   // expression list
  CTE = 7,               // Recursive CTE
  EMPTY_FROM = 8,        // placeholder for empty FROM
  PIVOT = 9,             // pivot statement
  SHOW_REF = 10,         // SHOW statement
  COLUMN_DATA = 11,      // column data collection
  BOUND_TABLE_REF = 13,  // Bound table ref
  MATCH_RECOGNIZE = 14,  // MATCH_RECOGNIZE
  FILE = 15,
  GRAPH_TABLE = 16,
};

}  // namespace duckdb
namespace magic_enum {

template<>
constexpr customize::customize_t
customize::enum_name<duckdb::TableReferenceType>(
  duckdb::TableReferenceType value) noexcept {
  if (value == duckdb::TableReferenceType::EMPTY_FROM) {
    return "EMPTY";
  }
  return default_tag;
}

}  // namespace magic_enum
