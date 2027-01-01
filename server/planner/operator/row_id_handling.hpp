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

#include "iresearch/utils/constants.hpp"

namespace duckdb {

//! How a data-modifying operator handles a target row-id that appears more than
//! once in its input (e.g. an UPDATE ... FROM whose join matches a target row
//! via several source rows). Decouples the duplicate-row-id policy from the SQL
//! syntax that produced it.
enum class RowIdHandling : uint8_t {
  //! Row-ids are assumed unique; do not deduplicate (keeps the lock-free path).
  //! Used by plain UPDATE.
  ASSUME_UNIQUE = 0,
  //! Deduplicate row-ids, keeping the first occurrence of each. Used by UPDATE
  //! ... FROM.
  KEEP_FIRST = 1,
  KEEP_FIRST_OF_STATEMENT = 2,
};

}  // namespace duckdb
