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

#include "iresearch/execution/operator/csv_scanner/set_columns.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>

namespace duckdb {

SetColumns::SetColumns(const std::vector<LogicalType>* types_p,
                       const std::vector<Identifier>* names_p)
  : types(types_p), names(names_p) {
  if (!types) {
    D_ASSERT(!types && !names);
  } else {
    D_ASSERT(types->size() == names->size());
  }
}

SetColumns::SetColumns() {}

bool SetColumns::IsSet() const {
  if (!types) {
    return false;
  }
  return !types->empty();
}

idx_t SetColumns::Size() const {
  if (!types) {
    return 0;
  }
  return types->size();
}

bool SetColumns::IsCandidateUnacceptable(const idx_t num_cols,
                                         bool null_padding, bool ignore_errors,
                                         bool last_value_always_empty) const {
  if (!IsSet() || ignore_errors) {
    // We can't say its unacceptable if it's not set or if we ignore errors
    return false;
  }
  idx_t size = Size();
  // If the columns are set and there is a mismatch with the expected number of
  // columns, with null_padding and ignore_errors not set, we don't have a
  // suitable candidate. Note that we compare with max_columns_found + 1,
  // because some broken files have the behaviour where two columns are
  // represented as: | col 1 | col_2 |
  if (num_cols == size || num_cols == size + last_value_always_empty) {
    // Good Candidate
    return false;
  }
  // if we detected more columns than we have set, it's all good because we can
  // null-pad them
  if (null_padding) {
    return false;
  }
  // Unacceptable
  return true;
}

std::string SetColumns::ToString() const {
  return absl::StrCat(
    "columns = { ",
    absl::StrJoin(std::views::iota(idx_t{0}, Size()), ", ",
                  [&](std::string* out, idx_t i) {
                    absl::StrAppend(out, "'", names->at(i).GetIdentifierName(),
                                    "' : '", types->at(i).ToString(), "'");
                  }),
    "}");
}

}  // namespace duckdb
