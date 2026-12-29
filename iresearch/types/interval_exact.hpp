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

#include <utility>

#include "iresearch/types/interval.hpp"

namespace duckdb {

struct interval_exact_t : interval_t {
  bool operator==(const interval_exact_t& right) const {
    return months == right.months && days == right.days &&
           micros == right.micros;
  }
  template<typename H>
  friend H AbslHashValue(H state, const interval_exact_t& value) {
    return H::combine(std::move(state), value.months, value.days, value.micros);
  }
};

}  // namespace duckdb
