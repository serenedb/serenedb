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

#include <type_traits>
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
    static_assert(std::has_unique_object_representations_v<interval_exact_t>);
    return H::combine_contiguous(std::move(state),
                                 reinterpret_cast<const unsigned char*>(&value),
                                 sizeof(value));
  }
};

}  // namespace duckdb
