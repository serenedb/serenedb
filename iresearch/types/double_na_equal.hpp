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

#include <bit>
#include <cstdint>

#include "iresearch/types/logical_type.hpp"

namespace duckdb {

// special double/float class to deal with dictionary encoding and NaN equality
struct double_na_equal {
  double_na_equal() : val(0) {}
  explicit double_na_equal(const double val_p) : val(val_p) {}
  // NOLINTNEXTLINE: allow implicit conversion to double
  operator double() const { return val; }

  bool operator==(const double_na_equal& right) const {
    return std::bit_cast<uint64_t>(val) == std::bit_cast<uint64_t>(right.val);
  }

  double val;
};

struct float_na_equal {
  float_na_equal() : val(0) {}
  explicit float_na_equal(const float val_p) : val(val_p) {}
  // NOLINTNEXTLINE: allow implicit conversion to float
  operator float() const { return val; }

  bool operator==(const float_na_equal& right) const {
    return std::bit_cast<uint32_t>(val) == std::bit_cast<uint32_t>(right.val);
  }

  float val;
};

}  // namespace duckdb
