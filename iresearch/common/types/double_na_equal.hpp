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

#include <cmath>

#include "iresearch/common/types.hpp"

namespace duckdb {

// special double/float class to deal with dictionary encoding and NaN equality
struct double_na_equal {
  double_na_equal() : val(0) {}
  explicit double_na_equal(const double val_p) : val(val_p) {}
  // NOLINTNEXTLINE: allow implicit conversion to double
  operator double() const { return val; }

  bool operator==(const double_na_equal& right) const {
    return std::signbit(val) == std::signbit(right.val) &&
           (val == right.val || (std::isnan(val) && std::isnan(right.val)));
  }

  double val;
};

struct float_na_equal {
  float_na_equal() : val(0) {}
  explicit float_na_equal(const float val_p) : val(val_p) {}
  // NOLINTNEXTLINE: allow implicit conversion to float
  operator float() const { return val; }

  bool operator==(const float_na_equal& right) const {
    return std::signbit(val) == std::signbit(right.val) &&
           (val == right.val || (std::isnan(val) && std::isnan(right.val)));
  }

  float val;
};

}  // namespace duckdb
