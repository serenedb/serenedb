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

#include <cmath>
#include <limits>

#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {

struct MathUtil {
  static void format_coord(double d, irs::TrackedVector<char>& buffer,
                           int32_t precision = 15);
  static void format_coord(double x, double y, irs::TrackedVector<char>& buffer,
                           int32_t precision = 15);

  static inline float DoubleToFloatDown(double d) {
    if (d > static_cast<double>(std::numeric_limits<float>::max())) {
      return std::numeric_limits<float>::max();
    }
    if (d < static_cast<double>(std::numeric_limits<float>::lowest())) {
      return -std::numeric_limits<float>::infinity();
    }

    auto f = static_cast<float>(d);
    if (static_cast<double>(f) <= d) {
      return f;
    }
    return std::nextafter(f, std::numeric_limits<float>::lowest());
  }

  static inline float DoubleToFloatUp(double d) {
    if (d > static_cast<double>(std::numeric_limits<float>::max())) {
      return std::numeric_limits<float>::infinity();
    }
    if (d < static_cast<double>(std::numeric_limits<float>::lowest())) {
      return std::numeric_limits<float>::lowest();
    }

    auto f = static_cast<float>(d);
    if (static_cast<double>(f) >= d) {
      return f;
    }
    return std::nextafter(f, std::numeric_limits<float>::max());
  }
};

}  // namespace duckdb
