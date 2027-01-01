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

#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

template<typename T>
struct PointXY {
  using VALUE_TYPE = T;
  static constexpr idx_t SIZE = 2;

 public:
  T x;
  T y;

 public:
  PointXY() = default;
  PointXY(const T& x_p, const T& y_p) : x(x_p), y(y_p) {}
  explicit PointXY(const T& val_p) : x(val_p), y(val_p) {}

  T& operator[](const idx_t i) {
    D_ASSERT(i < 2);
    return i == 0 ? x : y;
  }
  T operator[](const idx_t i) const {
    D_ASSERT(i < 2);
    return i == 0 ? x : y;
  }

  PointXY operator+(const PointXY& other) const {
    return PointXY(x + other.x, y + other.y);
  }

  PointXY operator-(const PointXY& other) const {
    return PointXY(x - other.x, y - other.y);
  }

  PointXY operator*(const T& factor) const {
    return PointXY(x * factor, y * factor);
  }

  PointXY operator/(const T& factor) const {
    return PointXY(x / factor, y / factor);
  }

  bool ApproxEqualTo(const PointXY& other) const {
    return std::abs(x - other.x) < 1e-6 && std::abs(y - other.y) < 1e-6;
  }

  bool operator==(const PointXY& other) const = default;
};

}  // namespace duckdb
