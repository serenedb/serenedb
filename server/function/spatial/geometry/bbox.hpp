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

#include "iresearch/types/limits.hpp"
#include "server/function/spatial/geometry/vertex.hpp"

namespace duckdb {

template<typename V>
struct Box {
  using VERTEX_TYPE = V;
  using VALUE_TYPE = typename V::VALUE_TYPE;

  V min;
  V max;

  Box()
    : min(NumericLimits<VALUE_TYPE>::Maximum()),
      max(NumericLimits<VALUE_TYPE>::Minimum()) {}

  Box(const V& min_p, const V& max_p) : min(min_p), max(max_p) {}

  bool IsUnbounded() const { return *this == Box(); }

  // Only does a 2D intersection check
  bool Intersects(const Box& other) const {
    return !(min.x > other.max.x || max.x < other.min.x ||
             min.y > other.max.y || max.y < other.min.y);
  }

  // Only does a 2D containment check
  bool Contains(const Box& other) const {
    return min.x <= other.min.x && min.y <= other.min.y &&
           max.x >= other.max.x && max.y >= other.max.y;
  }

  bool Contains(const V& vertex) const {
    return min.x <= vertex.x && min.y <= vertex.y && max.x >= vertex.x &&
           max.y >= vertex.y;
  }

  void Stretch(const V& vertex) {
    for (idx_t i = 0; i < V::SIZE; i++) {
      min[i] = std::min(vertex[i], min[i]);
      max[i] = std::max(vertex[i], max[i]);
    }
  }

  void Union(const Box& other) {
    for (idx_t i = 0; i < V::SIZE; i++) {
      min[i] = std::min(other.min[i], min[i]);
      max[i] = std::max(other.max[i], max[i]);
    }
  }

  static Box Union(const Box& left, const Box& right) {
    Box result = left;
    result.Union(right);
    return result;
  }

  VALUE_TYPE OverlapArea(const Box& other) const {
    VALUE_TYPE x_overlap =
      std::max(std::min(other.max.x, max.x) - std::max(other.min.x, min.x),
               static_cast<VALUE_TYPE>(0));
    VALUE_TYPE y_overlap =
      std::max(std::min(other.max.y, max.y) - std::max(other.min.y, min.y),
               static_cast<VALUE_TYPE>(0));
    return x_overlap * y_overlap;
  }

  // 2D area
  VALUE_TYPE Area() const { return (max.x - min.x) * (max.y - min.y); }

  // 2D Perimeter
  VALUE_TYPE Perimeter() const { return 2 * (max.x - min.x + max.y - min.y); }

  VERTEX_TYPE Center() const { return (min + max) / 2; }

  bool operator==(const Box& other) const = default;
};

template<typename T>
using Box2D = Box<PointXY<T>>;

}  // namespace duckdb
