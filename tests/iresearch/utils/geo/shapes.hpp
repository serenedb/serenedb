////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <gtest/gtest.h>

#include <cmath>
#include <cstddef>
#include <numbers>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"

namespace tests::geo {

using irs::geo::GeometryRow;
using irs::geo::GeometryRows;
using irs::geo::Point;

using Random = std::mt19937_64;

inline double Uniform(Random& random, double low, double high) {
  return std::uniform_real_distribution<double>{low, high}(random);
}

inline int Between(Random& random, int low, int high) {
  return std::uniform_int_distribution<int>{low, high}(random);
}

class Shapes {
 public:
  explicit Shapes(const std::vector<std::string>& texts)
    : _vector{duckdb::LogicalType::GEOMETRY(), texts.size()} {
    auto* rows = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(_vector);
    auto& heap = duckdb::StringVector::GetStringHeap(_vector);
    for (size_t row = 0; row != texts.size(); ++row) {
      duckdb::ShapeError error;
      const auto parsed = duckdb::Geometry::FromText(
        duckdb::string_t::Unsafe(texts[row]), heap, error);
      EXPECT_TRUE(parsed) << texts[row] << ": " << error.message;
      rows[row] = parsed->shape;
    }
    duckdb::FlatVector::SetSize(_vector, texts.size());
    _rows.emplace(_vector);
  }

  const duckdb::Vector& All() const { return _vector; }
  GeometryRow At(size_t row) const { return {*_rows, row}; }
  std::string Text(size_t row) const {
    return _vector.GetValue(row).ToString();
  }

 private:
  duckdb::Vector _vector;
  std::optional<GeometryRows> _rows;
};

inline std::string Coordinates(const std::vector<Point>& points) {
  return absl::StrJoin(points, ",", [](std::string* out, const Point& point) {
    absl::StrAppend(out, absl::StrFormat("%.17g %.17g", point.x, point.y));
  });
}

inline std::string RandomShape(Random& random, const Point& middle,
                               double size) {
  const auto near = [&] {
    return Point{middle.x + Uniform(random, -size, size),
                 middle.y + Uniform(random, -size, size)};
  };
  switch (Between(random, 0, 3)) {
    case 0:
      return absl::StrCat("POINT(", Coordinates({near()}), ")");
    case 1:
      return absl::StrCat("LINESTRING(", Coordinates({near(), near(), near()}),
                          ")");
    case 2:
      return absl::StrCat("MULTIPOINT(", Coordinates({near(), near()}), ")");
    default: {
      std::vector<Point> ring;
      const auto corners = Between(random, 3, 9);
      for (int at = 0; at != corners; ++at) {
        const auto angle = 2 * std::numbers::pi * at / corners;
        const auto reach = Uniform(random, size / 4, size);
        ring.push_back({middle.x + reach * std::cos(angle),
                        middle.y + reach * std::sin(angle)});
      }
      ring.push_back(ring.front());
      return absl::StrCat("POLYGON((", Coordinates(ring), "))");
    }
  }
}

}  // namespace tests::geo
