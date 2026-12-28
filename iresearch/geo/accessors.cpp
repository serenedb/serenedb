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

#include "iresearch/geo/accessors.hpp"

#include <cmath>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <optional>

#include "iresearch/geo/box_rows.hpp"
#include "iresearch/geo/evaluate.hpp"

namespace irs::geo {
namespace {

using duckdb::idx_t;

struct PointSink {
  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    is_point = first && shape.type == duckdb::GeometryType::POINT;
    first = false;
  }

  void Part(const Vertices& vertices) noexcept {
    if (is_point && !vertices.IsEmpty(0) && vertices.Has(axis)) {
      value = vertices.At(axis, 0);
    }
  }

  void End() noexcept {}

  size_t axis;
  std::optional<double> value;
  bool first = true;
  bool is_point = false;
};

bool ReferencesAxis(const duckdb::Vector& vector, size_t axis, idx_t count,
                    duckdb::Vector& result) {
  const GeometryRows rows{vector};
  const auto* values = rows.PointAxis(axis);
  if (!values || codecs::numeric::FloatBoundsOf<double>(
                   duckdb::FlatVector::GetData<double>(*values), count)
                   .nan) {
    return false;
  }
  result.Reference(*values);
  return true;
}

struct AxisSink {
  void Begin(duckdb::GeometryShape, uint32_t) noexcept {}

  void Part(const Vertices& vertices) noexcept {
    if (!vertices.Has(axis)) {
      return;
    }
    if (vertices.Stride() == sizeof(double)) {
      range.Add(vertices.Column(axis), vertices.size());
      return;
    }
    for (idx_t at = 0; at != vertices.size(); ++at) {
      range.Add(vertices.At(axis, at));
    }
  }

  void End() noexcept {}

  size_t axis;
  Range range;
};

struct CountSink {
  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    points = shape.type == duckdb::GeometryType::POINT ||
             shape.type == duckdb::GeometryType::MULTIPOINT;
  }

  void Part(const Vertices& vertices) noexcept {
    count += static_cast<int32_t>(vertices.size());
    for (idx_t i = 0; points && i != vertices.size(); ++i) {
      count -= vertices.IsEmpty(i);
    }
  }

  void End() noexcept {}

  int32_t count = 0;
  bool points = false;
};

}  // namespace

void OrdinatesOfPoints(const duckdb::Vector& vector, size_t axis, idx_t count,
                       duckdb::Vector& result, std::string_view function) {
  if (ReferencesAxis(vector, axis, count, result)) {
    return;
  }
  Evaluate<double, GeometryRow>({&vector, 1}, count, result,
                                [&](const GeometryRow& row) {
                                  PointSink sink{.axis = axis};
                                  row.Read(sink);
                                  if (!sink.is_point) {
                                    throw duckdb::InvalidInputException(
                                      "%s only supports POINT geometries",
                                      function);
                                  }
                                  return sink.value;
                                });
}

void OrdinatesOrNull(const duckdb::Vector& vector, size_t axis, idx_t count,
                     duckdb::Vector& result) {
  if (ReferencesAxis(vector, axis, count, result)) {
    return;
  }
  Evaluate<double, GeometryRow>(
    {&vector, 1}, count, result, [&](const GeometryRow& row) {
      PointSink sink{.axis = axis};
      row.Read(sink);
      return sink.value && std::isnan(*sink.value) ? std::nullopt : sink.value;
    });
}

void BoundsOfRows(const duckdb::Vector& vector, size_t axis, bool max,
                  idx_t count, duckdb::Vector& result) {
  if (ReferencesAxis(vector, axis, count, result)) {
    return;
  }
  Evaluate<double, GeometryRow>(
    {&vector, 1}, count, result,
    [&](const GeometryRow& row) -> std::optional<double> {
      AxisSink sink{.axis = axis};
      row.Read(sink);
      if (sink.range.IsEmpty()) {
        return std::nullopt;
      }
      return max ? sink.range.max : sink.range.min;
    });
}

void VertexCounts(const duckdb::Vector& vector, idx_t count,
                  duckdb::Vector& result) {
  Evaluate<int32_t, GeometryRow>(
    {&vector, 1}, count, result, [](const GeometryRow& row) {
      if (const auto vertices = row.LineVertices()) {
        return static_cast<int32_t>(*vertices);
      }
      CountSink sink;
      row.Read(sink);
      return sink.count;
    });
}

}  // namespace irs::geo
