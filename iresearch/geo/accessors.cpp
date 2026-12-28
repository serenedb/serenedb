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

#include "iresearch/formats/column/codecs/numeric/numeric_kernels.hpp"
#include "iresearch/geo/geometry_rows.hpp"

namespace irs::geo {
namespace {

using duckdb::idx_t;

template<typename T, typename ValueOf>
void MapRows(const duckdb::Vector& vector, const GeometryRows& rows,
             idx_t count, duckdb::Vector& result, ValueOf&& value_of) {
  const bool constant =
    vector.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  result.SetVectorType(constant ? duckdb::VectorType::CONSTANT_VECTOR
                                : duckdb::VectorType::FLAT_VECTOR);
  auto* out = duckdb::FlatVector::GetDataMutableUnsafe<T>(result);
  auto& valid = result.BufferMutable().GetValidityMask();
  const auto distinct = constant ? idx_t{1} : count;
  for (idx_t row = 0; row != distinct; ++row) {
    const std::optional<T> value =
      rows.IsValid(row) ? value_of(row) : std::nullopt;
    if (value) {
      out[row] = *value;
    } else {
      valid.SetInvalid(row);
    }
  }
  duckdb::FlatVector::SetSize(result, count);
}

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

bool ReferencesAxis(const GeometryRows& rows, size_t axis, idx_t count,
                    duckdb::Vector& result) {
  const auto* values = rows.PointAxis(axis);
  if (!values || codecs::numeric::FloatBoundsOf<double>(
                   duckdb::FlatVector::GetData<double>(*values), count)
                   .nan) {
    return false;
  }
  result.Reference(*values);
  return true;
}

struct CountSink {
  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    points = shape.type == duckdb::GeometryType::POINT ||
             shape.type == duckdb::GeometryType::MULTIPOINT;
  }

  void Part(const Vertices& vertices) noexcept {
    count += static_cast<uint32_t>(vertices.size());
    for (idx_t i = 0; points && i != vertices.size(); ++i) {
      count -= vertices.IsEmpty(i);
    }
  }

  void End() noexcept {}

  uint32_t count = 0;
  bool points = false;
};

}  // namespace

void OrdinatesOfPoints(const duckdb::Vector& vector, size_t axis, idx_t count,
                       duckdb::Vector& result, std::string_view function) {
  const GeometryRows rows{vector};
  if (ReferencesAxis(rows, axis, count, result)) {
    return;
  }
  MapRows<double>(vector, rows, count, result, [&](idx_t row) {
    PointSink sink{.axis = axis};
    rows.Read(row, sink);
    if (!sink.is_point) {
      throw duckdb::InvalidInputException("%s only supports POINT geometries",
                                          function);
    }
    return sink.value;
  });
}

void OrdinatesOrNull(const duckdb::Vector& vector, size_t axis, idx_t count,
                     duckdb::Vector& result) {
  const GeometryRows rows{vector};
  if (ReferencesAxis(rows, axis, count, result)) {
    return;
  }
  MapRows<double>(vector, rows, count, result, [&](idx_t row) {
    PointSink sink{.axis = axis};
    rows.Read(row, sink);
    return sink.value && std::isnan(*sink.value) ? std::nullopt : sink.value;
  });
}

void VertexCounts(const duckdb::Vector& vector, idx_t count,
                  duckdb::Vector& result) {
  const GeometryRows rows{vector};
  MapRows<uint32_t>(vector, rows, count, result, [&](idx_t row) {
    auto vertices = rows.LineVertices(row);
    if (!vertices) {
      CountSink sink;
      rows.Read(row, sink);
      vertices = sink.count;
    }
    return vertices;
  });
}

}  // namespace irs::geo
