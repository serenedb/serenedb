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

#include "iresearch/utils/geo/shape_joiner.hpp"

#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::geo {

using duckdb::GeometryShape;
using duckdb::GeometryType;

void ShapeJoiner::Clear() {
  _heap.Destroy();
  _parts.clear();
  _same_type = true;
}

void ShapeJoiner::Start(GeometryShape shape) {
  if (_parts.empty()) {
    _shape = shape;
    return;
  }
  if (shape.vertex != _shape.vertex) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Geometries with different dimensions cannot be collected"));
  }
  _same_type &= shape.type == _shape.type;
}

void ShapeJoiner::Add(const GeometryRow& row) {
  Start(row.Shape());
  row.Read(_writer);
  _parts.push_back(_writer.Finish());
}

void ShapeJoiner::Add(const duckdb::string_t& blob) {
  const auto [type, vertex] =
    duckdb::WKBReader{blob.GetData(), static_cast<uint32_t>(blob.GetSize())}
      .ReadHeader();
  Start({type, vertex});
  _parts.push_back(_heap.AddBlob(blob.AsView()));
}

void ShapeJoiner::Add(const ShapeJoiner& other) {
  for (const auto& part : other._parts) {
    Add(part);
  }
}

std::optional<duckdb::string_t> ShapeJoiner::Finish(ShapeWriter& writer) const {
  if (_parts.empty()) {
    return std::nullopt;
  }
  const auto type = [&] {
    using enum GeometryType;
    if (_same_type) {
      switch (_shape.type) {
        case POINT:
          return MULTIPOINT;
        case LINESTRING:
          return MULTILINESTRING;
        case POLYGON:
          return MULTIPOLYGON;
        default:
          break;
      }
    }
    return GEOMETRYCOLLECTION;
  }();
  return writer.Collection({type, _shape.vertex}, _parts);
}

}  // namespace irs::geo
