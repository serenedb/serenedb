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

#include <utility>

#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::geo {

using duckdb::GeometryType;

void ShapeJoiner::Add(const GeometryRow& row) {
  const auto shape = row.Shape();
  if (_parts++ == 0) {
    _shape = shape;
    _same_type = true;
    _at = _writer.BeginParts();
  }
  if (shape.vertex != _shape.vertex) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Geometries with different dimensions cannot be collected"));
  }
  _same_type &= shape.type == _shape.type;
  if (const auto blob = row.Blob()) {
    _writer.Append(*blob);
  } else {
    row.Read(_writer);
  }
}

std::optional<duckdb::string_t> ShapeJoiner::Finish() {
  if (_parts == 0) {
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
  _writer.EndParts(_at, {type, _shape.vertex}, std::exchange(_parts, 0));
  return _writer.Finish();
}

}  // namespace irs::geo
