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

#include "iresearch/utils/geo/globe_overlay.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/globe_window.hpp"

namespace irs::geo {
namespace {

class LiftingSink {
 public:
  LiftingSink(const GlobeWindow& window, ShapeWriter& writer) noexcept
    : _window{window}, _writer{writer} {}

  void Begin(duckdb::GeometryShape shape, uint32_t parts) {
    _writer.Begin(shape, parts);
  }

  void Part(const Vertices& vertices) {
    constexpr size_t kHeight = 2;
    _degrees.clear();
    for (duckdb::idx_t at = 0; at != vertices.size(); ++at) {
      const auto [x, y] = _window.DegreesAt({vertices.X(at), vertices.Y(at)});
      _degrees.push_back(
        {x, y, vertices.Has(kHeight) ? vertices.At(kHeight, at) : 0});
    }
    const auto* first = duckdb::const_data_ptr_cast(_degrees.data());
    _writer.Part(
      {{first, first + sizeof(double),
        vertices.Has(kHeight) ? first + 2 * sizeof(double) : nullptr, nullptr},
       sizeof(Vertex),
       vertices.size()});
  }

  void End() noexcept {}

 private:
  struct Vertex {
    double x;
    double y;
    double z;
  };

  const GlobeWindow& _window;
  ShapeWriter& _writer;
  std::vector<Vertex> _degrees;
};

}  // namespace

duckdb::string_t GlobeOverlay::Intersect(const GeometryRow& left,
                                         const GeometryRow& right,
                                         ShapeWriter& writer) {
  _left.Read(left);
  _right.Read(right);
  if (_left.IsEmpty() || _right.IsEmpty()) {
    (_right.IsEmpty() ? right : left).Read(writer);
    return writer.Finish();
  }
  const auto empty = [&] {
    using enum duckdb::GeometryType;
    constexpr std::array kTypes{POINT, LINESTRING, POLYGON};
    const bool has_heights = _left.HasHeights() || _right.HasHeights();
    writer.Empty(
      {kTypes[std::min(_left.Dimension(), _right.Dimension())],
       has_heights ? duckdb::VertexType::XYZ : duckdb::VertexType::XY});
    return writer.Finish();
  };
  const auto first = GlobeCap::Around(_left);
  const auto second = GlobeCap::Around(_right);
  const auto& [center, radius] = first.radius <= second.radius ? first : second;
  if (radius > GlobeWindow::kReach) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(_function,
              " needs one of two geographies to lie on one half of "
              "the globe"));
  }
  GlobeWindow window{center};
  _left_drawing.Clear();
  window.Draw(_left, _left_drawing);
  _right_drawing.Clear();
  window.Draw(_right, _right_drawing);
  if (_left_drawing.IsEmpty() || _right_drawing.IsEmpty()) {
    return empty();
  }
  const auto [result, dimension, order] =
    _overlay.ComputeSides(OverlayKind::Intersection, _left_drawing,
                          _right_drawing, /*grid_size=*/-1, &window);
  if (result.IsEmpty()) {
    return empty();
  }
  LiftingSink onto{window, writer};
  result.Write(onto, order);
  return writer.Finish();
}

}  // namespace irs::geo
