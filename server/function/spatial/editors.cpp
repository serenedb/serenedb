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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <s2/s2edge_distances.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <compare>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/measures.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/snapping.hpp"
#include "iresearch/utils/geo/spheroid.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/edit.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::Columns;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryTree;
using irs::geo::kAxes;
using irs::geo::Member;
using irs::geo::ShapeWriter;
using irs::geo::Spheroid;
using irs::geo::Vertex;
using irs::geo::Vertices;
using enum GeometryType;

template<VertexType Axes>
struct Forced : Editing {
  static VertexType AxesOf(VertexType) noexcept { return Axes; }
  static const irs::geo::Vertices& Vertices(
    GeometryShape, uint32_t, const irs::geo::Vertices& vertices) noexcept {
    return vertices;
  }
};

void Force2d(DataChunk& args, ExpressionState&, Vector& result) {
  EditShapes<>(args, result,
               [](ShapeWriter&) { return Forced<VertexType::XY>{}; });
}

template<VertexType Axes>
void Force3d(DataChunk& args, ExpressionState&, Vector& result) {
  EditShapes<double>(args, result, [](ShapeWriter& writer, double value) {
    writer.SetMissing(value, value);
    return Forced<Axes>{};
  });
}

void Force4d(DataChunk& args, ExpressionState&, Vector& result) {
  EditShapes<double, double>(args, result,
                             [](ShapeWriter& writer, double z, double m) {
                               writer.SetMissing(z, m);
                               return Forced<VertexType::XYZM>{};
                             });
}

struct Permuted : VertexEditing {
  irs::geo::Vertices Vertices(GeometryShape, uint32_t,
                              const irs::geo::Vertices& vertices) const {
    std::array<const_data_ptr_t, kAxes> axes{};
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (vertices.Has(axis)) {
        axes[axis] = vertices.DataAt(order[axis], 0);
      }
    }
    return {axes, vertices.Stride(), vertices.size()};
  }

  std::array<size_t, kAxes> order;
};

void FlipCoordinates(DataChunk& args, ExpressionState&, Vector& result) {
  EditShapes<>(args, result,
               [](ShapeWriter&) { return Permuted{.order = {1, 0, 2, 3}}; });
}

size_t AxisOf(char name) {
  constexpr std::string_view kNames = "xyzm";
  const auto axis = kNames.find(absl::ascii_tolower(name));
  if (axis == std::string_view::npos) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Invalid ordinate '", std::string_view{&name, 1},
                            "': expected one of x, y, z, m"));
  }
  return axis;
}

void SwapOrdinates(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const string_t& names) {
      if (names.GetSize() != 2) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("ST_SwapOrdinates takes the names of two ordinates"));
      }
      Permuted edit{.order = {0, 1, 2, 3}};
      const auto left = AxisOf(names.GetData()[0]);
      const auto right = AxisOf(names.GetData()[1]);
      const auto axes = row.Shape().vertex;
      if (!irs::geo::HasAxis(axes, left) || !irs::geo::HasAxis(axes, right)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("ST_SwapOrdinates: the geometry has no such ordinate"));
      }
      std::swap(edit.order[left], edit.order[right]);
      row.Read(EditSink{writer, edit});
      return writer.Finish();
    });
}

struct Reversed : Editing {
  irs::geo::Vertices Vertices(GeometryShape shape, uint32_t,
                              const irs::geo::Vertices& vertices) {
    return IsPointLike(shape.type) ? vertices : Of(vertices);
  }

  irs::geo::Vertices Of(const irs::geo::Vertices& vertices) {
    const auto count = vertices.size();
    columns.Resize(count);
    for (size_t axis = 0; axis != kAxes; ++axis) {
      auto* out = columns.Axis(axis);
      for (idx_t at = 0; vertices.Has(axis) && at != count; ++at) {
        out[at] = vertices.At(axis, count - 1 - at);
      }
    }
    return columns.View();
  }

  Columns& columns;
};

void Reverse(DataChunk& args, ExpressionState&, Vector& result) {
  Columns columns;
  EditShapes<>(args, result,
               [&](ShapeWriter&) { return Reversed{.columns = columns}; });
}

struct Oriented : Editing {
  irs::geo::Vertices Vertices(GeometryShape shape, uint32_t ring,
                              const irs::geo::Vertices& vertices) {
    const bool counter_clockwise = (ring == 0) == shells_counter_clockwise;
    if (shape.type != POLYGON || vertices.size() == 0 ||
        (irs::geo::SignedRingArea(vertices) >= 0) == counter_clockwise) {
      return vertices;
    }
    return Reversed{.columns = columns}.Of(vertices);
  }

  Columns& columns;
  bool shells_counter_clockwise;
};

template<bool ShellsCounterClockwise>
void OrientRings(DataChunk& args, ExpressionState&, Vector& result) {
  Columns columns;
  EditShapes<>(args, result, [&](ShapeWriter&) {
    return Oriented{.columns = columns,
                    .shells_counter_clockwise = ShellsCounterClockwise};
  });
}

struct Matrix {
  static Matrix Identity() noexcept {
    return {.rows = {{{1, 0, 0}, {0, 1, 0}, {0, 0, 1}}}, .offset = {0, 0, 0}};
  }

  Matrix Around(const std::array<double, 3>& origin) const noexcept {
    auto moved = *this;
    for (size_t row = 0; row != 3; ++row) {
      moved.offset[row] += origin[row];
      for (size_t axis = 0; axis != 3; ++axis) {
        moved.offset[row] -= rows[row][axis] * origin[axis];
      }
    }
    return moved;
  }

  std::array<std::array<double, 3>, 3> rows;
  std::array<double, 3> offset;
};

struct Moved : VertexEditing {
  irs::geo::Vertices Vertices(GeometryShape, uint32_t,
                              const irs::geo::Vertices& vertices) {
    columns.Clear();
    columns.Add(vertices);
    const auto count = vertices.size();
    auto* __restrict xs = columns.Axis(0);
    auto* __restrict ys = columns.Axis(1);
    auto* __restrict zs = columns.Axis(2);
    const auto [rows, offset] = matrix;
    const auto to = [&](size_t row, double x, double y, double z) {
      return rows[row][0] * x + rows[row][1] * y + rows[row][2] * z +
             offset[row];
    };
    const bool is_tilted = rows[0][2] != 0 || rows[1][2] != 0;
    if (vertices.Has(2) && is_tilted) {
      for (idx_t at = 0; at != count; ++at) {
        const auto x = xs[at];
        const auto y = ys[at];
        const auto z = zs[at];
        xs[at] = to(0, x, y, z);
        ys[at] = to(1, x, y, z);
        zs[at] = to(2, x, y, z);
      }
    } else {
      for (idx_t at = 0; vertices.Has(2) && at != count; ++at) {
        zs[at] = to(2, xs[at], ys[at], zs[at]);
      }
      for (idx_t at = 0; at != count; ++at) {
        const auto x = xs[at];
        const auto y = ys[at];
        xs[at] = rows[0][0] * x + rows[0][1] * y + offset[0];
        ys[at] = rows[1][0] * x + rows[1][1] * y + offset[1];
      }
    }
    return columns.View();
  }

  Matrix matrix;
  Columns& columns;
};

template<typename... Arguments, typename MakeMatrix>
void Move(DataChunk& args, Vector& result, MakeMatrix&& make_matrix) {
  Columns columns;
  EditShapes<Arguments...>(
    args, result, [&](ShapeWriter&, const Arguments&... arguments) {
      return Moved{.matrix = make_matrix(arguments...), .columns = columns};
    });
}

void AffineOnPlane(DataChunk& args, ExpressionState&, Vector& result) {
  Move<double, double, double, double, double, double>(
    args, result,
    [](double a, double b, double d, double e, double x, double y) {
      return Matrix{.rows = {{{a, b, 0}, {d, e, 0}, {0, 0, 1}}},
                    .offset = {x, y, 0}};
    });
}

void Affine(DataChunk& args, ExpressionState&, Vector& result) {
  Move<double, double, double, double, double, double, double, double, double,
       double, double, double>(
    args, result,
    [](double a, double b, double c, double d, double e, double f, double g,
       double h, double i, double x, double y, double z) {
      return Matrix{.rows = {{{a, b, c}, {d, e, f}, {g, h, i}}},
                    .offset = {x, y, z}};
    });
}

void Translate(DataChunk& args, ExpressionState&, Vector& result) {
  Move<double, double, double>(args, result, [](double x, double y, double z) {
    auto matrix = Matrix::Identity();
    matrix.offset = {x, y, z};
    return matrix;
  });
}

Matrix Scaled(double x, double y, double z) noexcept {
  return {.rows = {{{x, 0, 0}, {0, y, 0}, {0, 0, z}}}, .offset = {0, 0, 0}};
}

Vertex RequirePoint(const GeometryRow& row, const char* function) {
  if (!row.IsPoint()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function, " takes a point there"));
  }
  return PointOf(row);
}

std::array<double, 3> OriginOf(const Vertex& vertex) noexcept {
  return {vertex.at[0], vertex.at[1], vertex.at[2]};
}

void ScaleBy(DataChunk& args, ExpressionState&, Vector& result) {
  Move<double, double, double>(args, result, Scaled);
}

void ScaleByPoint(DataChunk& args, ExpressionState&, Vector& result) {
  Move<GeometryRow, GeometryRow>(
    args, result, [](const GeometryRow& factor, const GeometryRow& origin) {
      const auto vertex = RequirePoint(factor, "ST_Scale");
      return Scaled(vertex.at[0], vertex.at[1],
                    HasZ(vertex.axes) ? vertex.at[2] : 1)
        .Around(OriginOf(RequirePoint(origin, "ST_Scale")));
    });
}

void TransScale(DataChunk& args, ExpressionState&, Vector& result) {
  Move<double, double, double, double>(
    args, result, [](double x, double y, double x_factor, double y_factor) {
      auto matrix = Scaled(x_factor, y_factor, 1);
      matrix.offset = {x * x_factor, y * y_factor, 0};
      return matrix;
    });
}

template<size_t From, size_t To>
Matrix Rotated(double radians) noexcept {
  auto matrix = Matrix::Identity();
  const auto sin = std::sin(radians);
  const auto cos = std::cos(radians);
  matrix.rows[From][From] = cos;
  matrix.rows[From][To] = -sin;
  matrix.rows[To][From] = sin;
  matrix.rows[To][To] = cos;
  return matrix;
}

template<size_t From, size_t To>
void Rotate(DataChunk& args, ExpressionState&, Vector& result) {
  Move<double>(args, result, Rotated<From, To>);
}

void RotateAroundXY(DataChunk& args, ExpressionState&, Vector& result) {
  Move<double, double, double>(
    args, result, [](double radians, double x, double y) {
      return Rotated<0, 1>(radians).Around({x, y, 0});
    });
}

void RotateAroundPoint(DataChunk& args, ExpressionState&, Vector& result) {
  Move<double, GeometryRow>(
    args, result, [](double radians, const GeometryRow& origin) {
      const auto at = RequirePoint(origin, "ST_Rotate").at;
      return Rotated<0, 1>(radians).Around({at[0], at[1], 0});
    });
}

struct Shifted : VertexEditing {
  irs::geo::Vertices Vertices(GeometryShape, uint32_t,
                              const irs::geo::Vertices& vertices) {
    columns.Clear();
    columns.Add(vertices);
    auto* xs = columns.Axis(0);
    for (idx_t at = 0; at != vertices.size(); ++at) {
      xs[at] += xs[at] < 0 ? 360 : (xs[at] > 180 ? -360 : 0);
    }
    return columns.View();
  }

  Columns& columns;
};

void ShiftLongitude(DataChunk& args, ExpressionState&, Vector& result) {
  Columns columns;
  EditShapes<>(args, result,
               [&](ShapeWriter&) { return Shifted{.columns = columns}; });
}

template<typename Thin>
class Thinner {
 public:
  explicit Thinner(Thin& thin) noexcept : _thin{thin} {}

  void Write(const GeometryTree& tree, ShapeWriter& writer) {
    WriteNode(tree, tree.Root(), writer);
  }

 private:
  static size_t MinimumOf(GeometryType type) noexcept {
    switch (type) {
      case LINESTRING:
      case MULTILINESTRING:
        return 2;
      case POLYGON:
        return 4;
      default:
        return 1;
    }
  }

  bool IsKept(const GeometryTree& tree, const GeometryTree::Node& node) {
    const auto runs = tree.RunsOf(node);
    if (node.Type() == GEOMETRYCOLLECTION || node.Type() == MULTIPOLYGON) {
      bool kept = false;
      bool is_empty = true;
      tree.ForEachChild(node, [&](const GeometryTree::Node& child) {
        kept = kept || IsKept(tree, child);
        is_empty = false;
      });
      return is_empty ? !Thin::kDropsEmpty : kept;
    }
    const bool is_empty = absl::c_all_of(runs, [&](const Vertices& run) {
      return run.size() == 0 || (node.Type() == POINT && run.IsEmpty(0));
    });
    if (is_empty) {
      return !Thin::kDropsEmpty;
    }
    if (node.Type() == POLYGON) {
      return Size(node, runs[0]) >= 4;
    }
    return absl::c_any_of(runs, [&](const Vertices& run) {
      return Size(node, run) >= MinimumOf(node.Type());
    });
  }

  idx_t Size(const GeometryTree::Node& node, const Vertices& run) {
    _columns.Clear();
    _thin(node.Type(), run, _columns);
    return _columns.size();
  }

  void WriteNode(const GeometryTree& tree, const GeometryTree::Node& node,
                 ShapeWriter& writer) {
    const auto runs = tree.RunsOf(node);
    const auto minimum = MinimumOf(node.Type());
    if (node.Type() == GEOMETRYCOLLECTION || node.Type() == MULTIPOLYGON) {
      uint32_t kept = 0;
      tree.ForEachChild(node, [&](const GeometryTree::Node& child) {
        kept += IsKept(tree, child);
      });
      writer.Begin(node.shape, kept);
      tree.ForEachChild(node, [&](const GeometryTree::Node& child) {
        if (IsKept(tree, child)) {
          WriteNode(tree, child, writer);
        }
      });
      writer.End();
      return;
    }
    if (node.Type() == POLYGON || node.Type() == MULTILINESTRING) {
      const bool dropped = node.Type() == POLYGON && !IsKept(tree, node);
      uint32_t kept = 0;
      for (const auto& run : runs) {
        kept += !dropped && Size(node, run) >= minimum;
      }
      writer.Begin(node.shape, kept);
      for (const auto& run : runs) {
        if (!dropped && Size(node, run) >= minimum) {
          writer.Part(_columns.View());
        }
      }
      writer.End();
      return;
    }
    _columns.Clear();
    for (const auto& run : runs) {
      _thin(node.Type(), run, _columns);
    }
    if (node.Type() == LINESTRING && _columns.size() < minimum) {
      _columns.Clear();
    }
    writer.Begin(node.shape, node.Type() == MULTIPOINT
                               ? static_cast<uint32_t>(_columns.size())
                               : 1);
    writer.Part(_columns.View());
    writer.End();
  }

  Thin& _thin;
  Columns _columns;
};

struct Grid {
  static constexpr bool kDropsEmpty = true;

  double Snap(size_t axis, double value) const noexcept {
    return size[axis] > 0
             ? std::rint((value - origin[axis]) / size[axis]) * size[axis] +
                 origin[axis]
             : value;
  }

  void operator()(GeometryType type, const Vertices& vertices,
                  Columns& out) const {
    const auto first = out.size();
    for (idx_t at = 0; at != vertices.size(); ++at) {
      auto vertex = Columns::At(vertices, at);
      if (!IsPointLike(type) || !vertices.IsEmpty(at)) {
        for (size_t axis = 0; axis != kAxes; ++axis) {
          vertex[axis] = Snap(axis, vertex[axis]);
        }
      }
      if (out.size() == first || type == MULTIPOINT ||
          vertex != Columns::At(out.View(), out.size() - 1)) {
        out.Add(vertex);
      }
    }
  }

  std::array<double, kAxes> origin{};
  std::array<double, kAxes> size{};
};

template<typename... Arguments, typename MakeGrid>
void SnapTo(DataChunk& args, Vector& result, MakeGrid&& make_grid) {
  GeometryTree tree;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, Arguments...>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const Arguments&... arguments) {
      tree.Read(row);
      auto grid = make_grid(arguments...);
      Thinner{grid}.Write(tree, writer);
      return writer.Finish();
    });
}

void SnapToGrid(DataChunk& args, ExpressionState&, Vector& result) {
  switch (args.ColumnCount()) {
    case 2:
      SnapTo<double>(args, result, [](double size) {
        return Grid{.size = {size, size, 0, 0}};
      });
      break;
    case 3:
      SnapTo<double, double>(args, result, [](double x, double y) {
        return Grid{.size = {x, y, 0, 0}};
      });
      break;
    default:
      SnapTo<double, double, double, double>(
        args, result, [](double x, double y, double x_size, double y_size) {
          return Grid{.origin = {x, y, 0, 0}, .size = {x_size, y_size, 0, 0}};
        });
  }
}

void SnapToPointGrid(DataChunk& args, ExpressionState&, Vector& result) {
  SnapTo<GeometryRow, double, double, double, double>(
    args, result,
    [](const GeometryRow& origin, double x, double y, double z, double m) {
      return Grid{.origin = RequirePoint(origin, "ST_SnapToGrid").at,
                  .size = {x, y, z, m}};
    });
}

class Repeated {
 public:
  static constexpr bool kDropsEmpty = false;

  explicit Repeated(double tolerance) noexcept : _tolerance{tolerance} {}

  void operator()(GeometryType type, const Vertices& vertices, Columns& out) {
    if (type == MULTIPOINT) {
      return DropPoints(vertices, out);
    }
    const auto first = out.size();
    const auto squared = _tolerance * _tolerance;
    const auto near = [&](idx_t kept, idx_t at) {
      const auto view = out.View();
      const auto dx = view.X(kept) - vertices.X(at);
      const auto dy = view.Y(kept) - vertices.Y(at);
      return _tolerance > 0
               ? dx * dx + dy * dy <= squared
               : Columns::At(view, kept) == Columns::At(vertices, at);
    };
    const auto count = vertices.size();
    const idx_t minimum = type == POLYGON ? 4 : 2;
    for (idx_t at = 0; at != count; ++at) {
      const bool last = at + 1 == count;
      const auto needed =
        minimum > out.size() - first ? minimum - (out.size() - first) : 0;
      if (at == 0 || type == POINT || count - at <= needed ||
          !near(out.size() - 1, at)) {
        out.Add(vertices, at);
      } else if (last && out.size() - first > 1) {
        const auto end = Columns::At(vertices, at);
        for (size_t axis = 0; axis != kAxes; ++axis) {
          out.Axis(axis)[out.size() - 1] = end[axis];
        }
      }
    }
  }

 private:
  void DropPoints(const Vertices& vertices, Columns& out) {
    _order.clear();
    for (idx_t at = 0; at != vertices.size(); ++at) {
      if (!vertices.IsEmpty(at)) {
        _order.push_back(at);
      }
    }
    absl::c_stable_sort(_order, [&](idx_t left, idx_t right) {
      return std::weak_order(vertices.Y(left), vertices.Y(right)) < 0;
    });
    _known.Clear(_tolerance);
    std::erase_if(_order, [&](idx_t at) {
      const irs::geo::Point point{vertices.X(at), vertices.Y(at)};
      if (!point.IsFinite()) {
        return false;
      }
      if (_known.Nearest(point)) {
        return true;
      }
      _known.Add(point);
      return false;
    });
    if (_order.size() == vertices.size()) {
      out.Add(vertices);
      return;
    }
    absl::c_stable_sort(_order, [&](idx_t left, idx_t right) {
      return std::weak_order(vertices.X(left), vertices.X(right)) < 0;
    });
    for (const auto at : _order) {
      out.Add(vertices, at);
    }
  }

  double _tolerance;
  irs::geo::SnapIndex _known;
  std::vector<idx_t> _order;
};

void RemoveRepeatedPoints(DataChunk& args, ExpressionState&, Vector& result) {
  SnapTo<double>(args, result,
                 [](double tolerance) { return Repeated{tolerance}; });
}

struct PlaneSegment {
  using Values = Columns::Values;

  PlaneSegment(const Values& from, const Values& to) noexcept
    : length{std::hypot(to[0] - from[0], to[1] - from[1])} {}

  static double PiecesOf(double pieces) noexcept { return pieces; }
  void Place(double, Values&) const noexcept {}

  double length;
};

struct GlobeSegment {
  using Values = Columns::Values;

  GlobeSegment(const Values& from, const Values& to) noexcept
    : start{irs::geo::PointAt({from[0], from[1]})},
      end{irs::geo::PointAt({to[0], to[1]})},
      length{start.Angle(end) * Spheroid::Wgs84().MeanRadius()} {}

  static double PiecesOf(double pieces) noexcept {
    return static_cast<double>(std::bit_ceil(static_cast<uint64_t>(pieces)));
  }

  void Place(double part, Values& vertex) const {
    const auto [x, y] = irs::geo::DegreesOf(S2::Interpolate(start, end, part));
    vertex[0] = x;
    vertex[1] = y;
  }

  S2Point start;
  S2Point end;
  double length;
};

template<typename Segment>
struct Segmented : Editing {
  irs::geo::Vertices Vertices(GeometryShape shape, uint32_t,
                              const irs::geo::Vertices& vertices) {
    if (IsPointLike(shape.type)) {
      return vertices;
    }
    const auto count = vertices.size();
    columns.Clear();
    for (idx_t at = 0; at != count; ++at) {
      const auto to = Columns::At(vertices, at);
      if (at != 0) {
        const auto from = Columns::At(vertices, at - 1);
        if (from == to && (at + 1 != count || columns.size() > 1)) {
          continue;
        }
        Split(from, to);
      }
      columns.Add(to);
    }
    constexpr idx_t kSmallestRing = 4;
    const bool is_flat =
      shape.type == POLYGON && columns.size() < kSmallestRing;
    return is_flat ? vertices : columns.View();
  }

  void Split(const Columns::Values& from, const Columns::Values& to) {
    const Segment segment{from, to};
    const auto least = std::ceil(segment.length / longest);
    constexpr double kMostPieces = 1e8;
    if (!(static_cast<double>(columns.size()) + least < kMostPieces)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_Segmentize: the maximum length is too small"));
    }
    const auto pieces = Segment::PiecesOf(least);
    for (double piece = 1; piece < pieces; ++piece) {
      auto vertex = from;
      for (size_t axis = 0; axis != kAxes; ++axis) {
        vertex[axis] += (to[axis] - from[axis]) * piece / pieces;
      }
      segment.Place(piece / pieces, vertex);
      columns.Add(vertex);
    }
  }

  double longest;
  Columns& columns;
};

template<typename Segment>
void Segmentize(DataChunk& args, ExpressionState&, Vector& result) {
  Columns columns;
  EditShapes<double>(args, result, [&](ShapeWriter&, double longest) {
    if (!(longest > 0)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_Segmentize: the maximum length must be positive"));
    }
    return Segmented<Segment>{.longest = longest, .columns = columns};
  });
}

class LineEditor {
 public:
  explicit LineEditor(Vector& result)
    : _writer{StringVector::GetStringHeap(result)} {}

  const Vertices& Read(const GeometryRow& row, const char* function) {
    _axes = row.Shape().vertex;
    if (row.Shape().type != LINESTRING) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(function, " takes only lines"));
    }
    _tree.Read(row);
    line.Clear();
    return _tree.RunsOf(_tree.Root())[0];
  }

  string_t Write() {
    _writer.Begin({LINESTRING, _axes}, 1);
    _writer.Part(line.View());
    _writer.End();
    return _writer.Finish();
  }

  Columns line;

 private:
  GeometryTree _tree;
  ShapeWriter _writer;
  VertexType _axes = VertexType::XY;
};

[[noreturn]] IRS_NO_INLINE void ThrowNoSuchPoint(int32_t at, idx_t count) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("There is no point ", at, " in a line of ", count,
                          " points, counted from 0"));
}

void AddPoint(DataChunk& args, ExpressionState&, Vector& result) {
  LineEditor editor{result};
  Evaluate<string_t, GeometryRow, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const GeometryRow& point, int32_t position) {
      const auto& line = editor.Read(row, "ST_AddPoint");
      const auto vertex = RequirePoint(point, "ST_AddPoint").at;
      const auto count = line.size();
      const auto before = position == -1 ? count : static_cast<idx_t>(position);
      if (position < -1 || before > count) {
        ThrowNoSuchPoint(position, count);
      }
      for (idx_t at = 0; at <= count; ++at) {
        if (at == before) {
          editor.line.Add(vertex);
        }
        if (at != count) {
          editor.line.Add(line, at);
        }
      }
      return editor.Write();
    });
}

void RemovePoint(DataChunk& args, ExpressionState&, Vector& result) {
  LineEditor editor{result};
  Evaluate<string_t, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t position) {
      const auto& line = editor.Read(row, "ST_RemovePoint");
      const auto count = line.size();
      if (position < 0 || static_cast<idx_t>(position) >= count) {
        ThrowNoSuchPoint(position, count);
      }
      if (count < 3) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("ST_RemovePoint: a line keeps at least 2 points"));
      }
      for (idx_t at = 0; at != count; ++at) {
        if (at != static_cast<idx_t>(position)) {
          editor.line.Add(line, at);
        }
      }
      return editor.Write();
    });
}

void SetPoint(DataChunk& args, ExpressionState&, Vector& result) {
  LineEditor editor{result};
  Evaluate<string_t, GeometryRow, int32_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t position, const GeometryRow& point) {
      const auto& line = editor.Read(row, "ST_SetPoint");
      const auto vertex = RequirePoint(point, "ST_SetPoint").at;
      const auto count = static_cast<int64_t>(line.size());
      const auto to = position < 0 ? count + position : position;
      if (to < 0 || to >= count) {
        ThrowNoSuchPoint(position, line.size());
      }
      for (idx_t at = 0; at != line.size(); ++at) {
        editor.line.Add(at == static_cast<idx_t>(to) ? vertex
                                                     : Columns::At(line, at));
      }
      return editor.Write();
    });
}

void Scroll(DataChunk& args, ExpressionState&, Vector& result) {
  LineEditor editor{result};
  Evaluate<string_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const GeometryRow& point) {
      const auto& line = editor.Read(row, "ST_Scroll");
      const auto start = RequirePoint(point, "ST_Scroll").at;
      const auto count = line.size();
      if (count == 0 || Columns::At(line, 0) != Columns::At(line, count - 1)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_Scroll takes only closed lines"));
      }
      idx_t first = 0;
      while (first != count && Columns::At(line, first) != start) {
        ++first;
      }
      if (first == count) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_Scroll: the line has no such point"));
      }
      for (idx_t at = 0; at + 1 < count; ++at) {
        editor.line.Add(line, (first + at) % (count - 1));
      }
      editor.line.Add(line, first);
      return editor.Write();
    });
}

void LineExtend(DataChunk& args, ExpressionState&, Vector& result) {
  LineEditor editor{result};
  const auto extend = [&](const GeometryRow& row, double forward,
                          double backward) -> std::optional<string_t> {
    if (!(forward >= 0) || !(backward >= 0)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_LineExtend: a distance must not be negative"));
    }
    const auto& line = editor.Read(row, "ST_LineExtend");
    const auto count = line.size();
    if (count == 0) {
      return std::nullopt;
    }
    const auto extend_end = [&](bool at_end, double distance) {
      const auto vertex_at = [&](idx_t at) {
        return Columns::At(line, at_end ? count - 1 - at : at);
      };
      if (!(distance > 0)) {
        return;
      }
      auto vertex = vertex_at(0);
      for (idx_t at = 1; at != count; ++at) {
        const auto before = vertex_at(at);
        const auto length =
          std::hypot(vertex[0] - before[0], vertex[1] - before[1]);
        if (length == 0) {
          continue;
        }
        for (size_t axis = 0; axis != kAxes; ++axis) {
          vertex[axis] += (vertex[axis] - before[axis]) * (distance / length);
        }
        editor.line.Add(vertex);
        return;
      }
    };
    extend_end(/*at_end=*/false, backward);
    editor.line.Add(line);
    extend_end(/*at_end=*/true, forward);
    return editor.Write();
  };
  Evaluate<string_t, GeometryRow, double, double>(ArgumentsOf(args),
                                                  args.size(), result, extend);
}

template<typename Function>
void RewriteTree(DataChunk& args, Vector& result, Function&& function) {
  GeometryTree tree;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow>(ArgumentsOf(args), args.size(), result,
                                  [&](const GeometryRow& row) {
                                    tree.Read(row);
                                    function(tree, writer);
                                    return writer.Finish();
                                  });
}

void Multi(DataChunk& args, ExpressionState&, Vector& result) {
  RewriteTree(args, result, [](const GeometryTree& tree, ShapeWriter& writer) {
    const auto& root = tree.Root();
    if (root.Type() >= MULTIPOINT) {
      tree.Write(root, writer);
      return;
    }
    const GeometryType type{
      static_cast<uint8_t>(std::to_underlying(root.Type()) + 3)};
    const bool empty = tree.IsEmpty(root);
    writer.Begin({type, root.shape.vertex}, empty ? 0 : 1);
    if (!empty) {
      tree.Write(root, writer);
    }
    writer.End();
  });
}

void ForceCollection(DataChunk& args, ExpressionState&, Vector& result) {
  RewriteTree(args, result, [](const GeometryTree& tree, ShapeWriter& writer) {
    const auto& root = tree.Root();
    uint32_t members = 0;
    tree.ForEachMember(root, [&](const Member&) { ++members; });
    writer.Begin({GEOMETRYCOLLECTION, root.shape.vertex}, members);
    tree.ForEachMember(
      root, [&](const Member& member) { Write(tree, member, writer); });
    writer.End();
  });
}

GeometryType SimpleOf(GeometryType type) noexcept {
  return type >= MULTIPOINT && type != GEOMETRYCOLLECTION
           ? GeometryType{static_cast<uint8_t>(std::to_underlying(type) - 3)}
           : type;
}

void Extract(const GeometryTree& tree, GeometryType wanted,
             ShapeWriter& writer) {
  const auto& root = tree.Root();
  if (root.Type() == wanted) {
    tree.Write(root, writer);
    return;
  }
  if (root.Type() < MULTIPOINT) {
    writer.Empty({wanted, root.shape.vertex});
    return;
  }
  const GeometryType type{static_cast<uint8_t>(std::to_underlying(wanted) + 3)};
  const auto for_each = [&](auto&& self, const GeometryTree::Node& node,
                            auto&& on_member) -> void {
    if (node.Type() == GEOMETRYCOLLECTION) {
      tree.ForEachChild(node, [&](const GeometryTree::Node& child) {
        self(self, child, on_member);
      });
    } else if (SimpleOf(node.Type()) == wanted) {
      tree.ForEachMember(node, [&](const Member& member) {
        const bool empty =
          member.node ? tree.IsEmpty(*member.node)
                      : member.vertices.size() == 0 ||
                          (wanted == POINT && member.vertices.IsEmpty(0));
        if (!empty) {
          on_member(member);
        }
      });
    }
  };
  uint32_t members = 0;
  for_each(for_each, root, [&](const Member&) { ++members; });
  writer.Begin({type, root.shape.vertex}, members);
  for_each(for_each, root,
           [&](const Member& member) { Write(tree, member, writer); });
  writer.End();
}

void CollectionExtract(DataChunk& args, ExpressionState&, Vector& result) {
  if (args.ColumnCount() == 1) {
    RewriteTree(
      args, result, [](const GeometryTree& tree, ShapeWriter& writer) {
        auto highest = INVALID;
        for (const auto& node : tree.Nodes()) {
          if (node.Type() != GEOMETRYCOLLECTION &&
              node.Type() != MULTIPOLYGON && node.parts != 0) {
            highest = std::max(highest, SimpleOf(node.Type()));
          }
          if (node.Type() == POLYGON) {
            highest = POLYGON;
          }
        }
        if (tree.Root().Type() < MULTIPOINT) {
          tree.Write(tree.Root(), writer);
        } else if (highest == INVALID) {
          writer.Empty({GEOMETRYCOLLECTION, tree.Root().shape.vertex});
        } else {
          Extract(tree, highest, writer);
        }
      });
    return;
  }
  GeometryTree tree;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t type) {
      if (type < 1 || type > 3) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_CollectionExtract: the type is 1 for "
                                "points, 2 for lines or 3 for polygons"));
      }
      tree.Read(row);
      Extract(tree, GeometryType{static_cast<uint8_t>(type)}, writer);
      return writer.Finish();
    });
}

ScalarFunction OfGeometry(std::span<const GeoParameter> more,
                          scalar_function_t execute) {
  std::vector<GeoParameter> parameters{{"geom", LogicalType::GEOMETRY()}};
  parameters.insert(parameters.end(), more.begin(), more.end());
  return MakeGeoFunction(parameters, LogicalType::GEOMETRY(), execute,
                         GeoTypes::PropagateCRS);
}

ScalarFunction WithDoubles(std::initializer_list<const char*> names,
                           scalar_function_t execute) {
  std::vector<GeoParameter> more;
  for (const auto* name : names) {
    more.push_back({name, LogicalType::DOUBLE});
  }
  return OfGeometry(more, execute);
}

ScalarFunctionSet Overloads(std::initializer_list<ScalarFunction> functions) {
  ScalarFunctionSet set;
  for (const auto& function : functions) {
    set.AddFunction(function);
  }
  return set;
}

GeoParameter OfPoint(const char* name) {
  return {name, LogicalType::GEOMETRY()};
}

GeoParameter OfInteger(const char* name) {
  return {name, LogicalType::INTEGER};
}

GeoParameter OfDouble(const char* name) { return {name, LogicalType::DOUBLE}; }

GeoParameter OfDouble(const char* name, double value) {
  return {name, LogicalType::DOUBLE, Value::DOUBLE(value)};
}

using More = std::vector<GeoParameter>;

}  // namespace

ScalarFunction StForce2dFun::GetFunction() { return OfGeometry({}, Force2d); }

ScalarFunction StForce3dFun::GetFunction() {
  return OfGeometry(More{OfDouble("zvalue", 0)}, Force3d<VertexType::XYZ>);
}

ScalarFunction StForce3dmFun::GetFunction() {
  return OfGeometry(More{OfDouble("mvalue", 0)}, Force3d<VertexType::XYM>);
}

ScalarFunction StForce4dFun::GetFunction() {
  return OfGeometry(More{OfDouble("zvalue", 0), OfDouble("mvalue", 0)},
                    Force4d);
}

ScalarFunction StForcecollectionFun::GetFunction() {
  return OfGeometry({}, ForceCollection);
}

ScalarFunction StFlipcoordinatesFun::GetFunction() {
  return OfGeometry({}, FlipCoordinates);
}

ScalarFunction StSwapordinatesFun::GetFunction() {
  return OfGeometry(More{{"ordinates", LogicalType::VARCHAR}}, SwapOrdinates);
}

ScalarFunction StReverseFun::GetFunction() { return OfGeometry({}, Reverse); }

ScalarFunction StForcepolygoncwFun::GetFunction() {
  return OfGeometry({}, OrientRings<false>);
}

ScalarFunction StForcepolygonccwFun::GetFunction() {
  return OfGeometry({}, OrientRings<true>);
}

ScalarFunctionSet StAffineFun::GetFunctions() {
  return Overloads(
    {WithDoubles({"a", "b", "d", "e", "xoff", "yoff"}, AffineOnPlane),
     WithDoubles(
       {"a", "b", "c", "d", "e", "f", "g", "h", "i", "xoff", "yoff", "zoff"},
       Affine)});
}

ScalarFunction StTranslateFun::GetFunction() {
  return OfGeometry(
    More{OfDouble("deltax"), OfDouble("deltay"), OfDouble("deltaz", 0)},
    Translate);
}

ScalarFunctionSet StScaleFun::GetFunctions() {
  return Overloads(
    {OfGeometry(
       More{OfDouble("xfactor"), OfDouble("yfactor"), OfDouble("zfactor", 1)},
       ScaleBy),
     OfGeometry(More{OfPoint("factor"), OriginParameter()}, ScaleByPoint)});
}

ScalarFunction StTransscaleFun::GetFunction() {
  return WithDoubles({"deltax", "deltay", "xfactor", "yfactor"}, TransScale);
}

ScalarFunctionSet StRotateFun::GetFunctions() {
  return Overloads({WithDoubles({"radians"}, Rotate<0, 1>),
                    WithDoubles({"radians", "x0", "y0"}, RotateAroundXY),
                    OfGeometry(More{OfDouble("radians"), OfPoint("origin")},
                               RotateAroundPoint)});
}

ScalarFunction StRotatezFun::GetFunction() {
  return WithDoubles({"radians"}, Rotate<0, 1>);
}

ScalarFunction StRotatexFun::GetFunction() {
  return WithDoubles({"radians"}, Rotate<1, 2>);
}

ScalarFunction StRotateyFun::GetFunction() {
  return WithDoubles({"radians"}, Rotate<2, 0>);
}

ScalarFunction StShiftlongitudeFun::GetFunction() {
  return OfGeometry({}, ShiftLongitude);
}

ScalarFunctionSet StSnaptogridFun::GetFunctions() {
  return Overloads(
    {WithDoubles({"size"}, SnapToGrid),
     WithDoubles({"sizex", "sizey"}, SnapToGrid),
     WithDoubles({"originx", "originy", "sizex", "sizey"}, SnapToGrid),
     OfGeometry(More{OfPoint("origin"), OfDouble("sizex"), OfDouble("sizey"),
                     OfDouble("sizez"), OfDouble("sizem")},
                SnapToPointGrid)});
}

ScalarFunction StRemoverepeatedpointsFun::GetFunction() {
  return OfGeometry(More{OfDouble("tolerance", 0)}, RemoveRepeatedPoints);
}

ScalarFunctionSet StSegmentizeFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(WithDoubles({"max_length"}, Segmentize<PlaneSegment>));
  set.AddFunction(MakeGeoFunction(
    std::array<GeoParameter, 2>{{{"geog", LogicalType::GEOGRAPHY()},
                                 {"max_length", LogicalType::DOUBLE}}},
    LogicalType::GEOGRAPHY(), Segmentize<GlobeSegment>,
    GeoTypes::PropagateCRS));
  return set;
}

ScalarFunction StAddpointFun::GetFunction() {
  constexpr int32_t kLast = -1;
  return OfGeometry(
    More{OfPoint("point"),
         {"position", LogicalType::INTEGER, Value::INTEGER(kLast)}},
    AddPoint);
}

ScalarFunction StRemovepointFun::GetFunction() {
  return OfGeometry(More{OfInteger("position")}, RemovePoint);
}

ScalarFunction StSetpointFun::GetFunction() {
  return OfGeometry(More{OfInteger("position"), OfPoint("point")}, SetPoint);
}

ScalarFunction StScrollFun::GetFunction() {
  return OfGeometry(More{OfPoint("point")}, Scroll);
}

ScalarFunction StLineextendFun::GetFunction() {
  return OfGeometry(
    More{OfDouble("distance_forward"), OfDouble("distance_backward", 0)},
    LineExtend);
}

ScalarFunction StMultiFun::GetFunction() { return OfGeometry({}, Multi); }

ScalarFunctionSet StCollectionextractFun::GetFunctions() {
  return Overloads({OfGeometry({}, CollectionExtract),
                    OfGeometry(More{OfInteger("type")}, CollectionExtract)});
}

}  // namespace duckdb
