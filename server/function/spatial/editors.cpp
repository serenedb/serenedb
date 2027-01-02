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
#include <limits>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/measures.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/point_column.hpp"
#include "iresearch/utils/geo/shape_filter.hpp"
#include "iresearch/utils/geo/snapping.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/edit.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::AxisValues;
using irs::geo::Columns;
using irs::geo::EmptyMembers;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryTree;
using irs::geo::HasAxis;
using irs::geo::kAxes;
using irs::geo::Member;
using irs::geo::ShapeFilter;
using irs::geo::ShapeWriter;
using irs::geo::VertexColumns;
using irs::geo::VertexMap;
using irs::geo::Vertices;
using enum GeometryType;

struct Forced : VertexEditing {
  static constexpr bool kNeedsType = true;

  VertexMap MapOf(VertexType from) const noexcept {
    VertexMap map{.axes = axes};
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (HasAxis(axes, axis) && !HasAxis(from, axis)) {
        map.changed |= GeometryAxes::Of(axis);
      }
    }
    return map;
  }

  void Change(const VertexColumns& from, const AxisValues& to,
              GeometryType type) const {
    for (size_t axis = 2; axis != kAxes; ++axis) {
      if (!to[axis]) {
        continue;
      }
      const auto value = values[axis];
      for (idx_t at = 0; at != from.size; ++at) {
        const bool is_empty = IsPointLike(type) && IsNowhere(from, at);
        to[axis][at] =
          is_empty ? std::numeric_limits<double>::quiet_NaN() : value;
      }
    }
  }

  static bool IsNowhere(const VertexColumns& from, idx_t at) noexcept {
    return absl::c_all_of(from.axes, [&](const double* axis) {
      return !axis || std::isnan(axis[at]);
    });
  }

  VertexType axes;
  std::array<double, kAxes> values{};
};

void Force2d(DataChunk& args, ExpressionState&, Vector& result) {
  EditShapes<>(args, result, [] { return Forced{.axes = VertexType::XY}; });
}

template<VertexType Axes>
void Force3d(DataChunk& args, ExpressionState&, Vector& result) {
  EditShapes<double>(args, result, [](double value) {
    return Forced{.axes = Axes, .values = {0, 0, value, value}};
  });
}

void Force4d(DataChunk& args, ExpressionState&, Vector& result) {
  EditShapes<double, double>(args, result, [](double z, double m) {
    return Forced{.axes = VertexType::XYZM, .values = {0, 0, z, m}};
  });
}

struct Permuted : VertexEditing {
  VertexMap MapOf(VertexType axes) const noexcept {
    return {.axes = axes, .order = order};
  }
  static void Change(const VertexColumns&, const AxisValues&, GeometryType) {}

  std::array<size_t, kAxes> order;
};

void FlipCoordinates(DataChunk& args, ExpressionState&, Vector& result) {
  EditShapes<>(args, result, [] { return Permuted{.order = {1, 0, 2, 3}}; });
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

struct Swapped : VertexEditing {
  VertexMap MapOf(VertexType axes) const {
    if (!HasAxis(axes, left) || !HasAxis(axes, right)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_SwapOrdinates: the geometry has no such ordinate"));
    }
    VertexMap map{.axes = axes};
    std::swap(map.order[left], map.order[right]);
    return map;
  }
  static void Change(const VertexColumns&, const AxisValues&, GeometryType) {}

  size_t left;
  size_t right;
};

void SwapOrdinates(DataChunk& args, ExpressionState&, Vector& result) {
  EditShapes<string_t>(args, result, [](const string_t& names) {
    if (names.GetSize() != 2) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_SwapOrdinates takes the names of two ordinates"));
    }
    return Swapped{.left = AxisOf(names.GetData()[0]),
                   .right = AxisOf(names.GetData()[1])};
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
  EditShapes<>(args, result, [&] { return Reversed{.columns = columns}; });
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
  EditShapes<>(args, result, [&] {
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

  bool Keeps(size_t row) const noexcept {
    return rows[row] == Identity().rows[row] && offset[row] == 0;
  }

  std::array<std::array<double, 3>, 3> rows;
  std::array<double, 3> offset;
};

struct Moved : VertexEditing {
  VertexMap MapOf(VertexType axes) const noexcept {
    VertexMap map{.axes = axes};
    for (size_t axis = 0; axis != 3; ++axis) {
      if (HasAxis(axes, axis) && !matrix.Keeps(axis)) {
        map.changed |= GeometryAxes::Of(axis);
      }
    }
    return map;
  }

  void Change(const VertexColumns& from, const AxisValues& to,
              GeometryType) const {
    const auto* const xs = from.axes[0];
    const auto* const ys = from.axes[1];
    const auto* const zs = from.axes[2];
    for (size_t axis = 0; axis != 3; ++axis) {
      auto* const __restrict out = to[axis];
      if (!out) {
        continue;
      }
      const auto [of_x, of_y, of_z] = matrix.rows[axis];
      const auto offset = matrix.offset[axis];
      if (!zs || of_z == 0) {
        for (idx_t at = 0; at != from.size; ++at) {
          out[at] = of_x * xs[at] + of_y * ys[at] + offset;
        }
      } else {
        for (idx_t at = 0; at != from.size; ++at) {
          out[at] = of_x * xs[at] + of_y * ys[at] + of_z * zs[at] + offset;
        }
      }
    }
  }

  Matrix matrix;
};

template<typename... Arguments, typename MakeMatrix>
void Move(DataChunk& args, Vector& result, MakeMatrix&& make_matrix) {
  EditShapes<Arguments...>(
    args, result, [&](const Arguments&... arguments) -> std::optional<Moved> {
      const std::optional<Matrix> matrix = make_matrix(arguments...);
      return matrix ? std::optional{Moved{.matrix = *matrix}} : std::nullopt;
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

void ScaleBy(DataChunk& args, ExpressionState&, Vector& result) {
  Move<double, double, double>(args, result, Scaled);
}

void ScaleByPoint(DataChunk& args, ExpressionState&, Vector& result) {
  Move<GeometryRow, GeometryRow>(
    args, result,
    [](const GeometryRow& factor,
       const GeometryRow& origin) -> std::optional<Matrix> {
      const auto by = RequirePoint(factor, "ST_Scale");
      const auto around = RequirePoint(origin, "ST_Scale");
      if (by.empty || around.empty) {
        return std::nullopt;
      }
      return Scaled(by.at[0], by.at[1], HasZ(by.axes) ? by.at[2] : 1)
        .Around({around.at[0], around.at[1], around.at[2]});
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
    args, result,
    [](double radians, const GeometryRow& origin) -> std::optional<Matrix> {
      const auto around = RequirePoint(origin, "ST_Rotate");
      if (around.empty) {
        return std::nullopt;
      }
      return Rotated<0, 1>(radians).Around({around.at[0], around.at[1], 0});
    });
}

struct Shifted : VertexEditing {
  static VertexMap MapOf(VertexType axes) noexcept {
    return {.axes = axes, .changed = GeometryAxes::Of(size_t{0})};
  }
  static void Change(const VertexColumns& from, const AxisValues& to,
                     GeometryType) {
    const auto* const xs = from.axes[0];
    auto* const __restrict out = to[0];
    for (idx_t at = 0; at != from.size; ++at) {
      out[at] = xs[at] + (xs[at] < 0 ? 360 : (xs[at] > 180 ? -360 : 0));
    }
  }
};

void ShiftLongitude(DataChunk& args, ExpressionState&, Vector& result) {
  EditShapes<>(args, result, [] { return Shifted{}; });
}

struct Grid {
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

struct Snapped : VertexEditing {
  VertexMap MapOf(VertexType axes) const noexcept {
    VertexMap map{.axes = axes};
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (HasAxis(axes, axis) && grid.size[axis] > 0) {
        map.changed |= GeometryAxes::Of(axis);
      }
    }
    return map;
  }

  void Change(const VertexColumns& from, const AxisValues& to,
              GeometryType) const {
    for (size_t axis = 0; axis != kAxes; ++axis) {
      for (idx_t at = 0; to[axis] && at != from.size; ++at) {
        to[axis][at] = grid.Snap(axis, from.axes[axis][at]);
      }
    }
  }

  Grid grid;
};

template<typename... Arguments, typename MakeThin>
void ThinShapes(DataChunk& args, Vector& result, EmptyMembers empty_members,
                MakeThin&& make_thin) {
  ShapeFilter filter;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, Arguments...>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row,
        const Arguments&... arguments) -> std::optional<string_t> {
      auto* const thin = make_thin(arguments...);
      if (!thin) {
        return std::nullopt;
      }
      filter.Read(row, empty_members,
                  [&](GeometryType type, uint32_t, const Vertices& vertices,
                      Columns& kept) { (*thin)(type, vertices, kept); });
      filter.Write(writer);
      return writer.Finish();
    });
}

template<typename... Arguments, typename MakeGrid>
void SnapTo(DataChunk& args, Vector& result, MakeGrid&& make_grid) {
  const auto grid_of =
    [&](const Arguments&... arguments) -> std::optional<Grid> {
    return make_grid(arguments...);
  };
  if (irs::geo::PointColumn{irs::geo::GeometryRows{args.data[0]}, args.size()}
        .IsReadable()) {
    EditShapes<Arguments...>(
      args, result,
      [&](const Arguments&... arguments) -> std::optional<Snapped> {
        const auto grid = grid_of(arguments...);
        return grid ? std::optional{Snapped{.grid = *grid}} : std::nullopt;
      });
    return;
  }
  std::optional<Grid> grid;
  ThinShapes<Arguments...>(args, result, EmptyMembers::Drop,
                           [&](const Arguments&... arguments) {
                             grid = grid_of(arguments...);
                             return grid ? &*grid : nullptr;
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
    [](const GeometryRow& origin, double x, double y, double z,
       double m) -> std::optional<Grid> {
      const auto at = RequirePoint(origin, "ST_SnapToGrid");
      return at.empty
               ? std::nullopt
               : std::optional{Grid{.origin = at.at, .size = {x, y, z, m}}};
    });
}

class Repeated {
 public:
  Repeated& Within(double tolerance) noexcept {
    _tolerance = tolerance;
    return *this;
  }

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
  struct Place {
    double value;
    uint32_t at;
    uint32_t before;
  };

  void Order(const Vertices& vertices, size_t axis) {
    for (uint32_t place = 0; place != _order.size(); ++place) {
      _order[place].value = vertices.At(axis, _order[place].at);
      _order[place].before = place;
    }
    irs::ordering::UnstableSort(
      std::span{_order}, [](const Place& left, const Place& right) {
        const auto order = std::weak_order(left.value, right.value);
        return order != 0 ? order < 0 : left.before < right.before;
      });
  }

  void DropPoints(const Vertices& vertices, Columns& out) {
    _order.clear();
    for (uint32_t at = 0; at != vertices.size(); ++at) {
      if (!vertices.IsEmpty(at)) {
        _order.push_back({.value = 0, .at = at, .before = 0});
      }
    }
    Order(vertices, 1);
    _known.Clear(_tolerance);
    std::erase_if(_order, [&](const Place& place) {
      const irs::geo::Point point{vertices.X(place.at), vertices.Y(place.at)};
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
    Order(vertices, 0);
    for (const auto& place : _order) {
      out.Add(vertices, place.at);
    }
  }

  double _tolerance = 0;
  irs::geo::SnapIndex _known;
  std::vector<Place> _order;
};

void RemoveRepeatedPoints(DataChunk& args, ExpressionState&, Vector& result) {
  Repeated repeated;
  ThinShapes<double>(args, result, EmptyMembers::Keep, [&](double tolerance) {
    return &repeated.Within(tolerance);
  });
}

struct PlaneSegment {
  using Values = Columns::Values;

  PlaneSegment(const Values& from, const Values& to) noexcept
    : length{std::hypot(to[0] - from[0], to[1] - from[1])} {}

  static double UnitOf(const ExpressionState&) noexcept { return 1; }
  static double PiecesOf(double pieces) noexcept { return pieces; }
  void Place(double, Values&) const noexcept {}

  double length;
};

struct GlobeSegment {
  using Values = Columns::Values;

  GlobeSegment(const Values& from, const Values& to) noexcept
    : start{irs::geo::PointAt({from[0], from[1]})},
      end{irs::geo::PointAt({to[0], to[1]})},
      length{start.Angle(end)} {}

  static double UnitOf(const ExpressionState& state) {
    return GlobeData::Get(state).OfSphere().Radius();
  }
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
void Segmentize(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto unit = Segment::UnitOf(state);
  Columns columns;
  EditShapes<double>(args, result, [&](double longest) {
    if (!(longest > 0)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_Segmentize: the maximum length must be positive"));
    }
    return Segmented<Segment>{.longest = longest / unit, .columns = columns};
  });
}

class LineEditor {
 public:
  explicit LineEditor(Vector& result)
    : _writer{StringVector::GetStringHeap(result)} {}

  const Vertices& Read(const GeometryRow& row, std::string_view function) {
    RequireType(row, LINESTRING, function);
    _axes = row.Shape().vertex;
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
    [&](const GeometryRow& row, const GeometryRow& point,
        int32_t position) -> std::optional<string_t> {
      const auto& line = editor.Read(row, "ST_AddPoint");
      const auto added = RequirePoint(point, "ST_AddPoint");
      if (added.empty) {
        return std::nullopt;
      }
      const auto count = line.size();
      const auto before = position == -1 ? count : static_cast<idx_t>(position);
      if (position < -1 || before > count) {
        ThrowNoSuchPoint(position, count);
      }
      for (idx_t at = 0; at <= count; ++at) {
        if (at == before) {
          editor.line.Add(added.at);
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
    [&](const GeometryRow& row, int32_t position,
        const GeometryRow& point) -> std::optional<string_t> {
      const auto& line = editor.Read(row, "ST_SetPoint");
      const auto moved = RequirePoint(point, "ST_SetPoint");
      if (moved.empty) {
        return std::nullopt;
      }
      const auto count = static_cast<int64_t>(line.size());
      const auto to = position < 0 ? count + position : position;
      if (to < 0 || to >= count) {
        ThrowNoSuchPoint(position, line.size());
      }
      for (idx_t at = 0; at != line.size(); ++at) {
        editor.line.Add(at == static_cast<idx_t>(to) ? moved.at
                                                     : Columns::At(line, at));
      }
      return editor.Write();
    });
}

void Scroll(DataChunk& args, ExpressionState&, Vector& result) {
  LineEditor editor{result};
  Evaluate<string_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row,
        const GeometryRow& point) -> std::optional<string_t> {
      const auto& line = editor.Read(row, "ST_Scroll");
      const auto start = RequirePoint(point, "ST_Scroll");
      if (start.empty) {
        return std::nullopt;
      }
      const auto count = line.size();
      if (count == 0 || Columns::At(line, 0) != Columns::At(line, count - 1)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_Scroll takes only closed lines"));
      }
      idx_t first = 0;
      while (first != count && Columns::At(line, first) != start.at) {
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

void Multi(DataChunk& args, ExpressionState&, Vector& result) {
  WriteFromTrees<>(
    args, result, [](const GeometryTree& tree, ShapeWriter& writer) {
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
  WriteFromTrees<>(
    args, result, [](const GeometryTree& tree, ShapeWriter& writer) {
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
  const auto for_each = [&](auto&& on_member) {
    ForEachLeaf(tree, root, [&](const Member& member) {
      if (member.shape.type != wanted) {
        return;
      }
      const bool is_empty =
        member.node ? tree.IsEmpty(*member.node)
                    : member.vertices.size() == 0 ||
                        (wanted == POINT && member.vertices.IsEmpty(0));
      if (!is_empty) {
        on_member(member);
      }
    });
  };
  uint32_t members = 0;
  for_each([&](const Member&) { ++members; });
  writer.Begin({type, root.shape.vertex}, members);
  for_each([&](const Member& member) { Write(tree, member, writer); });
  writer.End();
}

void ExtractHighest(DataChunk& args, ExpressionState&, Vector& result) {
  WriteFromTrees<>(
    args, result, [](const GeometryTree& tree, ShapeWriter& writer) {
      auto highest = INVALID;
      for (const auto& node : tree.Nodes()) {
        if (node.Type() != GEOMETRYCOLLECTION && node.Type() != MULTIPOLYGON &&
            node.parts != 0) {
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
}

void ExtractType(DataChunk& args, ExpressionState&, Vector& result) {
  WriteFromTrees<int32_t>(
    args, result,
    [](const GeometryTree& tree, ShapeWriter& writer, int32_t type) {
      if (type < 1 || type > 3) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_CollectionExtract: the type is 1 for "
                                "points, 2 for lines or 3 for polygons"));
      }
      Extract(tree, GeometryType{static_cast<uint8_t>(type)}, writer);
    });
}

ScalarFunction Editor(std::vector<GeoParameter> more, scalar_function_t execute,
                      GeometryAxes reads = kAllAxes) {
  more.insert(more.begin(), Geom());
  return MakeGeoFunction(reads, std::move(more), LogicalType::GEOMETRY(),
                         execute);
}

std::vector<GeoParameter> Numbers(const std::vector<std::string_view>& names) {
  std::vector<GeoParameter> numbers;
  numbers.reserve(names.size());
  for (const auto name : names) {
    numbers.push_back(Number(name));
  }
  return numbers;
}

}  // namespace

ScalarFunction StForce2dFun::GetFunction() {
  return Editor({}, Force2d, kPlaneAxes);
}

ScalarFunction StForce3dFun::GetFunction() {
  return Editor({Number("zvalue", 0)}, Force3d<VertexType::XYZ>, kSpaceAxes);
}

ScalarFunction StForce3dmFun::GetFunction() {
  return Editor({Number("mvalue", 0)}, Force3d<VertexType::XYM>,
                GeometryAxes::Of(VertexType::XYM));
}

ScalarFunction StForce4dFun::GetFunction() {
  return Editor({Number("zvalue", 0), Number("mvalue", 0)}, Force4d);
}

ScalarFunction StForcecollectionFun::GetFunction() {
  return Editor({}, ForceCollection);
}

ScalarFunction StFlipcoordinatesFun::GetFunction() {
  return Editor({}, FlipCoordinates);
}

ScalarFunction StSwapordinatesFun::GetFunction() {
  return Editor({Text("ordinates")}, SwapOrdinates);
}

ScalarFunction StReverseFun::GetFunction() { return Editor({}, Reverse); }

ScalarFunction StForcepolygoncwFun::GetFunction() {
  return Editor({}, OrientRings<false>);
}

ScalarFunction StForcepolygonccwFun::GetFunction() {
  return Editor({}, OrientRings<true>);
}

ScalarFunctionSet StAffineFun::GetFunctions() {
  return Overloads({
    Editor(Numbers({"a", "b", "d", "e", "xoff", "yoff"}), AffineOnPlane),
    Editor(Numbers({"a", "b", "c", "d", "e", "f", "g", "h", "i", "xoff", "yoff",
                    "zoff"}),
           Affine),
  });
}

ScalarFunction StTranslateFun::GetFunction() {
  return Editor({Number("deltax"), Number("deltay"), Number("deltaz", 0)},
                Translate);
}

ScalarFunctionSet StScaleFun::GetFunctions() {
  return Overloads({
    Editor({Number("xfactor"), Number("yfactor"), Number("zfactor", 1)},
           ScaleBy),
    Editor({Geom("factor"), OriginParameter()}, ScaleByPoint),
  });
}

ScalarFunction StTransscaleFun::GetFunction() {
  return Editor(
    {Number("deltax"), Number("deltay"), Number("xfactor"), Number("yfactor")},
    TransScale);
}

ScalarFunctionSet StRotateFun::GetFunctions() {
  return Overloads({
    Editor({Number("radians")}, Rotate<0, 1>),
    Editor({Number("radians"), Number("x0"), Number("y0")}, RotateAroundXY),
    Editor({Number("radians"), Geom("origin")}, RotateAroundPoint),
  });
}

ScalarFunction StRotatezFun::GetFunction() {
  return Editor({Number("radians")}, Rotate<0, 1>);
}

ScalarFunction StRotatexFun::GetFunction() {
  return Editor({Number("radians")}, Rotate<1, 2>);
}

ScalarFunction StRotateyFun::GetFunction() {
  return Editor({Number("radians")}, Rotate<2, 0>);
}

ScalarFunction StShiftlongitudeFun::GetFunction() {
  return Editor({}, ShiftLongitude);
}

ScalarFunctionSet StSnaptogridFun::GetFunctions() {
  return Overloads({
    Editor({Number("size")}, SnapToGrid),
    Editor({Number("sizex"), Number("sizey")}, SnapToGrid),
    Editor(
      {Number("originx"), Number("originy"), Number("sizex"), Number("sizey")},
      SnapToGrid),
    Editor({Geom("origin"), Number("sizex"), Number("sizey"), Number("sizez"),
            Number("sizem")},
           SnapToPointGrid),
  });
}

ScalarFunction StRemoverepeatedpointsFun::GetFunction() {
  return Editor({Number("tolerance", 0)}, RemoveRepeatedPoints);
}

ScalarFunctionSet StSegmentizeFun::GetFunctions() {
  return Overloads({
    Editor({Number("max_length")}, Segmentize<PlaneSegment>),
    MakeGeoFunction(kAllAxes, {Geog(), Number("max_length")},
                    LogicalType::GEOGRAPHY(), Segmentize<GlobeSegment>,
                    {.bind = GlobeData::Bind}),
  });
}

ScalarFunction StAddpointFun::GetFunction() {
  constexpr int32_t kLast = -1;
  return Editor({Geom("point"), Integer("position", kLast)}, AddPoint);
}

ScalarFunction StRemovepointFun::GetFunction() {
  return Editor({Integer("position")}, RemovePoint);
}

ScalarFunction StSetpointFun::GetFunction() {
  return Editor({Integer("position"), Geom("point")}, SetPoint);
}

ScalarFunction StScrollFun::GetFunction() {
  return Editor({Geom("point")}, Scroll);
}

ScalarFunction StLineextendFun::GetFunction() {
  return Editor({Number("distance_forward"), Number("distance_backward", 0)},
                LineExtend);
}

ScalarFunction StMultiFun::GetFunction() { return Editor({}, Multi); }

ScalarFunctionSet StCollectionextractFun::GetFunctions() {
  return Overloads({
    Editor({}, ExtractHighest),
    Editor({Integer("type")}, ExtractType),
  });
}

}  // namespace duckdb
