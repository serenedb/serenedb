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

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <numbers>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/shape_filter.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/simplify.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/edit.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/types/geometric.hpp"

namespace duckdb {
namespace {

using irs::geo::Box;
using irs::geo::Box2d;
using irs::geo::Columns;
using irs::geo::EffectiveAreas;
using irs::geo::EmptyMembers;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::kAxes;
using irs::geo::Point;
using irs::geo::ShapeFilter;
using irs::geo::ShapeWriter;
using irs::geo::Vertices;
using enum GeometryType;

constexpr double kInfinity = std::numeric_limits<double>::infinity();

struct Smoothed : Editing {
  irs::geo::Vertices Vertices(GeometryShape shape, uint32_t,
                              const irs::geo::Vertices& vertices) {
    if (IsPointLike(shape.type) || vertices.size() < 3) {
      return vertices;
    }
    line.Clear();
    line.Add(vertices);
    const bool cuts_ends = shape.type == POLYGON && !keeps_ends;
    for (int32_t round = 0; round != rounds; ++round) {
      Cut(cuts_ends);
      std::swap(line, cut);
    }
    return line.View();
  }

  void Cut(bool cuts_ends) {
    const auto from = line.View();
    const auto count = from.size();
    const auto between = [&](idx_t at, double part) {
      auto vertex = Columns::At(from, at);
      const auto next = Columns::At(from, at + 1);
      for (size_t axis = 0; axis != kAxes; ++axis) {
        vertex[axis] += part * (next[axis] - vertex[axis]);
      }
      return vertex;
    };
    cut.Clear();
    if (!cuts_ends) {
      cut.Add(from, 0);
    }
    for (idx_t at = 0; at + 1 != count; ++at) {
      if (cuts_ends || at != 0) {
        cut.Add(between(at, 0.25));
      }
      if (cuts_ends || at + 2 != count) {
        cut.Add(between(at, 0.75));
      }
    }
    if (cuts_ends) {
      const auto first = Columns::At(cut.View(), 0);
      cut.Add(first);
    } else {
      cut.Add(from, count - 1);
    }
  }

  Columns& line;
  Columns& cut;
  int32_t rounds;
  bool keeps_ends;
};

void Smooth(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr int32_t kMostRounds = 5;
  Columns line;
  Columns cut;
  EditShapes<int32_t, bool>(
    args, result, [&](ShapeWriter&, int32_t rounds, bool keeps_ends) {
      if (rounds < 1 || rounds > kMostRounds) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_ChaikinSmoothing takes from 1 to ",
                                kMostRounds, " iterations, not ", rounds));
      }
      return Smoothed{
        .line = line, .cut = cut, .rounds = rounds, .keeps_ends = keeps_ends};
    });
}

class AreaFilter {
 public:
  explicit AreaFilter(Vector& result)
    : _writer{StringVector::GetStringHeap(result)} {}

  string_t Filter(const GeometryRow& row, double least, bool writes_areas) {
    const auto axes = row.Shape().vertex;
    if (IsPointLike(row.Shape().type)) {
      row.Read(_writer);
      return _writer.Finish();
    }
    _filter.Read(row, EmptyMembers::Keep,
                 [&](GeometryType type, uint32_t part, const Vertices& vertices,
                     Columns& kept) {
                   if (IsPointLike(type)) {
                     kept.Add(vertices);
                   } else {
                     Keep(vertices, type == POLYGON && part == 0 ? 4 : 2, least,
                          writes_areas, kept);
                   }
                 });
    const auto with_m = HasZ(axes) ? VertexType::XYZM : VertexType::XYM;
    _filter.Write(_writer, writes_areas ? with_m : axes);
    return _writer.Finish();
  }

 private:
  void Keep(const Vertices& vertices, uint32_t fewest, double least,
            bool writes_areas, Columns& kept) {
    const auto count = static_cast<uint32_t>(vertices.size());
    _line.Clear();
    _line.Add(vertices);
    const auto areas = _areas.Compute(
      _line.Axis(0), _line.Axis(1), vertices.Has(2) ? _line.Axis(2) : nullptr,
      count, fewest, writes_areas ? kInfinity : least);
    for (uint32_t at = 0; at != count; ++at) {
      if (areas[at] >= least || areas[at] == EffectiveAreas::kKept) {
        kept.Add(vertices, at);
        if (writes_areas) {
          kept.Axis(3)[kept.size() - 1] = areas[at];
        }
      }
    }
  }

  ShapeWriter _writer;
  ShapeFilter _filter;
  Columns _line;
  EffectiveAreas _areas;
};

void SimplifyByArea(DataChunk& args, ExpressionState&, Vector& result) {
  AreaFilter filter{result};
  Evaluate<string_t, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double least) {
      return filter.Filter(row, least, /*writes_areas=*/false);
    });
}

void SetEffectiveArea(DataChunk& args, ExpressionState&, Vector& result) {
  AreaFilter filter{result};
  Evaluate<string_t, GeometryRow, double, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double least, int32_t writes_areas) {
      return filter.Filter(row, least, writes_areas != 0);
    });
}

double KeepDigits(double value, int32_t digits) noexcept {
  constexpr int kMantissaBits = 52;
  if (value == 0 || !std::isfinite(value)) {
    return value;
  }
  constexpr double kBitsPerDigit = std::numbers::ln10 / std::numbers::ln2;
  const auto kept = std::ilogb(value) + 1 + std::ceil(digits * kBitsPerDigit);
  const auto dropped = kMantissaBits - static_cast<int>(std::clamp<double>(
                                         kept, 1, kMantissaBits));
  return std::bit_cast<double>(std::bit_cast<uint64_t>(value) >> dropped
                                                                   << dropped);
}

struct Quantized : Editing {
  irs::geo::Vertices Vertices(GeometryShape, uint32_t,
                              const irs::geo::Vertices& vertices) {
    columns.Clear();
    columns.Add(vertices);
    for (size_t axis = 0; axis != kAxes; ++axis) {
      auto* values = columns.Axis(axis);
      for (idx_t at = 0; vertices.Has(axis) && at != vertices.size(); ++at) {
        values[at] = KeepDigits(values[at], digits[axis]);
      }
    }
    return columns.View();
  }

  Columns& columns;
  std::array<int32_t, kAxes> digits;
};

void Quantize(DataChunk& args, ExpressionState&, Vector& result) {
  Columns columns;
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  const irs::geo::Argument<GeometryRow> rows{args.data[0]};
  const auto first = args.data[1].Values<int32_t>();
  const std::array others{args.data[2].Values<int32_t>(),
                          args.data[3].Values<int32_t>(),
                          args.data[4].Values<int32_t>()};
  const bool is_constant = irs::geo::AreConstant(ArgumentsOf(args));
  result.SetVectorType(is_constant ? VectorType::CONSTANT_VECTOR
                                   : VectorType::FLAT_VECTOR);
  irs::geo::ResultColumn<string_t> out{result};
  for (idx_t row = 0; row != (is_constant ? 1 : args.size()); ++row) {
    if (!rows.IsValid(row) || !first[row].IsValid()) {
      out.SetNull(row);
      continue;
    }
    Quantized edit{.columns = columns, .digits = {}};
    edit.digits.fill(first[row].GetValue());
    for (size_t at = 0; at != others.size(); ++at) {
      if (const auto digits = others[at][row]; digits.IsValid()) {
        edit.digits[at + 1] = digits.GetValue();
      }
    }
    rows[row].Read(EditSink{writer, edit});
    out.Set(row, writer.Finish());
  }
  FlatVector::SetSize(result, args.size());
}

VertexType WithoutM(VertexType axes) noexcept {
  return HasZ(axes) ? VertexType::XYZ : VertexType::XY;
}

void FilterByMeasure(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  ShapeFilter filter;
  const irs::geo::Argument<GeometryRow> rows{args.data[0]};
  const auto lows = args.data[1].Values<double>();
  const auto highs = args.data[2].Values<double>();
  const auto keeps = args.data[3].Values<bool>();
  const bool is_constant = irs::geo::AreConstant(ArgumentsOf(args));
  result.SetVectorType(is_constant ? VectorType::CONSTANT_VECTOR
                                   : VectorType::FLAT_VECTOR);
  irs::geo::ResultColumn<string_t> out{result};
  for (idx_t row = 0; row != (is_constant ? 1 : args.size()); ++row) {
    if (!rows.IsValid(row) || !lows[row].IsValid() || !keeps[row].IsValid()) {
      out.SetNull(row);
      continue;
    }
    const auto low = lows[row].GetValue();
    const auto high = highs[row].IsValid() ? highs[row].GetValue() : kInfinity;
    if (low > high) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ST_FilterByM: the lowest M ", low,
                              " is above the highest one ", high));
    }
    const auto axes = rows[row].Shape().vertex;
    if (!HasM(axes)) {
      rows[row].Read(writer);
      out.Set(row, writer.Finish());
      continue;
    }
    filter.Read(rows[row], EmptyMembers::Drop,
                [&](GeometryType type, uint32_t, const Vertices& vertices,
                    Columns& kept) {
                  const auto first = kept.size();
                  for (idx_t at = 0; at != vertices.size(); ++at) {
                    const auto m = vertices.At(3, at);
                    if (m >= low && m <= high) {
                      kept.Add(vertices, at);
                    }
                  }
                  const auto size = kept.size() - first;
                  if (type != POLYGON || size == 0) {
                    return;
                  }
                  const auto start = Columns::At(kept.View(), first);
                  const auto end = Columns::At(kept.View(), kept.size() - 1);
                  if (start[0] != end[0] || start[1] != end[1]) {
                    kept.Add(start);
                  }
                });
    filter.Write(writer, keeps[row].GetValue() ? axes : WithoutM(axes));
    out.Set(row, writer.Finish());
  }
  FlatVector::SetSize(result, args.size());
}

void RemoveSmallParts(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  ShapeFilter filter;
  Evaluate<string_t, GeometryRow, double, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double width, double height) {
      const auto type = row.Shape().type;
      if (IsPointLike(type) || type == GEOMETRYCOLLECTION) {
        row.Read(writer);
        return writer.Finish();
      }
      filter.Read(
        row, EmptyMembers::Drop,
        [&](GeometryType, uint32_t, const Vertices& vertices, Columns& kept) {
          auto box = Box::Nothing();
          for (idx_t at = 0; at != vertices.size(); ++at) {
            box.Add(Point{vertices.X(at), vertices.Y(at)});
          }
          if (box.high.x - box.low.x >= width &&
              box.high.y - box.low.y >= height) {
            kept.Add(vertices);
          }
        });
      filter.Write(writer);
      return writer.Finish();
    });
}

class View {
 public:
  View(const Box2d& box, bool on_plane) noexcept
    : _box{{box.low[0], box.low[1]}, {box.high[0], box.high[1]}},
      _on_plane{on_plane} {}

  bool Hides(const Point& a, const Point& b) const noexcept {
    return !_box.Meets(Box::Of(a, b)) || (_on_plane && IsBeside(a, b, b));
  }

  bool Hides(const Point& before, const Point& at,
             const Point& after) const noexcept {
    auto box = Box::Of(before, at);
    box.Add(after);
    return !_box.Meets(box) || (_on_plane && (IsBeside(before, at, after) ||
                                              IsBeside(at, after, before) ||
                                              IsBeside(after, before, at)));
  }

 private:
  bool IsBeside(const Point& from, const Point& to,
                const Point& third) const noexcept {
    const auto side = Side(from, to, third);
    const auto is_away = [&](double x, double y) {
      const auto own = Side(from, to, Point{x, y});
      return side == 0 ? own : -side * own;
    };
    const std::array sides{
      is_away(_box.low.x, _box.low.y), is_away(_box.high.x, _box.low.y),
      is_away(_box.low.x, _box.high.y), is_away(_box.high.x, _box.high.y)};
    return absl::c_all_of(sides, [](int one) { return one > 0; }) ||
           (side == 0 &&
            absl::c_all_of(sides, [](int one) { return one < 0; }));
  }

  Box _box;
  bool _on_plane;
};

void KeepVisible(const Vertices& vertices, const View& view, bool is_ring,
                 std::vector<idx_t>& visible) {
  const auto at = [&](idx_t vertex) {
    return Point{vertices.X(vertex), vertices.Y(vertex)};
  };
  visible.clear();
  const auto count = vertices.size();
  for (idx_t vertex = 0; vertex != count; ++vertex) {
    const bool has_next = vertex + 1 != count;
    if (visible.empty()) {
      if (!is_ring && has_next && view.Hides(at(vertex), at(vertex + 1))) {
        continue;
      }
    } else if (has_next &&
               view.Hides(at(visible.back()), at(vertex), at(vertex + 1))) {
      continue;
    } else if (!is_ring && !has_next &&
               view.Hides(at(visible.back()), at(vertex))) {
      continue;
    }
    visible.push_back(vertex);
  }
  if (is_ring) {
    while (visible.size() > 4 &&
           view.Hides(at(visible[visible.size() - 2]), at(visible.front()),
                      at(visible[1]))) {
      visible.erase(visible.begin());
      visible.back() = visible.front();
    }
  }
}

void RemoveInvisible(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  ShapeFilter filter;
  std::vector<idx_t> visible;
  Evaluate<string_t, GeometryRow, Box2d, bool>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const Box2d& bounds, bool on_plane) {
      const auto type = row.Shape().type;
      if (IsPointLike(type) || type == GEOMETRYCOLLECTION) {
        row.Read(writer);
        return writer.Finish();
      }
      const View view{bounds, on_plane};
      filter.Read(row, EmptyMembers::Drop,
                  [&](GeometryType part, uint32_t, const Vertices& vertices,
                      Columns& kept) {
                    KeepVisible(vertices, view, part == POLYGON, visible);
                    for (const auto vertex : visible) {
                      kept.Add(vertices, vertex);
                    }
                  });
      filter.Write(writer);
      return writer.Finish();
    });
}

using ReducerParameters = std::vector<GeoParameter>;

ScalarFunction MakeReducer(ReducerParameters parameters,
                           scalar_function_t execute) {
  parameters.insert(parameters.begin(), {"geom", LogicalType::GEOMETRY()});
  return MakeGeoFunction(parameters, LogicalType::GEOMETRY(), execute,
                         GeoTypes::PropagateCRS);
}

GeoParameter Digits(std::string_view name) {
  return {name, LogicalType::INTEGER, Value{LogicalType::INTEGER}};
}

}  // namespace

ScalarFunction StChaikinsmoothingFun::GetFunction() {
  return MakeReducer(
    {{"niterations", LogicalType::INTEGER, Value::INTEGER(1)},
     {"preserve_end_points", LogicalType::BOOLEAN, Value::BOOLEAN(false)}},
    Smooth);
}

ScalarFunction StSimplifyvwFun::GetFunction() {
  return MakeReducer({{"tolerance", LogicalType::DOUBLE}}, SimplifyByArea);
}

ScalarFunction StSeteffectiveareaFun::GetFunction() {
  return MakeReducer({{"threshold", LogicalType::DOUBLE, Value::DOUBLE(-1)},
                      {"set_area", LogicalType::INTEGER, Value::INTEGER(1)}},
                     SetEffectiveArea);
}

ScalarFunction StQuantizecoordinatesFun::GetFunction() {
  auto function = MakeReducer({{"prec_x", LogicalType::INTEGER},
                               Digits("prec_y"),
                               Digits("prec_z"),
                               Digits("prec_m")},
                              Quantize);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

ScalarFunction StFilterbymFun::GetFunction() {
  auto function =
    MakeReducer({{"min", LogicalType::DOUBLE},
                 {"max", LogicalType::DOUBLE, Value{LogicalType::DOUBLE}},
                 {"returnm", LogicalType::BOOLEAN, Value::BOOLEAN(false)}},
                FilterByMeasure);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

ScalarFunction StRemovesmallpartsFun::GetFunction() {
  return MakeReducer(
    {{"minsizex", LogicalType::DOUBLE}, {"minsizey", LogicalType::DOUBLE}},
    RemoveSmallParts);
}

ScalarFunction StRemoveirrelevantpointsforviewFun::GetFunction() {
  return MakeReducer(
    {{"bounds", irs::pg::BOX2D()},
     {"cartesian_hint", LogicalType::BOOLEAN, Value::BOOLEAN(false)}},
    RemoveInvisible);
}

}  // namespace duckdb
