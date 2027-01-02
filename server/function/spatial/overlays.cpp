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

#include <array>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_overlay.hpp"
#include "iresearch/utils/geo/overlay.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/row_writer.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/list_aggregate.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Overlay;
using irs::geo::OverlayKind;
using irs::geo::RowWriter;
using irs::geo::ShapeLayers;
using irs::geo::ShapeWriter;

constexpr std::string_view NameOf(OverlayKind kind) {
  switch (kind) {
    case OverlayKind::Intersection:
      return "ST_Intersection";
    case OverlayKind::Union:
      return "ST_Union";
    case OverlayKind::Difference:
      return "ST_Difference";
    case OverlayKind::SymmetricDifference:
      return "ST_SymDifference";
  }
  std::unreachable();
}

template<OverlayKind Kind>
struct OverlayState final : FunctionLocalState {
  ShapeArgument<ShapeLayers> left;
  ShapeArgument<ShapeLayers> right;
  Overlay overlay{NameOf(Kind)};
};

template<OverlayKind Kind>
void OverlayShapes(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& own = BeginChunk<OverlayState<Kind>>(args, state);
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, double grid_size) {
      return own.overlay.Compute(Kind, {left, own.left.Of(left)},
                                 {right, own.right.Of(right)}, grid_size,
                                 writer);
    },
    irs::geo::kByShape);
}

GeoParameter GridSize() { return Number("gridsize", -1); }

template<OverlayKind Kind>
ScalarFunction OverlayFunction() {
  return MakeGeoFunction(kAllAxes, {Geom("geom1"), Geom("geom2"), GridSize()},
                         LogicalType::GEOMETRY(), OverlayShapes<Kind>,
                         {.state = InitGeoState<OverlayState<Kind>>});
}

void IntersectOnGlobe(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::GlobeOverlay overlay{NameOf(OverlayKind::Intersection)};
  Evaluate<string_t, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      return overlay.Intersect(left, right, writer);
    });
}

void UniteShapes(DataChunk& args, ExpressionState&, Vector& result) {
  RowWriter writer{ArgumentsOf(args), result};
  Overlay overlay{"ST_UnaryUnion"};
  ShapeLayers shapes;
  Evaluate<string_t, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double grid_size) {
      shapes.Clear();
      row.Read(shapes);
      return shapes.IsEmpty() ? writer.Same(row)
                              : overlay.Unite(shapes, grid_size, writer);
    });
}

template<typename Sink>
class ShiftedSink {
 public:
  ShiftedSink(Sink& sink, double by) noexcept : _sink{sink}, _by{by} {}

  void Begin(GeometryShape shape, uint32_t parts) { _sink.Begin(shape, parts); }
  void End() { _sink.End(); }

  void Part(const irs::geo::Vertices& vertices) {
    _columns.Clear();
    _columns.Add(vertices);
    auto* xs = _columns.Axis(0);
    for (idx_t at = 0; at != vertices.size(); ++at) {
      xs[at] += _by;
    }
    _sink.Part(_columns.View());
  }

 private:
  Sink& _sink;
  double _by;
  irs::geo::Columns _columns;
};

class Wrapper {
 public:
  Wrapper(std::span<const Vector> args, Vector& result)
    : _writer{args, result} {}

  string_t Wrap(const GeometryRow& row, double at, double by) {
    _shapes.Clear();
    row.Read(_shapes);
    _shapes.CheckCoordinates(kName);
    auto box = irs::geo::Box::Nothing();
    for (const auto& layer : _shapes.All()) {
      box.Add(layer.Bounds());
    }
    const bool moves_left = by > 0;
    const auto nearest = moves_left ? box.low.x : box.high.x;
    const auto farthest = moves_left ? box.high.x : box.low.x;
    const auto is_moved = [&](double x) {
      return moves_left ? x < at : x > at;
    };
    if (by == 0 || _shapes.IsEmpty() || !is_moved(nearest)) {
      return _writer.Same(row);
    }
    if (is_moved(farthest)) {
      row.Read(ShiftedSink{_writer, by});
      return _writer.Finish();
    }
    const auto margin =
      1 + std::max(box.high.x - box.low.x, box.high.y - box.low.y);
    MoveParts({{moves_left ? at : box.low.x - margin, box.low.y - margin},
               {moves_left ? box.high.x + margin : at, box.high.y + margin}},
              by);
    return _overlay.Unite(_wrapped, -1, _writer);
  }

 private:
  static constexpr std::string_view kName = "ST_WrapX";

  void MoveParts(const irs::geo::Box& stays, double by) {
    const std::array ring{
      stays.low, irs::geo::Point{stays.low.x, stays.high.y}, stays.high,
      irs::geo::Point{stays.high.x, stays.low.y}, stays.low};
    _side.Clear();
    _side.Begin({GeometryType::POLYGON, VertexType::XY}, 1);
    _side.Part(irs::geo::VerticesOf(ring));
    _side.End();
    _wrapped.Clear();
    for (const auto& layer : _shapes.All()) {
      if (layer.IsEmpty()) {
        continue;
      }
      _overlay.ComputePair(OverlayKind::Intersection, layer, _side, -1, _part);
      Add(layer, _wrapped);
      _overlay.ComputePair(OverlayKind::Difference, layer, _side, -1, _part);
      ShiftedSink shifted{_wrapped, by};
      Add(layer, shifted);
    }
  }

  template<typename Sink>
  void Add(const irs::geo::PlaneShape& layer, Sink& sink) {
    using irs::geo::Grouping;
    if (layer.HasAreas() && !_part.RingCounts().empty()) {
      _part.WritePolygons(sink, Grouping::Always);
    } else if (layer.HasLines() && !_part.Lines().Lines().empty()) {
      _part.WriteLines(sink, Grouping::Always);
    } else if (layer.HasPoints() && _part.Points().VertexCount() != 0) {
      _part.WritePoints(sink, Grouping::Always);
    }
  }

  RowWriter _writer;
  Overlay _overlay{kName};
  ShapeLayers _shapes;
  ShapeLayers _wrapped;
  irs::geo::PlaneShape _side;
  irs::geo::PlaneResult _part;
};

void WrapShapes(DataChunk& args, ExpressionState&, Vector& result) {
  Wrapper wrapper{ArgumentsOf(args), result};
  Evaluate<string_t, GeometryRow, double, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double at, double by) {
      return wrapper.Wrap(row, at, by);
    });
}

struct UnionData final : public FunctionData {
  UnionData(ClientContext& context, double grid_size)
    : context{&context}, grid_size{grid_size} {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<UnionData>(*context, grid_size);
  }

  bool Equals(const FunctionData& other) const final {
    return grid_size == downCast<UnionData>(other).grid_size;
  }

  ClientContext* context;
  double grid_size;
};

void UniteLists(const Vector& lists, idx_t count, Vector& result,
                const FunctionData* data) {
  const auto* const own = data ? &downCast<UnionData>(*data) : nullptr;
  const auto parallel = irs::On(own ? own->context : nullptr);
  const auto grid_size = own ? own->grid_size : -1;
  const irs::geo::GeometryRows rows{ListVector::GetChild(lists)};
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Overlay overlay{NameOf(OverlayKind::Union)};
  ShapeLayers shapes;
  Evaluate<string_t, list_entry_t>(
    {&lists, 1}, count, result,
    [&](const list_entry_t& list) -> std::optional<string_t> {
      const auto end = list.offset + list.length;
      auto first = list.offset;
      while (first != end && !rows.IsValid(first)) {
        ++first;
      }
      if (first == end) {
        return std::nullopt;
      }
      shapes.Clear();
      shapes.Read(end - first, parallel, [&](ShapeLayers& part, size_t at) {
        if (rows.IsValid(first + at)) {
          GeometryRow{rows, first + at}.Read(part);
        }
      });
      return overlay.Unite(shapes, grid_size, writer, parallel);
    });
}

void IntersectLists(const Vector& lists, idx_t count, Vector& result,
                    const FunctionData*) {
  const auto& shapes = ListVector::GetChild(lists);
  const irs::geo::GeometryRows rows{shapes};
  const auto blobs = shapes.Values<string_t>();
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Overlay overlay{NameOf(OverlayKind::Intersection)};
  ShapeLayers left;
  ShapeLayers right;
  std::vector<idx_t> smallest_first;
  Evaluate<string_t, list_entry_t>(
    {&lists, 1}, count, result,
    [&](const list_entry_t& list) -> std::optional<string_t> {
      smallest_first.clear();
      for (auto at = list.offset; at != list.offset + list.length; ++at) {
        if (rows.IsValid(at)) {
          smallest_first.push_back(at);
        }
      }
      if (smallest_first.empty()) {
        return std::nullopt;
      }
      irs::ordering::UnstableSort(
        std::span{smallest_first}, [&](idx_t left_row, idx_t right_row) {
          const auto& own = blobs[left_row].GetValueUnsafe();
          const auto& other = blobs[right_row].GetValueUnsafe();
          return own.GetSize() != other.GetSize()
                   ? own.GetSize() < other.GetSize()
                   : own < other;
        });
      GeometryRow{rows, smallest_first.front()}.Read(writer);
      auto common = writer.Finish();
      left.Read(GeometryRow{common});
      for (const auto at : std::span{smallest_first}.subspan(1)) {
        if (left.IsEmpty()) {
          break;
        }
        const GeometryRow next{rows, at};
        right.Read(next);
        common = overlay.Compute(OverlayKind::Intersection,
                                 {GeometryRow{common}, left}, {next, right}, -1,
                                 writer);
        left.Read(GeometryRow{common});
      }
      return common;
    });
}

std::unique_ptr<FunctionData> BindUnion(BindAggregateFunctionInput& input) {
  GeoTypes::PropagateCRS(input);
  return std::make_unique<UnionData>(input.GetClientContext(), -1);
}

std::unique_ptr<FunctionData> BindGrid(BindAggregateFunctionInput& input) {
  GeoTypes::PropagateCRS(input);
  const auto grid = input.GetConstant(1);
  return std::make_unique<UnionData>(
    input.GetClientContext(), grid.IsNull() ? -1 : grid.GetValue<double>());
}

}  // namespace

ScalarFunctionSet StIntersectionFun::GetFunctions() {
  return Overloads({
    OverlayFunction<OverlayKind::Intersection>(),
    MakeGeoFunction(kAllAxes, {Geog("geog1"), Geog("geog2")},
                    LogicalType::GEOGRAPHY(), IntersectOnGlobe),
  });
}

AggregateFunction IntersectionAggregateFun::GetFunction() {
  return GeoListAggregate<IntersectLists>(kAllAxes);
}

ScalarFunctionSet StUnionFun::GetFunctions() {
  return Overloads({
    OverlayFunction<OverlayKind::Union>(),
    MakeGeoFunction(kAllAxes, {Geoms()}, LogicalType::GEOMETRY(),
                    ExecuteGeoLists<UniteLists>),
  });
}

AggregateFunctionSet UnionAggregateFun::GetFunctions() {
  AggregateFunctionSet set;
  set.AddFunction(GeoListAggregate<UniteLists>(kAllAxes, {.bind = BindUnion}));
  set.AddFunction(GeoListAggregate<UniteLists>(
    kAllAxes, {.bind = BindGrid, .others = {Number("gridsize")}}));
  return set;
}

ScalarFunction StUnaryunionFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geom(), GridSize()},
                         LogicalType::GEOMETRY(), UniteShapes);
}

ScalarFunction StWrapxFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geom(), Number("wrap"), Number("move")},
                         LogicalType::GEOMETRY(), WrapShapes);
}

ScalarFunction StDifferenceFun::GetFunction() {
  return OverlayFunction<OverlayKind::Difference>();
}

ScalarFunction StSymdifferenceFun::GetFunction() {
  return OverlayFunction<OverlayKind::SymmetricDifference>();
}

}  // namespace duckdb
