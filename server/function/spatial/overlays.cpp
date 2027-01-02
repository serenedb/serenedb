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
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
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

GeoParameter GridSize() {
  return {"gridsize", LogicalType::DOUBLE, Value::DOUBLE(-1)};
}

template<OverlayKind Kind>
ScalarFunction OverlayFunction() {
  const std::array parameters{
    GeoParameter{"geom1", LogicalType::GEOMETRY()},
    GeoParameter{"geom2", LogicalType::GEOMETRY()},
    GridSize(),
  };
  auto function = MakeGeoFunction(parameters, LogicalType::GEOMETRY(),
                                  OverlayShapes<Kind>, GeoTypes::PropagateCRS);
  function.SetInitStateCallback(InitGeoState<OverlayState<Kind>>);
  return function;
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
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Overlay overlay{"ST_UnaryUnion"};
  ShapeLayers shapes;
  Evaluate<string_t, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double grid_size) {
      shapes.Clear();
      row.Read(shapes);
      if (shapes.IsEmpty()) {
        row.Read(writer);
        return writer.Finish();
      }
      return overlay.Unite(shapes, grid_size, writer);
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
  explicit Wrapper(Vector& result)
    : _writer{StringVector::GetStringHeap(result)} {}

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
      row.Read(_writer);
      return _writer.Finish();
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

  ShapeWriter _writer;
  Overlay _overlay{kName};
  ShapeLayers _shapes;
  ShapeLayers _wrapped;
  irs::geo::PlaneShape _side;
  irs::geo::PlaneResult _part;
};

void WrapShapes(DataChunk& args, ExpressionState&, Vector& result) {
  Wrapper wrapper{result};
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
  const auto entries = lists.Values<list_entry_t>();
  irs::geo::ResultColumn<string_t> out{result};
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Overlay overlay{NameOf(OverlayKind::Union)};
  ShapeLayers shapes;
  for (idx_t row = 0; row != count; ++row) {
    const auto entry = entries[row];
    const auto [offset, length] =
      entry.IsValid() ? entry.GetValue() : list_entry_t{};
    auto first = offset;
    while (first != offset + length && !rows.IsValid(first)) {
      ++first;
    }
    if (first == offset + length) {
      out.SetNull(row);
      continue;
    }
    shapes.Clear();
    shapes.Read(offset + length - first, parallel,
                [&](ShapeLayers& part, size_t at) {
                  if (rows.IsValid(first + at)) {
                    GeometryRow{rows, first + at}.Read(part);
                  }
                });
    out.Set(row, overlay.Unite(shapes, grid_size, writer, parallel));
  }
}

void IntersectLists(const Vector& lists, idx_t count, Vector& result,
                    const FunctionData*) {
  const auto& shapes = ListVector::GetChild(lists);
  const irs::geo::GeometryRows rows{shapes};
  const auto blobs = shapes.Values<string_t>();
  const auto entries = lists.Values<list_entry_t>();
  irs::geo::ResultColumn<string_t> out{result};
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Overlay overlay{NameOf(OverlayKind::Intersection)};
  ShapeLayers left;
  ShapeLayers right;
  std::vector<idx_t> smallest_first;
  for (idx_t row = 0; row != count; ++row) {
    smallest_first.clear();
    if (const auto entry = entries[row]; entry.IsValid()) {
      const auto [offset, length] = entry.GetValue();
      for (auto at = offset; at != offset + length; ++at) {
        if (rows.IsValid(at)) {
          smallest_first.push_back(at);
        }
      }
    }
    if (smallest_first.empty()) {
      out.SetNull(row);
      continue;
    }
    absl::c_sort(smallest_first, [&](idx_t left_row, idx_t right_row) {
      const auto& left = blobs[left_row].GetValueUnsafe();
      const auto& right = blobs[right_row].GetValueUnsafe();
      return left.GetSize() != right.GetSize()
               ? left.GetSize() < right.GetSize()
               : left < right;
    });
    GeometryRow{rows, smallest_first.front()}.Read(writer);
    auto common = writer.Finish();
    for (const auto at : std::span{smallest_first}.subspan(1)) {
      const GeometryRow before{common};
      const GeometryRow next{rows, at};
      left.Read(before);
      right.Read(next);
      common = overlay.Compute(OverlayKind::Intersection, {before, left},
                               {next, right}, -1, writer);
    }
    out.Set(row, common);
  }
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
  ScalarFunctionSet set;
  set.AddFunction(OverlayFunction<OverlayKind::Intersection>());
  set.AddFunction(MakeGeoFunction(
    std::array{GeoParameter{"geog1", LogicalType::GEOGRAPHY()},
               GeoParameter{"geog2", LogicalType::GEOGRAPHY()}},
    LogicalType::GEOGRAPHY(), IntersectOnGlobe, GeoTypes::PropagateCRS));
  return set;
}

AggregateFunction IntersectionAggregateFun::GetFunction() {
  return GeoListAggregate<IntersectLists>();
}

ScalarFunctionSet StUnionFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(OverlayFunction<OverlayKind::Union>());
  set.AddFunction(
    MakeGeoFunction(std::array{GeoParameter{
                      "geoms", LogicalType::LIST(LogicalType::GEOMETRY())}},
                    LogicalType::GEOMETRY(), ExecuteGeoLists<UniteLists>,
                    GeoTypes::PropagateCRS));
  return set;
}

AggregateFunctionSet UnionAggregateFun::GetFunctions() {
  AggregateFunctionSet set;
  set.AddFunction(GeoListAggregate<UniteLists>(BindUnion));
  auto on_grid = GeoListAggregate<UniteLists>(BindGrid);
  on_grid.GetSignature().AddParameter("gridsize", LogicalType::DOUBLE);
  set.AddFunction(std::move(on_grid));
  return set;
}

AggregateFunction StMemunionFun::GetFunction() {
  return GeoListAggregate<UniteLists>(BindUnion);
}

ScalarFunction StUnaryunionFun::GetFunction() {
  return MakeGeoFunction(
    std::array{GeoParameter{"geom", LogicalType::GEOMETRY()}, GridSize()},
    LogicalType::GEOMETRY(), UniteShapes, GeoTypes::PropagateCRS);
}

ScalarFunction StWrapxFun::GetFunction() {
  return MakeGeoFunction(
    std::array{GeoParameter{"geom", LogicalType::GEOMETRY()},
               GeoParameter{"wrap", LogicalType::DOUBLE},
               GeoParameter{"move", LogicalType::DOUBLE}},
    LogicalType::GEOMETRY(), WrapShapes, GeoTypes::PropagateCRS);
}

ScalarFunction StDifferenceFun::GetFunction() {
  return OverlayFunction<OverlayKind::Difference>();
}

ScalarFunction StSymdifferenceFun::GetFunction() {
  return OverlayFunction<OverlayKind::SymmetricDifference>();
}

}  // namespace duckdb
