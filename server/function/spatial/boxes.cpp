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

#include <algorithm>
#include <array>
#include <cmath>
#include <optional>
#include <string_view>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/accessors.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/box_shape.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/aggregate/clustered.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/types/geometric.hpp"

namespace duckdb {
namespace {

using irs::geo::Box2d;
using irs::geo::Box3d;
using irs::geo::BoxOf;
using irs::geo::BoxRow;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::HasAxis;
using irs::geo::kAxes;
using irs::geo::Range;
using irs::geo::RangesOf;
using irs::geo::RangesSink;
using irs::geo::ShapeWriter;
using irs::geo::Vertex;

template<size_t Axes>
void GeometryBox(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<BoxRow<Axes>, RangesSink<Axes>>(
    ArgumentsOf(args), args.size(), result,
    [](const RangesSink<Axes>& ranges) { return BoxOf(ranges); });
}

template<bool Max, size_t Axis>
void GeometryBound(DataChunk& args, ExpressionState&, Vector& result) {
  irs::geo::BoundsOfRows(args.data[0], Axis, Max, args.size(), result);
}

template<bool Max, size_t Axis, size_t Axes>
void BoxBound(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<double, BoxRow<Axes>>(ArgumentsOf(args), args.size(), result,
                                 [](const BoxRow<Axes>& box) {
                                   return Max ? box.high[Axis] : box.low[Axis];
                                 });
}

Vertex RequirePoint(const GeometryRow& row, std::string_view function) {
  if (!row.IsPoint()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function, " takes only points"));
  }
  return PointOf(row);
}

template<size_t Axes>
void MakeBox(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr std::string_view kName =
    Axes == 2 ? "ST_MakeBox2D" : "ST_3DMakeBox";
  Evaluate<BoxRow<Axes>, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& low,
        const GeometryRow& high) -> std::optional<BoxRow<Axes>> {
      const auto from = RequirePoint(low, kName);
      const auto to = RequirePoint(high, kName);
      if (from.empty || to.empty) {
        return std::nullopt;
      }
      BoxRow<Axes> box;
      for (size_t axis = 0; axis != Axes; ++axis) {
        box.low[axis] = std::min(from.at[axis], to.at[axis]);
        box.high[axis] = std::max(from.at[axis], to.at[axis]);
      }
      return box;
    });
}

template<size_t Axes>
std::optional<BoxRow<Axes>> Expanded(BoxRow<Axes> box,
                                     const std::array<double, Axes>& by) {
  for (size_t axis = 0; axis != Axes; ++axis) {
    box.low[axis] -= by[axis];
    box.high[axis] += by[axis];
    if (box.low[axis] > box.high[axis]) {
      return std::nullopt;
    }
  }
  return box;
}

template<size_t Axes>
void ExpandBox(DataChunk& args, ExpressionState&, Vector& result) {
  using Row = BoxRow<Axes>;
  Evaluate<Row, Row, double>(ArgumentsOf(args), args.size(), result,
                             [](const Row& box, double units) {
                               std::array<double, Axes> by;
                               by.fill(units);
                               return Expanded(box, by);
                             });
}

void ExpandBox2d(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<Box2d, Box2d, double, double>(
    ArgumentsOf(args), args.size(), result,
    [](const Box2d& box, double x, double y) {
      return Expanded(box, std::array{x, y});
    });
}

void ExpandBox3d(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<Box3d, Box3d, double, double, double>(
    ArgumentsOf(args), args.size(), result,
    [](const Box3d& box, double x, double y, double z) {
      return Expanded(box, std::array{x, y, z});
    });
}

template<typename... Units>
void ExpandShape(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, Units...>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const Units&... units) {
      auto sink = RangesOf<kAxes>(row);
      const auto by = [&] -> std::array<double, kAxes> {
        if constexpr (sizeof...(Units) == 1) {
          return {units..., units..., units..., units...};
        } else {
          return {units...};
        }
      }();
      if (sink.empty) {
        row.Read(writer);
        return writer.Finish();
      }
      for (size_t axis = 0; axis != kAxes; ++axis) {
        auto& range = sink.ranges[axis];
        range.min -= by[axis];
        range.max += by[axis];
        if (HasAxis(sink.vertex, axis) && range.IsEmpty()) {
          writer.Empty({GeometryType::POLYGON, sink.vertex});
          return writer.Finish();
        }
      }
      return irs::geo::WriteRectangle(sink.ranges, sink.vertex, writer);
    });
}

void Envelope(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      const auto sink = RangesOf<2>(row);
      if (sink.empty) {
        row.Read(writer);
        return writer.Finish();
      }
      return irs::geo::WriteBox({sink.ranges[0], sink.ranges[1], {}, {}},
                                VertexType::XY, writer);
    });
}

void BoundingDiagonal(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      const auto sink = RangesOf<kAxes>(row);
      if (sink.empty) {
        writer.Empty({GeometryType::LINESTRING, sink.vertex});
        return writer.Finish();
      }
      return irs::geo::WriteDiagonal(sink.ranges, sink.vertex, writer);
    });
}

template<size_t Axes>
struct Boxes {
  RangesSink<Axes> left;
  RangesSink<Axes> right;

  template<typename Holds>
  bool OnShared(Holds&& holds) const {
    for (size_t axis = 0; axis != Axes; ++axis) {
      if (HasAxis(left.vertex, axis) && HasAxis(right.vertex, axis) &&
          !holds(left.ranges[axis], right.ranges[axis])) {
        return false;
      }
    }
    return true;
  }

  bool HasEmpty() const noexcept { return left.empty || right.empty; }

  bool Meet() const {
    return !HasEmpty() && OnShared([](const Range& own, const Range& other) {
      return !own.Misses(other);
    });
  }

  bool Covers() const {
    return right.empty ||
           (!left.empty && OnShared([](const Range& own, const Range& other) {
             return own.min <= other.min && own.max >= other.max;
           }));
  }

  bool AreSame() const {
    return HasEmpty() ? left.empty == right.empty
                      : OnShared([](const Range& own, const Range& other) {
                          return own.min == other.min && own.max == other.max;
                        });
  }
};

template<size_t Axes>
RangesSink<Axes> AsIs(RangesSink<Axes> sink) {
  return sink;
}

RangesSink<3> SolidOf(RangesSink<3> sink) {
  if (!HasAxis(sink.vertex, 2)) {
    sink.vertex = VertexType::XYZ;
    sink.ranges[2] = {0, 0};
  }
  return sink;
}

template<typename Result, size_t Axes, auto Read = AsIs<Axes>, typename Compare>
void CompareBoxes(DataChunk& args, Vector& result, Compare&& compare) {
  using Ranges = RangesSink<Axes>;
  Evaluate<Result, Ranges, Ranges>(
    ArgumentsOf(args), args.size(), result,
    [&](const Ranges& left, const Ranges& right) {
      return compare(Boxes<Axes>{Read(left), Read(right)});
    });
}

template<bool (*Holds)(const Range&, const Range&), size_t Axis>
void Lies(DataChunk& args, ExpressionState&, Vector& result) {
  CompareBoxes<bool, 2>(args, result, [](const Boxes<2>& boxes) {
    return !boxes.HasEmpty() &&
           Holds(boxes.left.ranges[Axis], boxes.right.ranges[Axis]);
  });
}

bool Before(const Range& own, const Range& other) {
  return own.max < other.min;
}
bool NotAfter(const Range& own, const Range& other) {
  return own.max <= other.max;
}
bool NotBefore(const Range& own, const Range& other) {
  return own.min >= other.min;
}
bool After(const Range& own, const Range& other) { return own.min > other.max; }

template<size_t Axes, auto Read = AsIs<Axes>>
void BoxesMeet(DataChunk& args, ExpressionState&, Vector& result) {
  CompareBoxes<bool, Axes, Read>(
    args, result, [](const Boxes<Axes>& boxes) { return boxes.Meet(); });
}

template<size_t Axes, auto Read = AsIs<Axes>>
void BoxCovers(DataChunk& args, ExpressionState&, Vector& result) {
  CompareBoxes<bool, Axes, Read>(
    args, result, [](const Boxes<Axes>& boxes) { return boxes.Covers(); });
}

template<size_t Axes, auto Read = AsIs<Axes>>
void BoxIsCovered(DataChunk& args, ExpressionState&, Vector& result) {
  CompareBoxes<bool, Axes, Read>(args, result, [](const Boxes<Axes>& boxes) {
    return Boxes<Axes>{boxes.right, boxes.left}.Covers();
  });
}

template<size_t Axes, auto Read = AsIs<Axes>>
void BoxesAreSame(DataChunk& args, ExpressionState&, Vector& result) {
  CompareBoxes<bool, Axes, Read>(
    args, result, [](const Boxes<Axes>& boxes) { return boxes.AreSame(); });
}

void BoxDistance(DataChunk& args, ExpressionState&, Vector& result) {
  CompareBoxes<double, 2>(
    args, result, [](const Boxes<2>& boxes) -> std::optional<double> {
      const auto gap = [&](size_t axis) {
        const auto& left = boxes.left.ranges[axis];
        const auto& right = boxes.right.ranges[axis];
        return std::max({0.0, right.min - left.max, left.min - right.max});
      };
      const auto dx = gap(0);
      const auto dy = gap(1);
      const auto distance = std::sqrt(dx * dx + dy * dy);
      return std::isinf(distance) ? std::nullopt : std::optional{distance};
    });
}

constexpr GeometryAxes AxesOf(size_t axes) noexcept {
  return axes == 2   ? kPlaneAxes
         : axes == 3 ? GeometryAxes::Of(VertexType::XYZ)
                     : GeometryAxes{};
}

template<size_t Axes>
struct ExtentState {
  void Add(const RangesSink<Axes>& other) noexcept {
    for (size_t axis = 0; axis != Axes; ++axis) {
      ranges[axis].Add(other.ranges[axis]);
      if (!other.empty && !HasAxis(other.vertex, axis)) {
        ranges[axis].Add(0);
      }
    }
  }

  std::array<Range, Axes> ranges;
};

template<size_t Axes>
struct Extent {
  using State = ExtentState<Axes>;

  static void Initialize(AggregateStateInput&, data_ptr_t* states,
                         idx_t count) {
    for (idx_t at = 0; at != count; ++at) {
      new (states[at]) State{};
    }
  }

  static void Update(Vector inputs[], AggregateInputData&, idx_t,
                     Vector& states, idx_t count) {
    const irs::geo::Argument<RangesSink<Axes>> rows{inputs[0]};
    const auto own = states.Values<State*>();
    for (idx_t row = 0; row != count; ++row) {
      if (rows.IsValid(row)) {
        own[row].GetValue()->Add(rows[row]);
      }
    }
  }

  static void ClusterUpdate(Vector inputs[], AggregateInputData&, idx_t,
                            const ClusteredAggr& clustered, idx_t count) {
    const irs::geo::Argument<RangesSink<Axes>> rows{inputs[0]};
    for (const auto& run : clustered.runs()) {
      auto& state = *reinterpret_cast<State*>(run.state);
      if (const auto columns =
            run.sel ? std::nullopt : rows.Rows().AllVertices(count);
          columns && run.count == count) {
        for (size_t axis = 0; axis != Axes; ++axis) {
          if (columns->axes[axis]) {
            state.ranges[axis].Add(columns->axes[axis], columns->size);
          } else if (!state.ranges[0].IsEmpty()) {
            state.ranges[axis].Add(0);
          }
        }
        continue;
      }
      for (idx_t at = 0; at != run.count; ++at) {
        const auto row = run.sel ? run.sel[at] : at;
        if (rows.IsValid(row)) {
          state.Add(rows[row]);
        }
      }
    }
  }

  static void Combine(Vector& states, Vector& combined, AggregateInputData&,
                      idx_t count) {
    const auto from = states.Values<State*>();
    auto* to = FlatVector::GetDataMutable<State*>(combined);
    for (idx_t at = 0; at != count; ++at) {
      for (size_t axis = 0; axis != Axes; ++axis) {
        to[at]->ranges[axis].Add(from[at].GetValue()->ranges[axis]);
      }
    }
  }

  static void Finalize(Vector& states, AggregateFinalizeInputData&,
                       Vector& result, idx_t count, idx_t offset) {
    const auto own = states.Values<State*>();
    irs::geo::ResultColumn<BoxRow<Axes>> out{result};
    for (idx_t at = 0; at != count; ++at) {
      RangesSink<Axes> sink;
      sink.ranges = own[at].GetValue()->ranges;
      if (const auto box = BoxOf(sink)) {
        out.Set(offset + at, *box);
      } else {
        out.SetNull(offset + at);
      }
    }
  }

  static AggregateFunction Function(const LogicalType& type) {
    AggregateFunction function{
      {},         type,          AggregateFunction::StateSize<State>,
      Initialize, Update,        Combine,
      Finalize,   ClusterUpdate, GeoTypes::PropagateCRS};
    function.GetSignature().AddParameter("geom", LogicalType::GEOMETRY());
    return ReadsOnly(AxesOf(Axes), std::move(function));
  }
};

LogicalType TypeOf(size_t axes) {
  return axes == 2 ? irs::pg::BOX2D() : irs::pg::BOX3D();
}

using More = std::vector<GeoParameter>;

ScalarFunction OfGeometry(const LogicalType& result, scalar_function_t execute,
                          const More& more = {}) {
  More parameters{{"geom", LogicalType::GEOMETRY()}};
  parameters.append_range(more);
  return MakeGeoFunction(parameters, result, execute, GeoTypes::PropagateCRS);
}

ScalarFunction OfBox(size_t axes, const LogicalType& result,
                     scalar_function_t execute, const More& more = {}) {
  More parameters{{"box", TypeOf(axes)}};
  parameters.append_range(more);
  return MakeGeoFunction(parameters, result, execute);
}

template<bool Max, size_t Axis>
ScalarFunctionSet Bounds() {
  ScalarFunctionSet set;
  set.AddFunction(ReadsOnly(
    GeometryAxes::Of(Axis),
    NeverFailing(OfGeometry(LogicalType::DOUBLE, GeometryBound<Max, Axis>))));
  if constexpr (Axis < 2) {
    set.AddFunction(OfBox(2, LogicalType::DOUBLE, BoxBound<Max, Axis, 2>));
  }
  if constexpr (Axis < 3) {
    set.AddFunction(OfBox(3, LogicalType::DOUBLE, BoxBound<Max, Axis, 3>));
  }
  return set;
}

ScalarFunction OfTwo(const LogicalType& result, scalar_function_t execute) {
  return MakeGeoFunction(
    std::array<GeoParameter, 2>{
      {{"geom1", LogicalType::GEOMETRY()}, {"geom2", LogicalType::GEOMETRY()}}},
    result, execute, GeoTypes::PropagateCRS);
}

ScalarFunctionSet Operator(scalar_function_t execute) {
  return AsOperator(ScalarFunctionSet{
    ReadsOnly(kPlaneAxes, NeverFailing(OfTwo(LogicalType::BOOLEAN, execute)))});
}

template<BoxRule Rule>
ScalarFunctionSet PruningOperator(size_t axes, scalar_function_t execute) {
  auto function = NeverFailing(OfTwo(LogicalType::BOOLEAN, execute));
  function.SetFilterPruneCallback(PruneByBoxOperator<Rule>);
  return AsOperator(
    ScalarFunctionSet{ReadsOnly(AxesOf(axes), std::move(function))});
}

template<typename Row, typename Other, typename BoxOfOther>
void CombineBoxes(DataChunk& args, Vector& result, BoxOfOther&& box_of) {
  const irs::geo::Argument<Row> boxes{args.data[0]};
  const irs::geo::Argument<Other> others{args.data[1]};
  const bool constant = irs::geo::AreConstant(ArgumentsOf(args));
  result.SetVectorType(constant ? VectorType::CONSTANT_VECTOR
                                : VectorType::FLAT_VECTOR);
  irs::geo::ResultColumn<Row> out{result};
  for (idx_t row = 0; row != (constant ? 1 : args.size()); ++row) {
    auto box = boxes.IsValid(row) ? std::optional{boxes[row]} : std::nullopt;
    const std::optional<Row> other =
      others.IsValid(row) ? box_of(others[row]) : std::nullopt;
    if (box && other) {
      for (size_t axis = 0; axis != box->low.size(); ++axis) {
        box->low[axis] = std::min(box->low[axis], other->low[axis]);
        box->high[axis] = std::max(box->high[axis], other->high[axis]);
      }
    } else if (other) {
      box = other;
    }
    if (box) {
      out.Set(row, *box);
    } else {
      out.SetNull(row);
    }
  }
  FlatVector::SetSize(result, args.size());
}

template<size_t Axes>
void AddShapeToBox(DataChunk& args, ExpressionState&, Vector& result) {
  CombineBoxes<BoxRow<Axes>, RangesSink<Axes>>(
    args, result, [](const RangesSink<Axes>& ranges) { return BoxOf(ranges); });
}

void AddBoxToBox(DataChunk& args, ExpressionState&, Vector& result) {
  CombineBoxes<Box3d, Box3d>(
    args, result, [](const Box3d& box) { return std::optional{box}; });
}

ScalarFunction Combining(const LogicalType& box, const LogicalType& other,
                         scalar_function_t execute) {
  auto function = MakeGeoFunction(
    std::array{GeoParameter{"box", box}, GeoParameter{"other", other}}, box,
    execute);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

}  // namespace

ScalarFunction Box2dFun::GetFunction() {
  return ReadsOnly(AxesOf(2), OfGeometry(irs::pg::BOX2D(), GeometryBox<2>));
}

ScalarFunction Box3dFun::GetFunction() {
  return ReadsOnly(AxesOf(3), OfGeometry(irs::pg::BOX3D(), GeometryBox<3>));
}

ScalarFunctionSet StXminFun::GetFunctions() { return Bounds<false, 0>(); }

ScalarFunctionSet StXmaxFun::GetFunctions() { return Bounds<true, 0>(); }

ScalarFunctionSet StYminFun::GetFunctions() { return Bounds<false, 1>(); }

ScalarFunctionSet StYmaxFun::GetFunctions() { return Bounds<true, 1>(); }

ScalarFunctionSet StZminFun::GetFunctions() { return Bounds<false, 2>(); }

ScalarFunctionSet StZmaxFun::GetFunctions() { return Bounds<true, 2>(); }

ScalarFunctionSet StMminFun::GetFunctions() { return Bounds<false, 3>(); }

ScalarFunctionSet StMmaxFun::GetFunctions() { return Bounds<true, 3>(); }

ScalarFunction StMakebox2dFun::GetFunction() {
  return OfTwo(irs::pg::BOX2D(), MakeBox<2>);
}

ScalarFunction St3dmakeboxFun::GetFunction() {
  return OfTwo(irs::pg::BOX3D(), MakeBox<3>);
}

ScalarFunctionSet StExpandFun::GetFunctions() {
  const auto geometry = LogicalType::GEOMETRY();
  const GeoParameter units{"units_to_expand", LogicalType::DOUBLE};
  const GeoParameter dx{"dx", LogicalType::DOUBLE};
  const GeoParameter dy{"dy", LogicalType::DOUBLE};
  const GeoParameter dz{"dz", LogicalType::DOUBLE, Value::DOUBLE(0)};
  const GeoParameter dm{"dm", LogicalType::DOUBLE, Value::DOUBLE(0)};
  ScalarFunctionSet set;
  set.AddFunction(OfGeometry(geometry, ExpandShape<double>, {units}));
  set.AddFunction(OfGeometry(
    geometry, ExpandShape<double, double, double, double>, {dx, dy, dz, dm}));
  set.AddFunction(OfBox(2, irs::pg::BOX2D(), ExpandBox<2>, {units}));
  set.AddFunction(OfBox(2, irs::pg::BOX2D(), ExpandBox2d, {dx, dy}));
  set.AddFunction(OfBox(3, irs::pg::BOX3D(), ExpandBox<3>, {units}));
  set.AddFunction(OfBox(3, irs::pg::BOX3D(), ExpandBox3d, {dx, dy, dz}));
  return set;
}

ScalarFunctionSet StCombinebboxFun::GetFunctions() {
  const auto geometry = LogicalType::GEOMETRY();
  ScalarFunctionSet set;
  set.AddFunction(Combining(irs::pg::BOX2D(), geometry, AddShapeToBox<2>));
  set.AddFunction(Combining(irs::pg::BOX3D(), geometry, AddShapeToBox<3>));
  set.AddFunction(Combining(irs::pg::BOX3D(), irs::pg::BOX3D(), AddBoxToBox));
  return set;
}

ScalarFunction StEnvelopeFun::GetFunction() {
  return ReadsOnly(kPlaneAxes, OfGeometry(LogicalType::GEOMETRY(), Envelope));
}

ScalarFunction StBoundingdiagonalFun::GetFunction() {
  return OfGeometry(LogicalType::GEOMETRY(), BoundingDiagonal,
                    {{"fits", LogicalType::BOOLEAN, Value::BOOLEAN(false)}});
}

AggregateFunction StExtentFun::GetFunction() {
  return Extent<2>::Function(irs::pg::BOX2D());
}

AggregateFunction St3dextentFun::GetFunction() {
  return Extent<3>::Function(irs::pg::BOX3D());
}

ScalarFunctionSet GeoLeftFun::GetFunctions() {
  return Operator(Lies<Before, 0>);
}

ScalarFunctionSet GeoNotRightFun::GetFunctions() {
  return Operator(Lies<NotAfter, 0>);
}

ScalarFunctionSet GeoNotLeftFun::GetFunctions() {
  return Operator(Lies<NotBefore, 0>);
}

ScalarFunctionSet GeoRightFun::GetFunctions() {
  return Operator(Lies<After, 0>);
}

ScalarFunctionSet GeoBelowFun::GetFunctions() {
  return Operator(Lies<Before, 1>);
}

ScalarFunctionSet GeoNotAboveFun::GetFunctions() {
  return Operator(Lies<NotAfter, 1>);
}

ScalarFunctionSet GeoNotBelowFun::GetFunctions() {
  return Operator(Lies<NotBefore, 1>);
}

ScalarFunctionSet GeoAboveFun::GetFunctions() {
  return Operator(Lies<After, 1>);
}

ScalarFunctionSet GeoBoxCoversFun::GetFunctions() {
  return PruningOperator<BoxRule::FirstCovers>(2, BoxCovers<2>);
}

ScalarFunctionSet GeoBoxCoveredFun::GetFunctions() {
  return PruningOperator<BoxRule::SecondCovers>(2, BoxIsCovered<2>);
}

ScalarFunctionSet GeoBoxSameFun::GetFunctions() {
  return PruningOperator<BoxRule::Same>(2, BoxesAreSame<2>);
}

ScalarFunctionSet GeoBoxDistanceFun::GetFunctions() {
  return AsOperator(ScalarFunctionSet{ReadsOnly(
    kPlaneAxes, NeverFailing(OfTwo(LogicalType::DOUBLE, BoxDistance)))});
}

ScalarFunctionSet GeoBoxesMeetNdFun::GetFunctions() {
  return PruningOperator<BoxRule::Meet>(kAxes, BoxesMeet<kAxes>);
}

ScalarFunctionSet GeoBoxCoversNdFun::GetFunctions() {
  return PruningOperator<BoxRule::FirstCovers>(kAxes, BoxCovers<kAxes>);
}

ScalarFunctionSet GeoBoxCoveredNdFun::GetFunctions() {
  return PruningOperator<BoxRule::SecondCovers>(kAxes, BoxIsCovered<kAxes>);
}

ScalarFunctionSet GeoBoxSameNdFun::GetFunctions() {
  return PruningOperator<BoxRule::Same>(kAxes, BoxesAreSame<kAxes>);
}

ScalarFunctionSet GeoSolidsMeetFun::GetFunctions() {
  return PruningOperator<BoxRule::Meet>(3, BoxesMeet<3, SolidOf>);
}

ScalarFunctionSet GeoSolidCoversFun::GetFunctions() {
  return PruningOperator<BoxRule::FirstCovers>(3, BoxCovers<3, SolidOf>);
}

ScalarFunctionSet GeoSolidCoveredFun::GetFunctions() {
  return PruningOperator<BoxRule::SecondCovers>(3, BoxIsCovered<3, SolidOf>);
}

ScalarFunctionSet GeoSolidSameFun::GetFunctions() {
  return PruningOperator<BoxRule::Same>(3, BoxesAreSame<3, SolidOf>);
}

}  // namespace duckdb
