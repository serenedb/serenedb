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

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/overlay.hpp"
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

constexpr const char* NameOf(OverlayKind kind) {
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
  return "";
}

template<OverlayKind Kind>
void OverlayShapes(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Overlay overlay{NameOf(Kind)};
  Evaluate<string_t, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right, double grid_size) {
      return overlay.Compute(Kind, left, right, grid_size, writer);
    });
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
  return MakeGeoFunction(parameters, LogicalType::GEOMETRY(),
                         OverlayShapes<Kind>, GeoTypes::PropagateCRS);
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

struct GridData final : public FunctionData {
  explicit GridData(double size) : size{size} {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<GridData>(size);
  }

  bool Equals(const FunctionData& other) const final {
    return size == downCast<GridData>(other).size;
  }

  double size;
};

void UniteLists(const Vector& lists, idx_t count, Vector& result,
                const FunctionData* data) {
  const auto grid_size = data ? downCast<GridData>(*data).size : -1;
  const irs::geo::GeometryRows rows{ListVector::GetChild(lists)};
  const auto entries = lists.Values<list_entry_t>();
  irs::geo::ResultColumn<string_t> out{result};
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Overlay overlay{NameOf(OverlayKind::Union)};
  ShapeLayers shapes;
  for (idx_t row = 0; row != count; ++row) {
    const auto entry = entries[row];
    shapes.Clear();
    bool found = false;
    if (entry.IsValid()) {
      const auto [offset, length] = entry.GetValue();
      for (auto at = offset; at != offset + length; ++at) {
        if (rows.IsValid(at)) {
          GeometryRow{rows, at}.Read(shapes);
          found = true;
        }
      }
    }
    if (found) {
      out.Set(row, overlay.Unite(shapes, grid_size, writer));
    } else {
      out.SetNull(row);
    }
  }
}

void IntersectLists(const Vector& lists, idx_t count, Vector& result,
                    const FunctionData*) {
  const irs::geo::GeometryRows rows{ListVector::GetChild(lists)};
  const auto entries = lists.Values<list_entry_t>();
  irs::geo::ResultColumn<string_t> out{result};
  auto& heap = StringVector::GetStringHeap(result);
  ShapeWriter writer{heap};
  Overlay overlay{NameOf(OverlayKind::Intersection)};
  Vector shared{LogicalType::GEOMETRY(), 1};
  for (idx_t row = 0; row != count; ++row) {
    const auto entry = entries[row];
    std::optional<string_t> common;
    if (entry.IsValid()) {
      const auto [offset, length] = entry.GetValue();
      for (auto at = offset; at != offset + length; ++at) {
        if (!rows.IsValid(at)) {
          continue;
        }
        const GeometryRow own{rows, at};
        if (!common) {
          own.Read(writer);
          common = writer.Finish();
          continue;
        }
        FlatVector::GetDataMutable<string_t>(shared)[0] = *common;
        const irs::geo::GeometryRows before{shared};
        common = overlay.Compute(OverlayKind::Intersection, {before, 0}, own,
                                 -1, writer);
      }
    }
    if (common) {
      out.Set(row, *common);
    } else {
      out.SetNull(row);
    }
  }
}

std::unique_ptr<FunctionData> BindGrid(BindAggregateFunctionInput& input) {
  GeoTypes::PropagateCRS(input);
  return std::make_unique<GridData>(
    input.GetNonNullConstant(1).GetValue<double>());
}

}  // namespace

ScalarFunction StIntersectionFun::GetFunction() {
  return OverlayFunction<OverlayKind::Intersection>();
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
  set.AddFunction(GeoListAggregate<UniteLists>());
  auto on_grid = GeoListAggregate<UniteLists>(BindGrid);
  on_grid.GetSignature().AddParameter("gridsize", LogicalType::DOUBLE);
  set.AddFunction(std::move(on_grid));
  return set;
}

AggregateFunction StMemunionFun::GetFunction() {
  return GeoListAggregate<UniteLists>();
}

ScalarFunction StUnaryunionFun::GetFunction() {
  return MakeGeoFunction(
    std::array{GeoParameter{"geom", LogicalType::GEOMETRY()}, GridSize()},
    LogicalType::GEOMETRY(), UniteShapes, GeoTypes::PropagateCRS);
}

ScalarFunction StDifferenceFun::GetFunction() {
  return OverlayFunction<OverlayKind::Difference>();
}

ScalarFunction StSymdifferenceFun::GetFunction() {
  return OverlayFunction<OverlayKind::SymmetricDifference>();
}

}  // namespace duckdb
