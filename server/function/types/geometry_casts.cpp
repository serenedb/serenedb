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

#include "server/function/types/geometry_casts.hpp"

#include <absl/strings/str_cat.h>

#include <optional>
#include <string_view>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/box_shape.hpp"
#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/shape_text.hpp"
#include "iresearch/utils/geo/spheroid.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/function/types/cast.hpp"
#include "server/function/types/geometric.hpp"

namespace irs::pg {
namespace {

using duckdb::CastParameters;
using duckdb::GeometryType;
using duckdb::idx_t;
using duckdb::string_t;
using duckdb::Vector;
using irs::geo::BoxRow;
using irs::geo::Columns;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Range;
using irs::geo::ShapeWriter;
using irs::geo::Vertices;

template<size_t Axes>
bool GeometryToBox(Vector& source, Vector& result, idx_t count,
                   CastParameters&) {
  Evaluate<BoxRow<Axes>, GeometryRow>(
    {&source, 1}, count, result, [](const GeometryRow& row) {
      return irs::geo::BoxOf(irs::geo::RangesOf<Axes>(row));
    });
  return true;
}

bool GeometryToNativeBox(Vector& source, Vector& result, idx_t count,
                         CastParameters&) {
  using Box = BoxRow<2>;
  Evaluate<Box, GeometryRow>(
    {&source, 1}, count, result,
    [](const GeometryRow& row) -> std::optional<Box> {
      const auto box = irs::geo::BoxOf(irs::geo::RangesOf<2>(row));
      return box ? std::optional{Box{.low = box->high, .high = box->low}}
                 : std::nullopt;
    });
  return true;
}

bool Box2dToGeometry(Vector& source, Vector& result, idx_t count,
                     CastParameters&) {
  ShapeWriter writer{duckdb::StringVector::GetStringHeap(result)};
  Evaluate<string_t, BoxRow<2>>(
    {&source, 1}, count, result, [&](const BoxRow<2>& box) {
      return irs::geo::WriteBox({Range{box.low[0], box.high[0]},
                                 Range{box.low[1], box.high[1]},
                                 {},
                                 {}},
                                duckdb::VertexType::XY, writer);
    });
  return true;
}

bool Box3dToGeometry(Vector& source, Vector& result, idx_t count,
                     CastParameters& parameters) {
  bool converted = true;
  ShapeWriter writer{duckdb::StringVector::GetStringHeap(result)};
  Evaluate<string_t, BoxRow<3>>(
    {&source, 1}, count, result,
    [&](const BoxRow<3>& box) -> std::optional<string_t> {
      if (box.low[0] != box.high[0] && box.low[1] != box.high[1] &&
          box.low[2] != box.high[2]) {
        duckdb::HandleCastError::AssignError(
          "A box3d with a volume has no geometry: cast it to box2d first",
          parameters, ERRCODE_INVALID_PARAMETER_VALUE);
        converted = false;
        return std::nullopt;
      }
      return irs::geo::WriteBox({Range{box.low[0], box.high[0]},
                                 Range{box.low[1], box.high[1]},
                                 Range{box.low[2], box.high[2]},
                                 {}},
                                duckdb::VertexType::XYZ, writer);
    });
  return converted;
}

class ShapeSource {
 public:
  ShapeSource(GeometryType wanted, const duckdb::LogicalType& target,
              CastParameters& parameters)
    : _parameters{parameters}, _target{target}, _wanted{wanted} {}

  std::optional<Vertices> Read(const GeometryRow& row) {
    const auto type = row.Shape().type;
    if (type != _wanted) {
      duckdb::HandleCastError::AssignError(
        absl::StrCat("Cannot cast a ", irs::geo::NameOf(type), " to ",
                     _target.ToString()),
        _parameters, ERRCODE_INVALID_PARAMETER_VALUE);
      _converted = false;
      return std::nullopt;
    }
    _tree.Read(row);
    const auto runs = _tree.RunsOf(_tree.Root());
    if (runs.empty() || _tree.IsEmpty(_tree.Root())) {
      return std::nullopt;
    }
    return runs[0];
  }

  bool Converted() const noexcept { return _converted; }

 private:
  irs::geo::GeometryTree _tree;
  CastParameters& _parameters;
  const duckdb::LogicalType& _target;
  GeometryType _wanted;
  bool _converted = true;
};

bool GeometryToPoint(Vector& source, Vector& result, idx_t count,
                     CastParameters& parameters) {
  ShapeSource shapes{GeometryType::POINT, result.GetType(), parameters};
  using Point = BoxRow<1>;
  Evaluate<Point, GeometryRow>(
    {&source, 1}, count, result,
    [&](const GeometryRow& row) -> std::optional<Point> {
      const auto vertices = shapes.Read(row);
      if (!vertices) {
        return std::nullopt;
      }
      return Point{.low = {vertices->X(0)}, .high = {vertices->Y(0)}};
    });
  return shapes.Converted();
}

template<GeometryType Type>
bool GeometryToPoints(Vector& source, Vector& result, idx_t count,
                      CastParameters& parameters) {
  constexpr bool kIsPath = Type == GeometryType::LINESTRING;
  ShapeSource shapes{Type, result.GetType(), parameters};
  const irs::geo::GeometryRows rows{source};
  auto& fields = duckdb::StructVector::GetEntries(result);
  auto& points = fields[kIsPath ? 1 : 0];
  auto* lists =
    duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(points);
  idx_t total = 0;
  for (idx_t row = 0; row != count; ++row) {
    const auto vertices =
      rows.IsValid(row) ? shapes.Read({rows, row}) : std::nullopt;
    if (!vertices) {
      duckdb::FlatVector::SetNull(result, row, true);
      lists[row] = {total, 0};
      continue;
    }
    const auto size = vertices->size();
    duckdb::ListVector::Reserve(points, total + size);
    auto& axes = duckdb::StructVector::GetEntries(
      duckdb::ListVector::GetChildMutable(points));
    for (size_t axis = 0; axis != 2; ++axis) {
      auto* values =
        duckdb::FlatVector::GetDataMutable<double>(axes[axis]) + total;
      for (idx_t at = 0; at != size; ++at) {
        values[at] = vertices->At(axis, at);
      }
    }
    lists[row] = {total, size};
    total += size;
    duckdb::ListVector::SetListSize(points, total);
    if (kIsPath) {
      duckdb::FlatVector::GetDataMutable<bool>(fields[0])[row] = false;
    }
  }
  duckdb::FlatVector::SetSize(result, count);
  return shapes.Converted();
}

bool PointToGeometry(Vector& source, Vector& result, idx_t count,
                     CastParameters&) {
  ShapeWriter writer{duckdb::StringVector::GetStringHeap(result)};
  Evaluate<string_t, BoxRow<1>>(
    {&source, 1}, count, result, [&](const BoxRow<1>& point) {
      return writer.Point({point.low[0], point.high[0]});
    });
  return true;
}

template<GeometryType Type>
bool PointsToGeometry(Vector& source, Vector& result, idx_t count,
                      CastParameters&) {
  constexpr bool kIsPath = Type == GeometryType::LINESTRING;
  duckdb::RecursiveUnifiedVectorFormat format;
  Vector::RecursiveToUnifiedFormat(source, format);
  const auto& points = format.children[kIsPath ? 1 : 0];
  const auto& vertex = points.children[0];
  const auto* lists =
    duckdb::UnifiedVectorFormat::GetData<duckdb::list_entry_t>(points.unified);
  const auto value_at = [&](size_t axis, idx_t at) {
    const auto& values = vertex.children[axis].unified;
    return duckdb::UnifiedVectorFormat::GetData<double>(
      values)[values.sel->get_index(vertex.unified.sel->get_index(at))];
  };
  ShapeWriter writer{duckdb::StringVector::GetStringHeap(result)};
  Columns line;
  auto* out = duckdb::FlatVector::GetDataMutable<string_t>(result);
  for (idx_t row = 0; row != count; ++row) {
    const auto own = format.unified.sel->get_index(row);
    if (!format.unified.validity.RowIsValid(own)) {
      duckdb::FlatVector::SetNull(result, row, true);
      continue;
    }
    const auto list = lists[points.unified.sel->get_index(own)];
    line.Clear();
    for (auto at = list.offset; at != list.offset + list.length; ++at) {
      line.Add({value_at(0, at), value_at(1, at), 0, 0});
    }
    if (!kIsPath && list.length != 0) {
      const auto view = line.View();
      const auto first = Columns::At(view, 0);
      if (first != Columns::At(view, view.size() - 1)) {
        line.Add(first);
      }
    }
    writer.Begin({Type, duckdb::VertexType::XY}, 1);
    writer.Part(line.View());
    writer.End();
    out[row] = writer.Finish();
  }
  duckdb::FlatVector::SetSize(result, count);
  return true;
}

bool TextToSpheroid(Vector& source, Vector& result, idx_t count,
                    CastParameters& parameters) {
  bool converted = true;
  duckdb::UnaryExecutor::Execute<string_t, string_t>(
    source, result, count, [&](string_t text) -> std::optional<string_t> {
      if (irs::geo::Spheroid::Read(text.AsView())) {
        return text;
      }
      InputError(InvalidSpheroid(text.AsView()), parameters);
      converted = false;
      return std::nullopt;
    });
  duckdb::StringVector::AddHeapReference(result, source);
  return converted;
}

}  // namespace

SqlErrorData InvalidSpheroid(std::string_view text) {
  return SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
    ERR_MSG(
      "Invalid spheroid \"", text,
      "\": expected SPHEROID[\"name\",equatorial radius,inverse flattening]"));
}

void RegisterGeometryCasts(duckdb::CastFunctionSet& casts) {
  constexpr int64_t kImplicit = 10;
  const auto geometry = duckdb::LogicalType::GEOMETRY();
  casts.RegisterCastFunction(geometry, BOX2D(), GeometryToBox<2>, kImplicit);
  casts.RegisterCastFunction(geometry, BOX3D(), GeometryToBox<3>, kImplicit);
  casts.RegisterCastFunction(BOX2D(), geometry, Box2dToGeometry, kImplicit);
  casts.RegisterCastFunction(BOX3D(), geometry, Box3dToGeometry, kImplicit);
  casts.RegisterCastFunction(geometry, BOX(), GeometryToNativeBox);
  casts.RegisterCastFunction(geometry, POINT(), GeometryToPoint);
  casts.RegisterCastFunction(geometry, PATH(),
                             GeometryToPoints<GeometryType::LINESTRING>);
  casts.RegisterCastFunction(geometry, POLYGON(),
                             GeometryToPoints<GeometryType::POLYGON>);
  casts.RegisterCastFunction(POINT(), geometry, PointToGeometry);
  casts.RegisterCastFunction(PATH(), geometry,
                             PointsToGeometry<GeometryType::LINESTRING>);
  casts.RegisterCastFunction(POLYGON(), geometry,
                             PointsToGeometry<GeometryType::POLYGON>);
  RegisterTextInput(casts, SPHEROID(), TextToSpheroid, InitInput);
}

}  // namespace irs::pg
