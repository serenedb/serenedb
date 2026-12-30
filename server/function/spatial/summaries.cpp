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

#include <absl/strings/str_cat.h>

#include <array>
#include <string>
#include <string_view>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Vertices;
using enum GeometryType;

std::string_view NameOf(GeometryType type) noexcept {
  switch (type) {
    case POINT:
      return "Point";
    case LINESTRING:
      return "LineString";
    case POLYGON:
      return "Polygon";
    case MULTIPOINT:
      return "MultiPoint";
    case MULTILINESTRING:
      return "MultiLineString";
    case MULTIPOLYGON:
      return "MultiPolygon";
    default:
      return "GeometryCollection";
  }
}

class Summary {
 public:
  explicit Summary(std::string_view flags) noexcept : _flags{flags} {}

  void Begin(GeometryShape shape, uint32_t parts) {
    _shape = shape;
    _ring = 0;
    switch (shape.type) {
      case POINT:
        Line(shape.type);
        break;
      case LINESTRING:
        break;
      case POLYGON:
        Line(shape.type);
        Count(parts, "ring");
        break;
      default:
        Line(shape.type);
        Count(parts, "element");
    }
    ++_depth;
  }

  void Part(const Vertices& vertices) {
    const auto count = vertices.size();
    switch (_shape.type) {
      case MULTIPOINT:
        for (idx_t at = 0; at != count; ++at) {
          Line(POINT);
        }
        break;
      case POLYGON:
        absl::StrAppend(&_text, "\n   ring ", _ring++, " has ", count,
                        " points");
        break;
      case LINESTRING:
        --_depth;
        [[fallthrough]];
      case MULTILINESTRING:
        Line(LINESTRING);
        absl::StrAppend(&_text, " with ", count, " points");
        _depth += _shape.type == LINESTRING;
        break;
      default:
        break;
    }
  }

  void End() noexcept { --_depth; }

  std::string_view Text() const noexcept { return _text; }

 private:
  void Line(GeometryType type) {
    if (!_text.empty()) {
      _text += '\n';
    }
    _text.append(2 * _depth, ' ');
    absl::StrAppend(&_text, NameOf(type), "[", HasZ(_shape.vertex) ? "Z" : "",
                    HasM(_shape.vertex) ? "M" : "", _flags, "]");
  }

  void Count(uint32_t parts, std::string_view name) {
    absl::StrAppend(&_text, " with ", parts, " ", name, parts == 1 ? "" : "s",
                    parts == 0 ? "" : ":");
  }

  std::string_view _flags;
  std::string _text;
  GeometryShape _shape{};
  uint32_t _ring = 0;
  uint32_t _depth = 0;
};

void Summarize(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& type = downCast<BoundFunctionExpression>(state.expr)
                       .GetChildren()[0]
                       ->GetReturnType();
  const auto flags =
    absl::StrCat(type.id() == LogicalTypeId::GEOGRAPHY ? "G" : "",
                 GeoType::GetCRS(type) ? "S" : "");
  Evaluate<string_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      Summary summary{flags};
      row.Read(summary);
      return StringVector::AddString(result, summary.Text());
    });
}

void MeasureMemory(DataChunk& args, ExpressionState&, Vector& result) {
  StringHeap heap;
  irs::geo::ShapeWriter writer{heap};
  Evaluate<int32_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      row.Read(writer);
      const auto size = static_cast<int32_t>(writer.View().size());
      writer.Clear();
      return size;
    });
}

void ReturnShapes(DataChunk& args, ExpressionState&, Vector& result) {
  result.Reference(args.data[0]);
}

void HaveArcs(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<bool, GeometryRow>(ArgumentsOf(args), args.size(), result,
                              [](const GeometryRow&) { return false; });
}

}  // namespace

ScalarFunctionSet StSummaryFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    return MakeGeoFunction(std::array{GeoParameter{"geom", type}},
                           LogicalType::VARCHAR, Summarize);
  });
}

ScalarFunction StMemsizeFun::GetFunction() {
  return ReadsOnly(
    GeometryAxes::None(),
    MakeGeoFunction(std::array{GeoParameter{"geom", LogicalType::GEOMETRY()}},
                    LogicalType::INTEGER, MeasureMemory));
}

ScalarFunction StHasarcFun::GetFunction() {
  return MakeGeoFunction(
    std::array{GeoParameter{"geom", LogicalType::GEOMETRY()}},
    LogicalType::BOOLEAN, HaveArcs);
}

ScalarFunction StCurvetolineFun::GetFunction() {
  return MakeGeoFunction(
    std::array{GeoParameter{"geom", LogicalType::GEOMETRY()},
               GeoParameter{"tol", LogicalType::DOUBLE, Value::DOUBLE(32)},
               GeoParameter{"toltype", LogicalType::INTEGER, Value::INTEGER(0)},
               GeoParameter{"flags", LogicalType::INTEGER, Value::INTEGER(0)}},
    LogicalType::GEOMETRY(), ReturnShapes, GeoTypes::PropagateCRS);
}

ScalarFunction StForcesfsFun::GetFunction() {
  return MakeGeoFunction(
    std::array{GeoParameter{"geom", LogicalType::GEOMETRY()},
               GeoParameter{"version", LogicalType::VARCHAR, Value{"1.1"}}},
    LogicalType::GEOMETRY(), ReturnShapes, GeoTypes::PropagateCRS);
}

}  // namespace duckdb
