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

#include <cmath>
#include <numbers>
#include <optional>
#include <string_view>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::kRadian;
using irs::geo::ShapeWriter;
using irs::geo::Turn;
using irs::geo::Vertex;
using std::numbers::pi;

[[noreturn]] IRS_NO_INLINE void ThrowNoPoint(std::string_view function) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG(function, " takes only points"));
}

Vertex RequirePoint(const GeometryRow& row, std::string_view function) {
  if (!row.IsPoint()) {
    ThrowNoPoint(function);
  }
  return PointOf(row);
}

double Bearing(double radians) noexcept {
  return radians < 0 ? radians + 2 * pi : radians;
}

struct Heading {
  double x;
  double y;
};

std::optional<double> AzimuthOf(const Heading& heading) noexcept {
  return heading.x == 0 && heading.y == 0
           ? std::nullopt
           : std::optional{Bearing(std::atan2(heading.x, heading.y))};
}

template<typename Azimuth>
void Azimuths(DataChunk& args, Vector& result, Azimuth&& azimuth) {
  constexpr std::string_view kName = "ST_Azimuth";
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left,
        const GeometryRow& right) -> std::optional<double> {
      const auto from = RequirePoint(left, kName);
      const auto to = RequirePoint(right, kName);
      const Heading heading{to.at[0] - from.at[0], to.at[1] - from.at[1]};
      return from.empty || to.empty || (heading.x == 0 && heading.y == 0)
               ? std::nullopt
               : std::optional<double>{azimuth(from, to, heading)};
    });
}

void PlaneAzimuth(DataChunk& args, ExpressionState&, Vector& result) {
  Azimuths(args, result,
           [](const Vertex&, const Vertex&, const Heading& heading) {
             return *AzimuthOf(heading);
           });
}

void GlobeAzimuth(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& spheroid = GlobeData::Get(state).OfSpheroid();
  Azimuths(
    args, result, [&](const Vertex& from, const Vertex& to, const Heading&) {
      const auto geodesic =
        spheroid.Connect(spheroid.At(from.at[0], from.at[1]),
                         spheroid.At(to.at[0], to.at[1]), /*with_area=*/false);
      return Bearing(geodesic.start.Degrees() * kRadian);
    });
}

std::optional<double> AngleBetween(const Heading& from, const Heading& to) {
  const auto start = AzimuthOf(from);
  const auto end = AzimuthOf(to);
  return start && end ? std::optional{Bearing(*end - *start)} : std::nullopt;
}

Heading HeadingOf(const Vertex& from, const Vertex& to) noexcept {
  return {to.at[0] - from.at[0], to.at[1] - from.at[1]};
}

constexpr std::string_view kAngle = "ST_Angle";

std::optional<double> AngleOf(const Vertex& from, const Vertex& to,
                              const Vertex& other_from,
                              const Vertex& other_to) {
  return from.empty || to.empty || other_from.empty || other_to.empty
           ? std::nullopt
           : AngleBetween(HeadingOf(from, to), HeadingOf(other_from, other_to));
}

void AngleOfThree(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<double, GeometryRow, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [](const GeometryRow& first, const GeometryRow& corner,
       const GeometryRow& last) {
      const auto at = RequirePoint(corner, kAngle);
      return AngleOf(at, RequirePoint(first, kAngle), at,
                     RequirePoint(last, kAngle));
    });
}

void AngleOfFour(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<double, GeometryRow, GeometryRow, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [](const GeometryRow& from, const GeometryRow& to,
       const GeometryRow& other_from, const GeometryRow& other_to) {
      return AngleOf(RequirePoint(from, kAngle), RequirePoint(to, kAngle),
                     RequirePoint(other_from, kAngle),
                     RequirePoint(other_to, kAngle));
    });
}

struct EndsSink {
  void Begin(GeometryShape shape, uint32_t) noexcept {
    is_line = shape.type == GeometryType::LINESTRING;
  }

  void Part(const irs::geo::Vertices& vertices) noexcept {
    const auto count = vertices.size();
    if (!is_line || count == 0) {
      return;
    }
    heading = {vertices.X(count - 1) - vertices.X(0),
               vertices.Y(count - 1) - vertices.Y(0)};
  }

  void End() noexcept {}

  Heading heading{0, 0};
  bool is_line = false;
};

void AngleOfLines(DataChunk& args, ExpressionState&, Vector& result) {
  const auto heading_of = [](const GeometryRow& row) {
    EndsSink sink;
    row.Read(sink);
    if (!sink.is_line) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(kAngle, " takes points or two lines"));
    }
    return sink.heading;
  };
  Evaluate<double, GeometryRow, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right) {
      return AngleBetween(heading_of(left), heading_of(right));
    });
}

string_t Write(ShapeWriter& writer, const Vertex& vertex) {
  const auto* at = const_data_ptr_cast(vertex.at.data());
  constexpr auto kWidth = sizeof(double);
  writer.Begin({GeometryType::POINT, vertex.axes}, 1);
  writer.Part({{at, at + kWidth, at + 2 * kWidth, at + 3 * kWidth},
               sizeof(vertex.at),
               1});
  return writer.Finish();
}

constexpr std::string_view kProject = "ST_Project";

void ProjectOnPlane(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, double, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double distance,
        double azimuth) -> std::optional<string_t> {
      auto vertex = RequirePoint(row, kProject);
      if (vertex.empty) {
        return std::nullopt;
      }
      vertex.at[0] += distance * std::sin(azimuth);
      vertex.at[1] += distance * std::cos(azimuth);
      return Write(writer, vertex);
    });
}

void ExtendOnPlane(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right,
        double distance) -> std::optional<string_t> {
      const auto from = RequirePoint(left, kProject);
      auto to = RequirePoint(right, kProject);
      if (from.empty || to.empty) {
        return std::nullopt;
      }
      to.axes = from.axes;
      const auto [dx, dy] = HeadingOf(from, to);
      if (const auto length = std::sqrt(dx * dx + dy * dy); length > 0) {
        for (size_t axis = 0; axis != irs::geo::kAxes; ++axis) {
          to.at[axis] += (to.at[axis] - from.at[axis]) * (distance / length);
        }
      }
      return Write(writer, to);
    });
}

string_t ProjectOnGlobe(ShapeWriter& writer, const irs::geo::Globe& globe,
                        Vertex vertex, double distance, Turn azimuth) {
  const auto farthest = globe.OfSphere().Radius() * pi;
  if (std::abs(distance) > farthest) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Distance must not be greater than ", farthest));
  }
  const auto& spheroid = globe.OfSpheroid();
  const auto stop =
    irs::geo::GeodesicLine{spheroid, spheroid.At(vertex.at[0], vertex.at[1]),
                           azimuth}
      .At(distance);
  vertex.at[0] = stop.longitude;
  vertex.at[1] = stop.latitude;
  return Write(writer, vertex);
}

void ProjectFromPoint(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& globe = GlobeData::Get(state);
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, double, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double distance,
        double azimuth) -> std::optional<string_t> {
      const auto vertex = RequirePoint(row, kProject);
      if (vertex.empty) {
        return std::nullopt;
      }
      return ProjectOnGlobe(
        writer, globe, vertex, distance,
        Turn::OfDegrees(std::remainder(azimuth / kRadian, 360)));
    });
}

void ExtendOnGlobe(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& globe = GlobeData::Get(state);
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, GeometryRow, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& left, const GeometryRow& right,
        double distance) -> std::optional<string_t> {
      const auto from = RequirePoint(left, kProject);
      const auto to = RequirePoint(right, kProject);
      if (from.empty || to.empty) {
        return std::nullopt;
      }
      const auto [dx, dy] = HeadingOf(from, to);
      if (dx == 0 && dy == 0) {
        return Write(writer, to);
      }
      const auto& spheroid = globe.OfSpheroid();
      const auto geodesic = spheroid.Connect(
        spheroid.At(from.at[0], from.at[1]), spheroid.At(to.at[0], to.at[1]),
        /*with_area=*/false);
      return ProjectOnGlobe(writer, globe, to, distance, geodesic.end);
    });
}

}  // namespace

ScalarFunctionSet StAzimuthFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(ReadsOnly(
    kPlaneAxes,
    MakeGeoFunction(
      std::array<GeoParameter, 2>{{{"origin", LogicalType::GEOMETRY()},
                                   {"target", LogicalType::GEOMETRY()}}},
      LogicalType::DOUBLE, PlaneAzimuth, GeoTypes::PropagateCRS)));
  set.AddFunction(ReadsOnly(
    kPlaneAxes,
    MakeGeoFunction(
      std::array<GeoParameter, 2>{{{"origin", LogicalType::GEOGRAPHY()},
                                   {"target", LogicalType::GEOGRAPHY()}}},
      LogicalType::DOUBLE, GlobeAzimuth, GlobeData::Bind)));
  return set;
}

ScalarFunctionSet StAngleFun::GetFunctions() {
  const auto geometry = LogicalType::GEOMETRY();
  ScalarFunctionSet set;
  set.AddFunction(MakeGeoFunction(
    std::array<GeoParameter, 2>{{{"line1", geometry}, {"line2", geometry}}},
    LogicalType::DOUBLE, AngleOfLines, GeoTypes::PropagateCRS));
  set.AddFunction(MakeGeoFunction(
    std::array<GeoParameter, 3>{
      {{"point1", geometry}, {"point2", geometry}, {"point3", geometry}}},
    LogicalType::DOUBLE, AngleOfThree, GeoTypes::PropagateCRS));
  set.AddFunction(
    MakeGeoFunction(std::array<GeoParameter, 4>{{{"point1", geometry},
                                                 {"point2", geometry},
                                                 {"point3", geometry},
                                                 {"point4", geometry}}},
                    LogicalType::DOUBLE, AngleOfFour, GeoTypes::PropagateCRS));
  return set;
}

ScalarFunctionSet StProjectFun::GetFunctions() {
  ScalarFunctionSet set;
  for (const auto& type : {LogicalType::GEOMETRY(), LogicalType::GEOGRAPHY()}) {
    const bool on_globe = type.id() == LogicalTypeId::GEOGRAPHY;
    const auto bind = on_globe ? GlobeData::Bind
                               : bind_scalar_function_t{GeoTypes::PropagateCRS};
    set.AddFunction(MakeGeoFunction(
      std::array<GeoParameter, 3>{{{"origin", type},
                                   {"distance", LogicalType::DOUBLE},
                                   {"azimuth", LogicalType::DOUBLE}}},
      type, on_globe ? ProjectFromPoint : ProjectOnPlane, bind));
    set.AddFunction(MakeGeoFunction(
      std::array<GeoParameter, 3>{
        {{"from", type}, {"to", type}, {"distance", LogicalType::DOUBLE}}},
      type, on_globe ? ExtendOnGlobe : ExtendOnPlane, bind));
  }
  return set;
}

}  // namespace duckdb
