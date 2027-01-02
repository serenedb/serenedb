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

#include <absl/strings/match.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/buffer.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_buffer.hpp"
#include "iresearch/utils/geo/offset_line.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/options.hpp"

namespace duckdb {
namespace {

using irs::geo::Buffer;
using irs::geo::BufferSide;
using irs::geo::BufferStyle;
using irs::geo::EndCap;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::LineJoin;
using irs::geo::PartOrder;
using irs::geo::PlaneResult;
using irs::geo::PlaneShape;
using irs::geo::ShapeWriter;

template<typename T>
T NumberIn(std::string_view function, std::string_view name,
           std::string_view value) {
  T number{};
  const auto* end = value.data() + value.size();
  const auto [at, error] = fast_float::from_chars(value.data(), end, number);
  if (error != std::errc{} || at != end) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(function, ": ", name, " is a number, not \"", value, "\""));
  }
  return number;
}

BufferStyle StyleOf(std::string_view function, std::string_view options,
                    bool has_ends) {
  BufferStyle style;
  const std::vector<std::string_view> known{"quad_segs", "join", "mitre_limit",
                                            "endcap", "side"};
  const auto set = [&](std::string_view name, std::string_view value) {
    const auto is = [&](std::string_view option) {
      return absl::EqualsIgnoreCase(name, option);
    };
    if (is("quad_segs")) {
      style.quadrant_segments = NumberIn<int32_t>(function, name, value);
    } else if (is("mitre_limit") || is("miter_limit")) {
      style.mitre_limit = NumberIn<double>(function, name, value);
    } else if (is("join")) {
      style.join = OneOf<LineJoin>(function, name, value,
                                   {{"round", LineJoin::Round},
                                    {"mitre", LineJoin::Mitre},
                                    {"miter", LineJoin::Mitre, true},
                                    {"bevel", LineJoin::Bevel}});
    } else if (has_ends && is("endcap")) {
      style.cap = OneOf<EndCap>(function, name, value,
                                {{"round", EndCap::Round},
                                 {"flat", EndCap::Flat},
                                 {"butt", EndCap::Flat, true},
                                 {"square", EndCap::Square}});
    } else if (has_ends && is("side")) {
      style.side = OneOf<BufferSide>(function, name, value,
                                     {{"both", BufferSide::Both},
                                      {"left", BufferSide::Left},
                                      {"right", BufferSide::Right}});
    } else {
      return false;
    }
    return true;
  };
  constexpr size_t kOfEnds = 2;
  ForEachOption(function, options,
                std::span{known}.first(known.size() - (has_ends ? 0 : kOfEnds)),
                set);
  return style;
}

void CheckDistance(double distance, std::string_view function) {
  if (!std::isfinite(distance)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function, " takes a finite distance"));
  }
  irs::geo::CheckNumber(distance, function);
}

class PointBuffers {
 public:
  std::optional<string_t> Around(const GeometryRow& row, double distance,
                                 const BufferStyle& style, Buffer& buffer,
                                 ShapeWriter& writer) {
    if (!row.IsPoint()) {
      return std::nullopt;
    }
    const auto point = PointOf(row);
    if (point.empty) {
      return std::nullopt;
    }
    if (distance != _distance || style != _style) {
      Draw(distance, style, buffer);
    }
    const auto [x, y] = point.Place();
    if (!(std::max(std::abs(x), std::abs(y)) <= _farthest)) {
      return std::nullopt;
    }
    for (size_t at = 0; at != _offsets.size(); ++at) {
      _corners[at] = {x + _offsets[at].x, y + _offsets[at].y};
    }
    writer.Begin({GeometryType::POLYGON, VertexType::XY}, 1);
    writer.Part(irs::geo::VerticesOf(_corners));
    return writer.Finish();
  }

 private:
  void Draw(double distance, const BufferStyle& style, Buffer& buffer) {
    _distance = distance;
    _style = style;
    _farthest = -1;
    constexpr std::array<irs::geo::Point, 1> kOrigin{};
    PlaneShape origin;
    origin.Begin({GeometryType::POINT, VertexType::XY}, 1);
    origin.Part(irs::geo::VerticesOf(kOrigin));
    PlaneResult drawn;
    buffer.Compute(origin, distance, style, drawn);
    if (drawn.RingCounts().size() != 1) {
      return;
    }
    const auto& ring = drawn.Rings().Lines()[0];
    _offsets.clear();
    for (auto at = ring.first; at <= ring.Last(); ++at) {
      _offsets.push_back(drawn.Rings().At(at));
    }
    _corners.resize(_offsets.size());
    constexpr double kFineSteps = 1e12;
    const auto turn = 1.0 / std::max(style.quadrant_segments, 1);
    _farthest = std::min(kFineSteps * distance * turn * turn,
                         irs::geo::kLargestCoordinate);
  }

  BufferStyle _style;
  double _distance = 0;
  double _farthest = -1;
  std::vector<irs::geo::Point> _offsets;
  std::vector<irs::geo::Point> _corners;
};

class Buffers {
 public:
  Buffers(const ExpressionState&, Vector& result)
    : _writer{StringVector::GetStringHeap(result)} {}

  string_t Compute(const GeometryRow& row, double distance,
                   const BufferStyle& style) {
    CheckDistance(distance, kName);
    if (const auto circle =
          _points.Around(row, distance, style, _buffer, _writer)) {
      return *circle;
    }
    _shape.Read(row);
    _shape.CheckCoordinates(kName);
    _buffer.Compute(_shape, distance, style, _result);
    if (_result.IsEmpty()) {
      _writer.Empty({GeometryType::POLYGON, VertexType::XY});
    } else {
      _result.Write(_writer, PartOrder::AreasLinesPoints);
    }
    return _writer.Finish();
  }

  static constexpr std::string_view kName = "ST_Buffer";

 private:
  ShapeWriter _writer;
  PlaneShape _shape;
  Buffer _buffer;
  PlaneResult _result;
  PointBuffers _points;
};

class GlobeBuffers {
 public:
  GlobeBuffers(const ExpressionState& state, Vector& result)
    : _spheroid{GlobeData::Get(state).OfSpheroid()},
      _writer{StringVector::GetStringHeap(result)} {}

  string_t Compute(const GeometryRow& row, double distance,
                   const BufferStyle& style) {
    CheckDistance(distance, Buffers::kName);
    return _buffer.Compute(row, distance, style, _spheroid, _writer);
  }

 private:
  const irs::geo::Spheroid& _spheroid;
  ShapeWriter _writer;
  irs::geo::GlobeBuffer _buffer{Buffers::kName};
};

template<typename Own>
void BufferStyled(DataChunk& args, ExpressionState& state, Vector& result) {
  Own buffers{state, result};
  auto style_of = OncePerValue<string_t>([](const string_t& options) {
    return StyleOf(Buffers::kName, options.AsView(), /*has_ends=*/true);
  });
  Evaluate<string_t, GeometryRow, double, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double distance, const string_t& options) {
      return buffers.Compute(row, distance, style_of(options));
    });
}

template<typename Own>
void BufferSegments(DataChunk& args, ExpressionState& state, Vector& result) {
  Own buffers{state, result};
  BufferStyle style;
  Evaluate<string_t, GeometryRow, double, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double distance, int32_t segments) {
      style.quadrant_segments = segments;
      return buffers.Compute(row, distance, style);
    });
}

class LineSink {
 public:
  void Begin(GeometryShape shape, uint32_t) noexcept {
    is_line = shape.type == GeometryType::LINESTRING ||
              shape.type == GeometryType::MULTILINESTRING;
  }
  void End() noexcept {}

  void Part(const irs::geo::Vertices& vertices) {
    if (!is_line) {
      if (vertices.size() == 0 || vertices.IsEmpty(0)) {
        return;
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ST_OffsetCurve takes only lines"));
    }
    auto& line = lines.emplace_back();
    for (idx_t at = 0; at != vertices.size(); ++at) {
      const irs::geo::Point point{vertices.X(at), vertices.Y(at)};
      irs::geo::CheckNumber(point.x, "ST_OffsetCurve");
      irs::geo::CheckNumber(point.y, "ST_OffsetCurve");
      if (line.empty() || line.back() != point) {
        line.push_back(point);
      }
    }
  }

  std::vector<std::vector<irs::geo::Point>> lines;
  bool is_line = false;
};

void OffsetCurve(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr std::string_view kName = "ST_OffsetCurve";
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::OffsetLine offset;
  auto style_of = OncePerValue<string_t>([&](const string_t& options) {
    return StyleOf(kName, options.AsView(), /*has_ends=*/false);
  });
  PlaneResult curves;
  LineSink sink;
  Evaluate<string_t, GeometryRow, double, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double distance, const string_t& options) {
      CheckDistance(distance, kName);
      const auto& style = style_of(options);
      sink.lines.clear();
      row.Read(sink);
      curves.Clear(/*has_z=*/false);
      for (const auto& line : sink.lines) {
        offset.Compute(line, distance, style, curves.Lines());
      }
      if (curves.IsEmpty()) {
        const auto type = row.Shape().type;
        writer.Empty({type == GeometryType::MULTILINESTRING ||
                          type == GeometryType::GEOMETRYCOLLECTION
                        ? GeometryType::LINESTRING
                        : type,
                      VertexType::XY});
      } else {
        curves.Write(writer, PartOrder::AreasLinesPoints);
      }
      return writer.Finish();
    });
}

}  // namespace

ScalarFunction StOffsetcurveFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes,
                         {Geom("line"), Number("distance"), Text("params", "")},
                         LogicalType::GEOMETRY(), OffsetCurve);
}

ScalarFunctionSet StBufferFun::GetFunctions() {
  const auto geometry = LogicalType::GEOMETRY();
  const auto geography = LogicalType::GEOGRAPHY();
  const GeoTraits on_globe{.bind = GlobeData::Bind};
  const auto radius = Number("radius");
  return Overloads({
    MakeGeoFunction(kPlaneAxes, {Geom(), radius, Text("options", "")}, geometry,
                    BufferStyled<Buffers>),
    MakeGeoFunction(kPlaneAxes, {Geom(), radius, Integer("quadsegs")}, geometry,
                    BufferSegments<Buffers>),
    MakeGeoFunction(kPlaneAxes, {Geog(), radius, Text("options", "")},
                    geography, BufferStyled<GlobeBuffers>, on_globe),
    MakeGeoFunction(kPlaneAxes, {Geog(), radius, Integer("quadsegs")},
                    geography, BufferSegments<GlobeBuffers>, on_globe),
  });
}

}  // namespace duckdb
