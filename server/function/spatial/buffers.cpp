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

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_split.h>
#include <fast_float/fast_float.h>

#include <array>
#include <cmath>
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
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::Buffer;
using irs::geo::BufferStyle;
using irs::geo::EndCap;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::LineJoin;
using irs::geo::PartOrder;
using irs::geo::PlaneResult;
using irs::geo::PlaneShape;
using irs::geo::ShapeWriter;

struct Style {
  Style(std::string_view options, const char* function, bool has_ends = true)
    : function{function}, has_ends{has_ends} {
    for (const auto option :
         absl::StrSplit(options, absl::ByAnyChar(" \t\n"), absl::SkipEmpty())) {
      const auto at = option.find('=');
      if (at == std::string_view::npos) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(function, " takes options as name=value, not \"", option,
                  "\""));
      }
      Set(option.substr(0, at), option.substr(at + 1));
    }
  }

  void Set(std::string_view name, std::string_view value) {
    const auto is = [&](std::string_view known) {
      return absl::EqualsIgnoreCase(name, known);
    };
    if (is("quad_segs")) {
      buffer.quadrant_segments = Number<int32_t>(name, value);
    } else if (is("mitre_limit") || is("miter_limit")) {
      buffer.mitre_limit = Number<double>(name, value);
    } else if (has_ends && is("endcap")) {
      buffer.cap = CapOf(value);
    } else if (is("join")) {
      buffer.join = JoinOf(value);
    } else if (has_ends && is("side")) {
      buffer.is_single_sided = !absl::EqualsIgnoreCase(value, "both");
      on_right = absl::EqualsIgnoreCase(value, "right");
      if (buffer.is_single_sided && !on_right &&
          !absl::EqualsIgnoreCase(value, "left")) {
        Refuse(name, value, "both, left and right");
      }
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(function, " has no option \"", name, "\""),
                      ERR_HINT("Its options are quad_segs, join",
                               has_ends ? ", mitre_limit, endcap and side."
                                        : " and mitre_limit."));
    }
  }

  EndCap CapOf(std::string_view value) const {
    if (absl::EqualsIgnoreCase(value, "round")) {
      return EndCap::Round;
    }
    if (absl::EqualsIgnoreCase(value, "flat") ||
        absl::EqualsIgnoreCase(value, "butt")) {
      return EndCap::Flat;
    }
    if (!absl::EqualsIgnoreCase(value, "square")) {
      Refuse("endcap", value, "round, flat and square");
    }
    return EndCap::Square;
  }

  LineJoin JoinOf(std::string_view value) const {
    if (absl::EqualsIgnoreCase(value, "round")) {
      return LineJoin::Round;
    }
    if (absl::EqualsIgnoreCase(value, "mitre") ||
        absl::EqualsIgnoreCase(value, "miter")) {
      return LineJoin::Mitre;
    }
    if (!absl::EqualsIgnoreCase(value, "bevel")) {
      Refuse("join", value, "round, mitre and bevel");
    }
    return LineJoin::Bevel;
  }

  template<typename T>
  T Number(std::string_view name, std::string_view value) const {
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

  [[noreturn]] void Refuse(std::string_view name, std::string_view value,
                           std::string_view known) const {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function, " has no ", name, " \"", value, "\""),
                    ERR_HINT("There are ", known, "."));
  }

  const char* function;
  bool has_ends;
  BufferStyle buffer;
  bool on_right = false;
};

void CheckDistance(double distance, const char* function) {
  if (!std::isfinite(distance)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(function, " takes a finite distance"));
  }
  irs::geo::CheckNumber(distance, function);
}

class Buffers {
 public:
  Buffers(const ExpressionState&, Vector& result)
    : _writer{StringVector::GetStringHeap(result)} {}

  string_t Compute(const GeometryRow& row, double distance,
                   const Style& style) {
    CheckDistance(distance, kName);
    _shape.Read(row);
    _shape.CheckCoordinates(kName);
    const bool turns = style.on_right && _shape.HasLines();
    if (!_buffer.Compute(_shape, turns ? -distance : distance, style.buffer,
                         _result)) {
      const auto& at = _buffer.Conflict();
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(kName, " failed near (", at.x, " ", at.y, ")"));
    }
    if (_result.IsEmpty()) {
      _writer.Empty({GeometryType::POLYGON, VertexType::XY});
    } else {
      _result.Write(_writer, PartOrder::AreasLinesPoints);
    }
    return _writer.Finish();
  }

  static constexpr const char* kName = "ST_Buffer";

 private:
  ShapeWriter _writer;
  PlaneShape _shape;
  Buffer _buffer;
  PlaneResult _result;
};

class GlobeBuffers {
 public:
  GlobeBuffers(const ExpressionState& state, Vector& result)
    : _spheroid{GlobeData::Get(state).OfSpheroid()},
      _writer{StringVector::GetStringHeap(result)} {}

  string_t Compute(const GeometryRow& row, double distance,
                   const Style& style) {
    CheckDistance(distance, Buffers::kName);
    return _buffer.Compute(row, style.on_right ? -distance : distance,
                           style.buffer, _spheroid, _writer);
  }

 private:
  const irs::geo::Spheroid& _spheroid;
  ShapeWriter _writer;
  irs::geo::GlobeBuffer _buffer{Buffers::kName};
};

template<typename Own>
void BufferStyled(DataChunk& args, ExpressionState& state, Vector& result) {
  Own buffers{state, result};
  Evaluate<string_t, GeometryRow, double, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double distance, const string_t& options) {
      return buffers.Compute(row, distance,
                             Style{options.AsView(), Buffers::kName});
    });
}

template<typename Own>
void BufferSegments(DataChunk& args, ExpressionState& state, Vector& result) {
  Own buffers{state, result};
  Style style{{}, Buffers::kName};
  Evaluate<string_t, GeometryRow, double, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double distance, int32_t segments) {
      style.buffer.quadrant_segments = segments;
      return buffers.Compute(row, distance, style);
    });
}

class LineSink {
 public:
  void Begin(GeometryShape shape, uint32_t) {
    if (shape.type != GeometryType::LINESTRING &&
        shape.type != GeometryType::MULTILINESTRING &&
        shape.type != GeometryType::GEOMETRYCOLLECTION) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ST_OffsetCurve takes only lines"));
    }
  }
  void End() noexcept {}

  void Part(const irs::geo::Vertices& vertices) {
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
};

void OffsetCurve(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr const char* kName = "ST_OffsetCurve";
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::OffsetLine offset;
  PlaneResult curves;
  LineSink sink;
  Evaluate<string_t, GeometryRow, double, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, double distance, const string_t& options) {
      CheckDistance(distance, kName);
      const Style style{options.AsView(), kName, /*has_ends=*/false};
      sink.lines.clear();
      row.Read(sink);
      curves.Clear(/*has_z=*/false);
      for (const auto& line : sink.lines) {
        if (!offset.Compute(line, distance, style.buffer, curves.Lines())) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG(kName, " takes only lines with finite coordinates"));
        }
      }
      if (curves.IsEmpty()) {
        writer.Empty({GeometryType::LINESTRING, VertexType::XY});
      } else {
        curves.Write(writer, PartOrder::AreasLinesPoints);
      }
      return writer.Finish();
    });
}

}  // namespace

ScalarFunction StOffsetcurveFun::GetFunction() {
  return MakeGeoFunction(
    std::array{GeoParameter{"line", LogicalType::GEOMETRY()},
               GeoParameter{"distance", LogicalType::DOUBLE},
               GeoParameter{"params", LogicalType::VARCHAR, Value{""}}},
    LogicalType::GEOMETRY(), OffsetCurve, GeoTypes::PropagateCRS);
}

ScalarFunctionSet StBufferFun::GetFunctions() {
  ScalarFunctionSet set;
  const auto add = [&]<typename Own>(const GeoParameter& shape,
                                     bind_scalar_function_t bind) {
    const GeoParameter radius{"radius", LogicalType::DOUBLE};
    set.AddFunction(MakeGeoFunction(
      std::array{shape, radius,
                 GeoParameter{"options", LogicalType::VARCHAR, Value{""}}},
      shape.type, BufferStyled<Own>, bind));
    set.AddFunction(MakeGeoFunction(
      std::array{shape, radius, GeoParameter{"quadsegs", LogicalType::INTEGER}},
      shape.type, BufferSegments<Own>, bind));
  };
  add.operator()<Buffers>({"geom", LogicalType::GEOMETRY()},
                          GeoTypes::PropagateCRS);
  add.operator()<GlobeBuffers>({"geog", LogicalType::GEOGRAPHY()},
                               GlobeData::Bind);
  return set;
}

}  // namespace duckdb
