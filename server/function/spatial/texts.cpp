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
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include <array>
#include <cmath>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/shape_text.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/degrees.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::Columns;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryTree;
using irs::geo::GrowingText;
using irs::geo::ShapeWriter;
using irs::geo::Vertices;
using irs::geo::WktForm;
using enum GeometryType;

constexpr int32_t kDecimals = 15;

template<WktForm Form>
void AsText(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  const auto srid =
    Form == WktForm::Extended ? GeoType::GetSrid(args.data[0].GetType()) : 0;
  const auto prefix = srid == 0 ? "" : absl::StrCat("SRID=", srid, ";");
  GrowingText text;
  Evaluate<string_t, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t decimals) {
      text.Write(prefix);
      row.Read(irs::geo::WktSink{text, Form, decimals});
      return text.Finish(heap);
    });
}

template<GeometryType Wanted>
void FromText(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  Evaluate<string_t, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const string_t& text) -> std::optional<string_t> {
      string_t geometry;
      Geometry::FromString(text, geometry, heap, /*strict=*/true,
                           QueryLocation());
      if (Wanted != INVALID && Geometry::GetType(geometry).first != Wanted) {
        return std::nullopt;
      }
      return geometry;
    });
}

void GeographyFromText(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  Evaluate<string_t, string_t>(
    ArgumentsOf(args), args.size(), result, [&](const string_t& text) {
      RequireLonLat(text);
      string_t geometry;
      Geometry::FromString(text, geometry, heap, /*strict=*/true,
                           QueryLocation());
      return irs::geo::OntoGlobe(geometry, heap);
    });
}

class SvgSink {
 public:
  SvgSink(GrowingText& text, bool relative, int32_t decimals) noexcept
    : _text{text},
      _unit{std::pow(10.0, decimals)},
      _decimals{decimals},
      _relative{relative} {}

  void Begin(GeometryShape shape, uint32_t) {
    if (_depth == 0) {
      _collection = shape.type == GEOMETRYCOLLECTION;
    } else if (shape.type == GEOMETRYCOLLECTION) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_AsSVG: a collection in a collection is not supported"));
    }
    if (_collection && _depth == 1) {
      _first_part = true;
    }
    _type = shape.type;
    ++_depth;
  }

  void Part(const Vertices& vertices) {
    const auto count = vertices.size();
    if (_type == POINT || _type == MULTIPOINT) {
      for (idx_t at = 0; at != count; ++at) {
        if (_type == POINT && vertices.IsEmpty(at)) {
          return;
        }
        SeparatePart(",");
        if (!vertices.IsEmpty(at)) {
          Point(vertices, at);
        }
      }
      return;
    }
    if (count == 0) {
      return;
    }
    SeparatePart(" ");
    Path(vertices, _type == POLYGON);
  }

  void End() noexcept { --_depth; }

 private:
  void SeparatePart(std::string_view separator) {
    if (!_first) {
      _text.Write(_first_part ? ";" : separator);
    }
    _first = false;
    _first_part = false;
  }

  void Point(const Vertices& vertices, idx_t at) {
    _text.Write(_relative ? "x=\"" : "cx=\"");
    _text.Write(vertices.X(at), _decimals);
    _text.Write(_relative ? "\" y=\"" : "\" cy=\"");
    _text.Write(-vertices.Y(at), _decimals);
    _text.Write("\"");
  }

  void Pair(double x, double y) {
    _text.Write(x, _decimals);
    _text.Write(" ");
    _text.Write(y, _decimals);
  }

  double Rounded(double value) const noexcept {
    const auto units = value * _unit;
    return std::abs(units) < 1e15 ? std::round(units) / _unit : value;
  }

  void Path(const Vertices& vertices, bool ring) {
    const auto end = vertices.size() - (ring ? 1 : 0);
    auto x = _relative ? Rounded(vertices.X(0)) : vertices.X(0);
    auto y = _relative ? Rounded(-vertices.Y(0)) : -vertices.Y(0);
    _text.Write("M ");
    Pair(x, y);
    _text.Write(_relative ? " l" : " L");
    for (idx_t at = 1; at < end; ++at) {
      _text.Write(" ");
      if (!_relative) {
        Pair(vertices.X(at), -vertices.Y(at));
        continue;
      }
      const auto next_x = Rounded(vertices.X(at));
      const auto next_y = Rounded(-vertices.Y(at));
      Pair(next_x - x, next_y - y);
      x = next_x;
      y = next_y;
    }
    if (ring) {
      _text.Write(_relative ? " z" : " Z");
    }
  }

  GrowingText& _text;
  double _unit;
  int32_t _decimals;
  int32_t _depth = 0;
  GeometryType _type = INVALID;
  bool _relative;
  bool _collection = false;
  bool _first = true;
  bool _first_part = false;
};

void AsSvg(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  GrowingText text;
  Evaluate<string_t, GeometryRow, int32_t, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t relative, int32_t decimals) {
      row.Read(
        SvgSink{text, relative != 0, std::clamp(decimals, 0, kDecimals)});
      return text.Finish(heap);
    });
}

class DegreesFormat {
 public:
  explicit DegreesFormat(std::string_view format)
    : _format{format.empty() ? "D\u00B0M'S.SSS\"C" : format} {
    for (size_t at = 0; at != _format.size();) {
      const auto unit = _format[at];
      const auto end = [&](size_t from) {
        while (from != _format.size() && _format[from] == unit) {
          ++from;
        }
        return from;
      };
      if (unit == 'C') {
        Require(!_has_side, "the side (C)");
        _has_side = true;
        ++at;
        continue;
      }
      const auto level = std::string_view{"DMS"}.find(unit);
      if (level == std::string_view::npos) {
        ++at;
        continue;
      }
      Require(!_units[level].width, "a unit");
      const auto whole = end(at);
      _units[level].width = static_cast<int>(whole - at);
      at = whole;
      if (at + 1 < _format.size() && _format[at] == '.' &&
          _format[at + 1] == unit) {
        const auto last = end(at + 1);
        _units[level].decimals = static_cast<int>(last - at - 1);
        at = last;
      }
    }
    if (!_units[0].width) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_AsLatLonText: the format has no degrees (D)"));
    }
    if (_units[2].width && !_units[1].width) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "ST_AsLatLonText: the format has seconds (S) but no minutes (M)"));
    }
  }

  void Write(double degrees, char positive, char negative,
             std::string& out) const {
    const size_t levels = _units[2].width ? 3 : (_units[1].width ? 2 : 1);
    const auto values =
      SplitDegrees(degrees, levels, _units[levels - 1].decimals);
    const bool minus = degrees < 0;
    for (size_t at = 0; at != _format.size();) {
      const auto symbol = _format[at];
      if (symbol == 'C') {
        out.push_back(minus ? negative : positive);
        ++at;
        continue;
      }
      const auto level = std::string_view{"DMS"}.find(symbol);
      if (level == std::string_view::npos) {
        out.push_back(symbol);
        ++at;
        continue;
      }
      const auto& unit = _units[level];
      if (level == 0 && minus && !_has_side) {
        out.push_back('-');
      }
      absl::StrAppendFormat(&out, "%*.*f", unit.width, unit.decimals,
                            values[level]);
      at += static_cast<size_t>(unit.width) +
            (unit.decimals == 0 ? 0 : 1 + static_cast<size_t>(unit.decimals));
    }
  }

 private:
  struct Unit {
    int width = 0;
    int decimals = 0;
  };

  static void Require(bool holds, std::string_view what) {
    if (!holds) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_AsLatLonText: the format has ", what, " twice"));
    }
  }

  std::string _format;
  std::array<Unit, 3> _units;
  bool _has_side = false;
};

void AsLatLonText(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  std::string text;
  const auto write = [&](const GeometryRow& row, const DegreesFormat& format) {
    if (!row.IsPoint()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ST_AsLatLonText takes only points"));
    }
    const auto point = PointOf(row);
    if (point.empty) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ST_AsLatLonText: the point is empty"));
    }
    auto longitude = point.at[0];
    auto latitude = std::remainder(point.at[1], 360);
    if (std::abs(latitude) > 90) {
      latitude = std::copysign(180, latitude) - latitude;
      longitude += 180;
    }
    if (longitude < -180 || longitude > 180) {
      longitude = std::remainder(longitude, 360);
    }
    text.clear();
    format.Write(latitude, 'N', 'S', text);
    text.push_back(' ');
    format.Write(longitude, 'E', 'W', text);
    return heap.AddString(text);
  };
  std::string last;
  std::optional<DegreesFormat> format;
  Evaluate<string_t, GeometryRow, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const string_t& own) {
      if (!format || last != own.AsView()) {
        last = own.AsView();
        format.emplace(last);
      }
      return write(row, *format);
    });
}

double UnitsOf(int32_t decimals) {
  if (decimals < 0 || decimals > kDecimals) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("The precision of a polyline is between 0 and ", kDecimals));
  }
  return std::pow(10.0, decimals);
}

void Encode(int64_t delta, std::string& out) {
  constexpr uint64_t kDigit = 0x1f;
  constexpr uint64_t kMore = 0x20;
  constexpr uint64_t kFirst = '?';
  auto bits = static_cast<uint64_t>(delta) << 1;
  bits = delta < 0 ? ~bits : bits;
  while (bits > kDigit) {
    out.push_back(static_cast<char>(((bits & kDigit) | kMore) + kFirst));
    bits >>= 5;
  }
  out.push_back(static_cast<char>(bits + kFirst));
}

void AsPolyline(DataChunk& args, ExpressionState&, Vector& result) {
  const auto srid = GeoType::GetSrid(args.data[0].GetType());
  if (srid != 0 && srid != CoordinateReferenceSystem::kWgs84) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ST_AsEncodedPolyline takes only longitudes and "
                            "latitudes (SRID 4326)"));
  }
  auto& heap = StringVector::GetStringHeap(result);
  GeometryTree tree;
  std::string text;
  const auto write = [&](const GeometryRow& row, int32_t decimals) {
    constexpr double kMost = 0x1p61;
    const auto units = UnitsOf(decimals);
    const auto type = row.Shape().type;
    if (type != LINESTRING && type != MULTIPOINT) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_AsEncodedPolyline takes only lines and multipoints"));
    }
    tree.Read(row);
    text.clear();
    std::array<int64_t, 2> last{};
    for (const auto& run : tree.RunsOf(tree.Root())) {
      for (idx_t at = 0; at != run.size(); ++at) {
        if (type == MULTIPOINT && run.IsEmpty(at)) {
          continue;
        }
        for (const size_t axis : {1, 0}) {
          const auto scaled = run.At(axis, at) * units;
          if (!(std::abs(scaled) < kMost)) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
              ERR_MSG("ST_AsEncodedPolyline can't write the coordinate ",
                      run.At(axis, at)));
          }
          const auto value = static_cast<int64_t>(std::llround(scaled));
          Encode(value - last[axis], text);
          last[axis] = value;
        }
      }
    }
    return heap.AddString(text);
  };
  Evaluate<string_t, GeometryRow, int32_t>(ArgumentsOf(args), args.size(),
                                           result, write);
}

void FromPolyline(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Columns line;
  const auto read = [&](const string_t& polyline, int32_t decimals) {
    const auto units = UnitsOf(decimals);
    const auto text = polyline.AsView();
    line.Clear();
    size_t at = 0;
    const auto next = [&] {
      uint64_t bits = 0;
      uint32_t shift = 0;
      while (true) {
        if (at == text.size() || text[at] < '?' || text[at] > '~' ||
            shift > 60) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
            ERR_MSG(
              "ST_LineFromEncodedPolyline: the polyline is broken at offset ",
              at));
        }
        const auto digit = static_cast<uint64_t>(text[at++] - '?');
        bits |= (digit & 0x1f) << shift;
        shift += 5;
        if (digit < 0x20) {
          break;
        }
      }
      const auto value = static_cast<int64_t>(bits >> 1);
      return bits & 1 ? ~value : value;
    };
    int64_t x = 0;
    int64_t y = 0;
    while (at != text.size()) {
      y += next();
      x += next();
      line.Add(
        {static_cast<double>(x) / units, static_cast<double>(y) / units, 0, 0});
    }
    writer.Begin({LINESTRING, VertexType::XY}, 1);
    writer.Part(line.View());
    writer.End();
    return writer.Finish();
  };
  Evaluate<string_t, string_t, int32_t>(ArgumentsOf(args), args.size(), result,
                                        read);
}

using More = std::vector<GeoParameter>;

GeoParameter MaxDecimalDigits() {
  return {"maxdecimaldigits", LogicalType::INTEGER, Value::INTEGER(kDecimals)};
}

GeoParameter PolylineDecimals() {
  constexpr int32_t kPolylineDecimals = 5;
  return {"nprecision", LogicalType::INTEGER,
          Value::INTEGER(kPolylineDecimals)};
}

template<WktForm Form>
ScalarFunctionSet TextOf() {
  return ForEachGeoType([](const LogicalType& type) {
    return MakeGeoFunction(More{{"geom", type}, MaxDecimalDigits()},
                           LogicalType::VARCHAR, AsText<Form>,
                           GeoTypes::PropagateCRS);
  });
}

template<GeometryType Wanted>
ScalarFunctionSet ShapeOfText() {
  const GeoParameter text{"text", LogicalType::VARCHAR};
  const GeoParameter srid{"srid", LogicalType::INTEGER};
  ScalarFunctionSet set;
  set.AddFunction(MakeGeoFunction(More{text}, LogicalType::GEOMETRY(),
                                  FromText<Wanted>, BindSridOfInput));
  set.AddFunction(MakeGeoFunction(More{text, srid}, LogicalType::GEOMETRY(),
                                  FromText<Wanted>, BindSrid));
  return set;
}

std::unique_ptr<FunctionData> BindLonLat(BindScalarFunctionInput& input) {
  input.GetBoundFunction().SetReturnType(
    GeometryOfSrid(CoordinateReferenceSystem::kWgs84));
  return nullptr;
}

}  // namespace

ScalarFunctionSet StAstextFun::GetFunctions() {
  return TextOf<WktForm::Standard>();
}

ScalarFunctionSet StAsewktFun::GetFunctions() {
  return TextOf<WktForm::Extended>();
}

ScalarFunctionSet StGeomfromtextFun::GetFunctions() {
  return ShapeOfText<INVALID>();
}

ScalarFunction StGeomfromewktFun::GetFunction() {
  return MakeGeoFunction(More{{"text", LogicalType::VARCHAR}},
                         LogicalType::GEOMETRY(), FromText<INVALID>,
                         BindSridOfInput);
}

ScalarFunction StGeogfromtextFun::GetFunction() {
  return MakeGeoFunction(More{{"text", LogicalType::VARCHAR}},
                         LogicalType::GEOGRAPHY(), GeographyFromText,
                         BindSridOfInput);
}

ScalarFunctionSet StPointfromtextFun::GetFunctions() {
  return ShapeOfText<POINT>();
}

ScalarFunctionSet StLinefromtextFun::GetFunctions() {
  return ShapeOfText<LINESTRING>();
}

ScalarFunctionSet StPolygonfromtextFun::GetFunctions() {
  return ShapeOfText<POLYGON>();
}

ScalarFunctionSet StMpointfromtextFun::GetFunctions() {
  return ShapeOfText<MULTIPOINT>();
}

ScalarFunctionSet StMlinefromtextFun::GetFunctions() {
  return ShapeOfText<MULTILINESTRING>();
}

ScalarFunctionSet StMpolyfromtextFun::GetFunctions() {
  return ShapeOfText<MULTIPOLYGON>();
}

ScalarFunctionSet StGeomcollfromtextFun::GetFunctions() {
  return ShapeOfText<GEOMETRYCOLLECTION>();
}

ScalarFunctionSet StAssvgFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    return MakeGeoFunction(
      More{{"geom", type},
           {"rel", LogicalType::INTEGER, Value::INTEGER(0)},
           MaxDecimalDigits()},
      LogicalType::VARCHAR, AsSvg, GeoTypes::PropagateCRS);
  });
}

ScalarFunction StAslatlontextFun::GetFunction() {
  return MakeGeoFunction(More{{"geom", LogicalType::GEOMETRY()},
                              {"tmpl", LogicalType::VARCHAR, Value{""}}},
                         LogicalType::VARCHAR, AsLatLonText,
                         GeoTypes::PropagateCRS);
}

ScalarFunction StAsencodedpolylineFun::GetFunction() {
  return MakeGeoFunction(
    More{{"geom", LogicalType::GEOMETRY()}, PolylineDecimals()},
    LogicalType::VARCHAR, AsPolyline, GeoTypes::PropagateCRS);
}

ScalarFunction StLinefromencodedpolylineFun::GetFunction() {
  return MakeGeoFunction(
    More{{"txtin", LogicalType::VARCHAR}, PolylineDecimals()},
    LogicalType::GEOMETRY(), FromPolyline, BindLonLat);
}

}  // namespace duckdb
