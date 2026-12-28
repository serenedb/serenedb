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
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/shape_text.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/degrees.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/transforms.hpp"
#include "server/function/spatial/types.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

using irs::geo::Argument;
using irs::geo::Columns;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryTree;
using irs::geo::GrowingText;
using irs::geo::ValueOr;
using irs::geo::Vertices;
using enum GeometryType;

constexpr int32_t kDecimals = 15;

GeoParameter DecimalsParameter() {
  return {"maxdecimaldigits", LogicalType::INTEGER, Value::INTEGER(kDecimals)};
}

enum class Dialect : uint8_t {
  Gml2,
  Gml3,
  Kml,
};

struct MarkupStyle {
  Dialect dialect = Dialect::Gml2;
  std::string prefix;
  std::string outermost;
  std::string inner;
  int32_t decimals = kDecimals;
  bool with_dimension = true;
  bool line_strings = false;
  bool north_first = false;
};

class MarkupSink {
 public:
  MarkupSink(GrowingText& text, const MarkupStyle& style) noexcept
    : _text{text}, _style{style} {}

  void Begin(GeometryShape shape, uint32_t parts) {
    OpenMember();
    _heights = HasZ(shape.vertex);
    _in_shell = true;
    const bool listed = shape.type != POINT && shape.type != LINESTRING;
    const bool open = listed && (parts != 0 || _style.dialect == Dialect::Kml);
    if (open) {
      Open(NameOf(shape.type), Attributes());
    } else if (listed) {
      Alone(NameOf(shape.type), Attributes());
    }
    _levels.push_back({.type = shape.type, .open = open});
  }

  void Part(const Vertices& vertices) {
    switch (_levels.back().type) {
      case POINT:
        Point(vertices, 0);
        break;
      case LINESTRING:
        Line(vertices);
        break;
      case MULTIPOINT:
        for (idx_t at = 0; at != vertices.size(); ++at) {
          OpenMember();
          Point(vertices, at);
          CloseMember();
        }
        break;
      case MULTILINESTRING:
        OpenMember();
        Line(vertices);
        CloseMember();
        break;
      default:
        Ring(vertices);
    }
  }

  void End() {
    if (_levels.back().open) {
      Close(NameOf(_levels.back().type));
    }
    _levels.pop_back();
    CloseMember();
  }

  void Box(const GeometryRow& row) {
    const bool gml3 = _style.dialect == Dialect::Gml3;
    const std::string_view name = gml3 ? "Envelope" : "Box";
    const auto ranges = irs::geo::RangesOf<3>(row);
    const auto box = irs::geo::BoxOf(ranges);
    if (!box) {
      Alone(name, _style.outermost);
      return;
    }
    _heights = HasZ(ranges.vertex);
    if (gml3) {
      Open(name, absl::StrCat(_style.outermost, Dimension()));
      Open("lowerCorner");
      Corner(box->low, ' ');
      Close("lowerCorner");
      Open("upperCorner");
      Corner(box->high, ' ');
      Close("upperCorner");
    } else {
      Open(name, _style.outermost);
      Open("coordinates");
      Corner(box->low, ',');
      _text.Write(" ");
      Corner(box->high, ',');
      Close("coordinates");
    }
    Close(name);
  }

  bool HasVertices() const noexcept { return _has_vertices; }

 private:
  struct Level {
    GeometryType type;
    bool open;
  };

  std::string_view NameOf(GeometryType type) const noexcept {
    constexpr std::array<std::string_view, 8> kGml2{
      "",           "Point",           "LineString",   "Polygon",
      "MultiPoint", "MultiLineString", "MultiPolygon", "MultiGeometry"};
    constexpr std::array<std::string_view, 8> kGml3{
      "",           "Point",      "Curve",        "Polygon",
      "MultiPoint", "MultiCurve", "MultiSurface", "MultiGeometry"};
    const auto at = static_cast<size_t>(type);
    if (_style.dialect == Dialect::Kml && at > static_cast<size_t>(POLYGON)) {
      return "MultiGeometry";
    }
    return _style.dialect != Dialect::Gml3 ||
               (type == LINESTRING && _style.line_strings)
             ? kGml2[at]
             : kGml3[at];
  }

  std::string_view MemberName() const noexcept {
    constexpr std::array<std::string_view, 4> kGml2{
      "pointMember", "lineStringMember", "polygonMember", "geometryMember"};
    constexpr std::array<std::string_view, 4> kGml3{
      "pointMember", "curveMember", "surfaceMember", "geometryMember"};
    if (_levels.empty() || _style.dialect == Dialect::Kml) {
      return {};
    }
    const auto at = static_cast<size_t>(_levels.back().type) -
                    static_cast<size_t>(MULTIPOINT);
    return _style.dialect == Dialect::Gml2 ? kGml2[at] : kGml3[at];
  }

  void OpenMember() {
    if (const auto name = MemberName(); !name.empty()) {
      Open(name);
    }
  }

  void CloseMember() {
    if (const auto name = MemberName(); !name.empty()) {
      Close(name);
    }
  }

  void Open(std::string_view name, std::string_view attributes = {}) {
    Start(name, attributes);
    _text.Write(">");
  }

  void Alone(std::string_view name, std::string_view attributes) {
    Start(name, attributes);
    _text.Write("/>");
  }

  void Start(std::string_view name, std::string_view attributes) {
    _text.Write("<");
    _text.Write(_style.prefix);
    _text.Write(name);
    _text.Write(attributes);
  }

  void Close(std::string_view name) {
    _text.Write("</");
    _text.Write(_style.prefix);
    _text.Write(name);
    _text.Write(">");
  }

  std::string_view Attributes() const noexcept {
    return _levels.empty() ? _style.outermost : _style.inner;
  }

  std::string_view ElementAttributes() const noexcept {
    const auto& level = _levels.back();
    return _levels.size() == 1 &&
               (level.type == POINT || level.type == LINESTRING)
             ? _style.outermost
             : _style.inner;
  }

  std::string_view Dimension() const noexcept {
    if (!_style.with_dimension) {
      return {};
    }
    return _heights ? " srsDimension=\"3\"" : " srsDimension=\"2\"";
  }

  void Nothing(std::string_view name) {
    if (_style.dialect != Dialect::Kml) {
      Alone(name, ElementAttributes());
      return;
    }
    Open(name);
    Open("coordinates");
    Close("coordinates");
    Close(name);
  }

  void Point(const Vertices& vertices, idx_t at) {
    constexpr std::string_view kName = "Point";
    if (vertices.IsEmpty(at)) {
      Nothing(kName);
      return;
    }
    Open(kName, ElementAttributes());
    Positions(Slice(vertices, at, 1), "pos");
    Close(kName);
  }

  void Line(const Vertices& vertices) {
    const auto name = NameOf(LINESTRING);
    if (vertices.size() == 0) {
      Nothing(name);
      return;
    }
    const bool curve = name == "Curve";
    Open(name, ElementAttributes());
    if (curve) {
      Open("segments");
      Open("LineStringSegment");
    }
    Positions(vertices, "posList");
    if (curve) {
      Close("LineStringSegment");
      Close("segments");
    }
    Close(name);
  }

  void Ring(const Vertices& vertices) {
    const std::string_view side =
      _style.dialect == Dialect::Gml3
        ? (_in_shell ? "exterior" : "interior")
        : (_in_shell ? "outerBoundaryIs" : "innerBoundaryIs");
    _in_shell = false;
    Open(side);
    Open("LinearRing");
    Positions(vertices, "posList");
    Close("LinearRing");
    Close(side);
  }

  void Positions(const Vertices& vertices, std::string_view name) {
    _has_vertices = true;
    const bool gml3 = _style.dialect == Dialect::Gml3;
    if (gml3) {
      Open(name, Dimension());
    } else {
      name = "coordinates";
      Open(name);
    }
    for (idx_t at = 0; at != vertices.size(); ++at) {
      if (at != 0) {
        _text.Write(" ");
      }
      Corner(Columns::At(vertices, at), gml3 ? ' ' : ',');
    }
    Close(name);
  }

  template<size_t Axes>
  void Corner(const std::array<double, Axes>& at, char separator) {
    const std::string_view between{&separator, 1};
    const bool swapped = _style.north_first && _style.dialect == Dialect::Gml3;
    _text.Write(at[swapped ? 1 : 0], _style.decimals);
    _text.Write(between);
    _text.Write(at[swapped ? 0 : 1], _style.decimals);
    if (_heights) {
      _text.Write(between);
      _text.Write(at[2], _style.decimals);
    }
  }

  GrowingText& _text;
  const MarkupStyle& _style;
  std::vector<Level> _levels;
  bool _heights = false;
  bool _in_shell = true;
  bool _has_vertices = false;
};

std::string PrefixOf(std::string_view prefix) {
  if (!absl::c_all_of(prefix, [](char c) {
        return absl::ascii_isalnum(c) || c == '_' || c == '-' || c == '.' ||
               !absl::ascii_isascii(c);
      })) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("\"", prefix, "\" can't be the prefix of an XML element"));
  }
  return prefix.empty() ? std::string{} : absl::StrCat(prefix, ":");
}

class GmlStyle {
 public:
  enum Option : int32_t {
    kLongName = 1,
    kNoDimension = 2,
    kLineStrings = 4,
    kNorthFirst = 16,
    kBox = 32,
  };

  explicit GmlStyle(const LogicalType& type)
    : _srid{GeoType::GetSrid(type)},
      _swaps{type.id() == LogicalTypeId::GEOGRAPHY ? kNorthFirst | kLongName
                                                   : kNorthFirst} {}

  void Set(int32_t version, int32_t decimals, int32_t options,
           std::string_view prefix, std::string_view id) {
    _style.decimals = std::max(decimals, 0);
    if (version == _version && options == _options && prefix == _prefix &&
        id == _id) {
      return;
    }
    if (version != 2 && version != 3) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_AsGML writes GML 2 and GML 3, not GML ", version));
    }
    using Name = CoordinateReferenceSystem::NameForm;
    _version = version;
    _options = options;
    _prefix = prefix;
    _id = id;
    _style.dialect = version == 2 ? Dialect::Gml2 : Dialect::Gml3;
    _style.prefix = PrefixOf(prefix);
    _style.with_dimension = (options & kNoDimension) == 0;
    _style.line_strings = (options & kLineStrings) != 0;
    _style.north_first = (options & _swaps) != 0;
    _style.inner = id.empty() || IsBox()
                     ? std::string{}
                     : absl::StrCat(" ", _style.prefix, "id=\"",
                                    EntityEscaper::Xml().Escaped(id), "\"");
    _style.outermost =
      _srid == 0
        ? _style.inner
        : absl::StrCat(
            " srsName=\"",
            CoordinateReferenceSystem::NameOf(
              _srid, (options & kLongName) != 0 ? Name::Urn : Name::Short),
            "\"", _style.inner);
  }

  bool IsBox() const noexcept { return (_options & kBox) != 0; }
  const MarkupStyle& Get() const noexcept { return _style; }

 private:
  MarkupStyle _style;
  std::string _prefix;
  std::string _id;
  uint32_t _srid;
  int32_t _swaps;
  int32_t _version = 0;
  int32_t _options = 0;
};

template<bool WithVersion>
void AsGml(DataChunk& args, ExpressionState&, Vector& result) {
  constexpr int32_t kUnknownVersion = 0;
  constexpr std::string_view kPrefix = "gml";
  constexpr size_t kShape = WithVersion ? 1 : 0;
  const auto arguments = ArgumentsOf(args);
  const bool constant = irs::geo::AreConstant(arguments);
  result.SetVectorType(constant ? VectorType::CONSTANT_VECTOR
                                : VectorType::FLAT_VECTOR);
  irs::geo::ResultColumn<string_t> out{result};
  auto& heap = StringVector::GetStringHeap(result);
  const Argument<int32_t> versions{arguments[WithVersion ? 0 : 1]};
  const Argument<GeometryRow> shapes{arguments[kShape]};
  const Argument<int32_t> decimals{arguments[kShape + 1]};
  const Argument<int32_t> options{arguments[kShape + 2]};
  const Argument<string_t> prefixes{arguments[kShape + 3]};
  const Argument<string_t> ids{arguments[kShape + 4]};
  GmlStyle style{arguments[kShape].GetType()};
  GrowingText text;
  const auto rows = constant ? idx_t{1} : args.size();
  for (idx_t row = 0; row != rows; ++row) {
    if (!shapes.IsValid(row)) {
      out.SetNull(row);
      continue;
    }
    const auto prefix = ValueOr(prefixes, row, string_t{kPrefix});
    const auto id = ValueOr(ids, row, string_t{});
    style.Set(WithVersion ? ValueOr(versions, row, kUnknownVersion) : 2,
              ValueOr(decimals, row, kDecimals), ValueOr(options, row, 0),
              prefix.AsView(), id.AsView());
    MarkupSink sink{text, style.Get()};
    if (style.IsBox()) {
      sink.Box(shapes[row]);
    } else {
      shapes[row].Read(sink);
      if (!sink.HasVertices()) {
        text.Clear();
        out.SetNull(row);
        continue;
      }
    }
    out.Set(row, text.Finish(heap));
  }
  FlatVector::SetSize(result, args.size());
}

template<bool WithVersion>
ScalarFunction GmlOf(const LogicalType& type) {
  std::vector<GeoParameter> parameters;
  if (WithVersion) {
    parameters.push_back({"version", LogicalType::INTEGER});
  }
  parameters.push_back({"geom", type});
  parameters.push_back(DecimalsParameter());
  parameters.push_back({"options", LogicalType::INTEGER, Value::INTEGER(0)});
  parameters.push_back({"nprefix", LogicalType::VARCHAR, Value{"gml"}});
  parameters.push_back({"id", LogicalType::VARCHAR, Value{""}});
  auto function = MakeGeoFunction(parameters, LogicalType::VARCHAR,
                                  AsGml<WithVersion>, GeoTypes::PropagateCRS);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

struct KmlData final : FunctionData {
  explicit KmlData(std::optional<Reprojection> reprojection)
    : reprojection{std::move(reprojection)} {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<KmlData>(*this);
  }

  bool Equals(const FunctionData&) const final { return true; }

  std::optional<Reprojection> reprojection;
};

constexpr std::string_view kAsKml = "ST_AsKML";

class ReprojectedSink {
 public:
  ReprojectedSink(MarkupSink& sink, const Reprojection& reprojection,
                  Columns& columns) noexcept
    : _sink{sink}, _reprojection{reprojection}, _columns{columns} {}

  void Begin(GeometryShape shape, uint32_t parts) { _sink.Begin(shape, parts); }

  void Part(const Vertices& vertices) {
    _columns.Clear();
    _columns.Add(vertices);
    _reprojection.Apply(vertices, _columns.Axis(0), _columns.Axis(1), kAsKml);
    _sink.Part(_columns.View());
  }

  void End() { _sink.End(); }

 private:
  MarkupSink& _sink;
  const Reprojection& _reprojection;
  Columns& _columns;
};

void AsKml(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& reprojection =
    downCast<KmlData>(*downCast<BoundFunctionExpression>(state.expr).BindInfo())
      .reprojection;
  auto& heap = StringVector::GetStringHeap(result);
  GrowingText text;
  Columns columns;
  MarkupStyle style{.dialect = Dialect::Kml};
  std::string last;
  Evaluate<string_t, GeometryRow, int32_t, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t decimals,
        const string_t& prefix) -> std::optional<string_t> {
      style.decimals = std::max(decimals, 0);
      if (last != prefix.AsView()) {
        last = prefix.AsView();
        style.prefix = PrefixOf(last);
      }
      MarkupSink sink{text, style};
      if (reprojection) {
        row.Read(ReprojectedSink{sink, *reprojection, columns});
      } else {
        row.Read(sink);
      }
      if (!sink.HasVertices()) {
        text.Clear();
        return std::nullopt;
      }
      return text.Finish(heap);
    });
}

std::unique_ptr<FunctionData> BindKml(BindScalarFunctionInput& input) {
  GeoTypes::PropagateCRS(input);
  const auto srid = GeoType::GetSrid(input.GetArguments()[0]->GetReturnType());
  const auto from = ProjectionOf(srid, kAsKml);
  return std::make_unique<KmlData>(from.kind ==
                                       irs::geo::ProjectionSpec::Kind::LonLat
                                     ? std::nullopt
                                     : std::optional{Reprojection{from, {}}});
}

class X3dWriter {
 public:
  enum Option : int32_t {
    kSwap = 1,
    kGeographic = 2,
  };

  X3dWriter(GrowingText& text, int32_t decimals, int32_t options) noexcept
    : _text{text},
      _decimals{std::max(decimals, 0)},
      _swap{(options & kSwap) != 0},
      _geographic{(options & kGeographic) != 0} {}

  void Write(const GeometryTree& tree, const GeometryTree::Node& node) {
    if (tree.IsEmpty(node)) {
      return;
    }
    _heights = HasZ(node.shape.vertex);
    switch (node.Type()) {
      case POINT:
        Point(tree.RunsOf(node).front());
        break;
      case LINESTRING: {
        const auto& line = tree.RunsOf(node).front();
        _text.Write(absl::StrCat("<LineSet  vertexCount='", line.size(), "'>"));
        OpenCoordinates();
        All(line, line.size());
        _text.MoveTo(_text.At() - 1);
        CloseCoordinates();
        _text.Write("</LineSet>");
        break;
      }
      case MULTIPOINT:
        Points(tree.RunsOf(node));
        break;
      case MULTILINESTRING:
        Indexed(tree.RunsOf(node), /*faces=*/false);
        break;
      case POLYGON:
        Indexed(tree.RunsOf(node), /*faces=*/true);
        break;
      case MULTIPOLYGON:
        _rings.clear();
        tree.ForEachChild(node, [&](const GeometryTree::Node& polygon) {
          const auto rings = tree.RunsOf(polygon);
          _rings.insert(_rings.end(), rings.begin(), rings.end());
        });
        Indexed(_rings, /*faces=*/true);
        break;
      default:
        tree.ForEachChild(node, [&](const GeometryTree::Node& child) {
          if (child.Type() == GEOMETRYCOLLECTION) {
            Write(tree, child);
            return;
          }
          _text.Write("<Shape>");
          if (child.Type() == POINT && !tree.IsEmpty(child)) {
            Points(tree.RunsOf(child));
          } else {
            Write(tree, child);
          }
          _text.Write("</Shape>");
        });
    }
  }

 private:
  void Position(const Vertices& vertices, idx_t at) {
    _text.Write(vertices.At(_swap ? 1 : 0, at), _decimals);
    _text.Write(" ");
    _text.Write(vertices.At(_swap ? 0 : 1, at), _decimals);
    if (_heights) {
      _text.Write(" ");
      _text.Write(vertices.At(2, at), _decimals);
    }
  }

  void Point(const Vertices& vertices) { Position(vertices, 0); }

  void All(const Vertices& vertices, idx_t count) {
    for (idx_t at = 0; at != count; ++at) {
      Position(vertices, at);
      _text.Write(" ");
    }
  }

  void Points(std::span<const Vertices> runs) {
    if (_heights) {
      _text.Write("<PointSet >");
      OpenCoordinates();
    } else {
      _text.Write("<Polypoint2D  point='");
    }
    for (const auto& run : runs) {
      All(run, run.size());
    }
    if (_heights) {
      CloseCoordinates();
      _text.Write("</PointSet>");
    } else {
      _text.Write("' />");
    }
  }

  static bool IsClosed(const Vertices& line) noexcept {
    const auto last = line.size() - 1;
    return last != 0 && line.X(0) == line.X(last) &&
           line.Y(0) == line.Y(last) &&
           (!line.Has(2) || line.At(2, 0) == line.At(2, last));
  }

  void Indexed(std::span<const Vertices> runs, bool faces) {
    const std::string_view name = faces ? "IndexedFaceSet" : "IndexedLineSet";
    _text.Write(absl::StrCat("<", name, " ", faces ? " convex='false'" : "",
                             " coordIndex='"));
    std::string_view separator;
    uint64_t index = 0;
    for (const auto& run : runs) {
      if (run.size() == 0) {
        continue;
      }
      const auto first = index;
      const bool closed = faces || IsClosed(run);
      for (idx_t at = 0; at != run.size() - closed; ++at) {
        _text.Write(absl::StrCat(separator, index++));
        separator = " ";
      }
      if (closed && !faces) {
        _text.Write(absl::StrCat(separator, first));
      }
      separator = " -1 ";
    }
    _text.Write("'>");
    OpenCoordinates();
    for (const auto& run : runs) {
      if (run.size() != 0) {
        All(run, run.size() - (faces || IsClosed(run)));
      }
    }
    CloseCoordinates();
    _text.Write(absl::StrCat("</", name, ">"));
  }

  void OpenCoordinates() {
    if (_geographic) {
      _text.Write("<GeoCoordinate geoSystem='\"GD\" \"WE\" \"");
      _text.Write(_swap ? "latitude_first" : "longitude_first");
      _text.Write("\"' point='");
    } else {
      _text.Write("<Coordinate point='");
    }
  }

  void CloseCoordinates() { _text.Write("' />"); }

  GrowingText& _text;
  std::vector<Vertices> _rings;
  int32_t _decimals;
  bool _swap;
  bool _geographic;
  bool _heights = false;
};

void AsX3d(DataChunk& args, ExpressionState&, Vector& result) {
  const auto arguments = ArgumentsOf(args);
  const bool constant = irs::geo::AreConstant(arguments);
  result.SetVectorType(constant ? VectorType::CONSTANT_VECTOR
                                : VectorType::FLAT_VECTOR);
  irs::geo::ResultColumn<string_t> out{result};
  auto& heap = StringVector::GetStringHeap(result);
  const auto srid = GeoType::GetSrid(arguments[0].GetType());
  const Argument<GeometryRow> shapes{arguments[0]};
  const Argument<int32_t> decimals{arguments[1]};
  const Argument<int32_t> options{arguments[2]};
  GrowingText text;
  GeometryTree tree;
  const auto rows = constant ? idx_t{1} : args.size();
  for (idx_t row = 0; row != rows; ++row) {
    if (!shapes.IsValid(row)) {
      out.SetNull(row);
      continue;
    }
    const auto chosen = ValueOr(options, row, 0);
    if ((chosen & X3dWriter::kGeographic) != 0 &&
        srid != CoordinateReferenceSystem::kWgs84) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ST_AsX3D writes geographic coordinates only for "
                              "SRID 4326, not for ",
                              srid));
    }
    tree.Read(shapes[row]);
    X3dWriter{text, ValueOr(decimals, row, kDecimals), chosen}.Write(
      tree, tree.Root());
    out.Set(row, text.Finish(heap));
  }
  FlatVector::SetSize(result, args.size());
}

class MarcFormat {
 public:
  explicit MarcFormat(std::string_view format) {
    auto rest = format;
    _letters = absl::ConsumePrefix(&rest, "h");
    bool known = absl::ConsumePrefix(&rest, "ddd");
    std::string_view unit = "d";
    for (const std::string_view next : {"mm", "ss"}) {
      if (absl::ConsumePrefix(&rest, next)) {
        unit = next.substr(1);
        ++_levels;
      } else {
        break;
      }
    }
    if (rest.empty()) {
      known = known && _levels == 3;
    } else {
      _point = rest[0];
      rest.remove_prefix(1);
      _decimals = static_cast<int>(rest.size());
      known = known && (_point == '.' || _point == ',') && !rest.empty() &&
              rest.find_first_not_of(unit) == std::string_view::npos;
    }
    if (!known) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_AsMARC21 has no format \"", format, "\""),
        ERR_HINT("The formats are hdddmmss, hdddmmss.sss, hdddmm.mmm and "
                 "hddd.ddd with any number of decimals, a comma or a point, "
                 "and with or without h."));
    }
  }

  void Write(double degrees, char positive, char negative,
             GrowingText& text) const {
    const auto parts = SplitDegrees(degrees, _levels, _decimals);
    if (_letters) {
      text.Write({degrees > 0 ? &positive : &negative, 1});
    } else if (degrees < 0) {
      text.Write("-");
    }
    std::string digits;
    for (size_t level = 0; level != _levels; ++level) {
      const auto decimals = level + 1 == _levels ? _decimals : 0;
      const auto width = (level == 0 ? 3 : 2) + (decimals ? decimals + 1 : 0);
      absl::StrAppendFormat(&digits, "%0*.*f", width, decimals, parts[level]);
    }
    if (_point == ',') {
      absl::c_replace(digits, '.', ',');
    }
    text.Write(digits);
  }

 private:
  size_t _levels = 1;
  int _decimals = 0;
  char _point = '.';
  bool _letters = false;
};

class MarcWriter {
 public:
  explicit MarcWriter(GrowingText& text) noexcept : _text{text} {}

  bool Write(const GeometryTree& tree, const MarcFormat& format) {
    bool any = false;
    const auto& root = tree.Root();
    _text.Write("<record xmlns=\"http://www.loc.gov/MARC21/slim\">");
    tree.ForEachMember(root, [&](const irs::geo::Member& member) {
      irs::geo::RangesSink<2> sink;
      if (member.node) {
        const auto nodes = tree.Nodes();
        const auto at = static_cast<size_t>(member.node - nodes.data());
        for (const auto& node : nodes.subspan(at, member.node->end - at)) {
          sink.Begin(node.shape, node.parts);
          for (const auto& run : tree.RunsOf(node)) {
            sink.Part(run);
          }
        }
      } else {
        sink.Begin(member.shape, 1);
        sink.Part(member.vertices);
      }
      if (const auto box = BoxOf(sink)) {
        any = true;
        Field(*box, format);
      }
    });
    _text.Write("</record>");
    return any;
  }

 private:
  void Field(const irs::geo::Box2d& box, const MarcFormat& format) {
    _text.Write(
      R"(<datafield tag="034" ind1="1" ind2=" "><subfield code="a">a</subfield>)");
    const auto subfield = [&](std::string_view code, double degrees,
                              char positive, char negative) {
      _text.Write("<subfield code=\"");
      _text.Write(code);
      _text.Write("\">");
      format.Write(degrees, positive, negative, _text);
      _text.Write("</subfield>");
    };
    subfield("d", box.low[0], 'E', 'W');
    subfield("e", box.high[0], 'E', 'W');
    subfield("f", box.high[1], 'N', 'S');
    subfield("g", box.low[1], 'N', 'S');
    _text.Write("</datafield>");
  }

  GrowingText& _text;
};

void AsMarc21(DataChunk& args, ExpressionState&, Vector& result) {
  const auto& type = args.data[0].GetType();
  if (GeoType::GetSrid(type) == 0 || GeoType::GetCRS(type)->IsProjected()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ST_AsMARC21 takes only longitudes and latitudes"),
                    ERR_HINT("ST_SetSRID sets the coordinate system, "
                             "ST_Transform changes it."));
  }
  auto& heap = StringVector::GetStringHeap(result);
  GrowingText text;
  GeometryTree tree;
  std::string last;
  std::optional<MarcFormat> format;
  Evaluate<string_t, GeometryRow, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row,
        const string_t& own) -> std::optional<string_t> {
      if (!format || last != own.AsView()) {
        last = own.AsView();
        format.emplace(last);
      }
      tree.Read(row);
      if (!MarcWriter{text}.Write(tree, *format)) {
        text.Clear();
        return std::nullopt;
      }
      return text.Finish(heap);
    });
}

}  // namespace

ScalarFunctionSet StAsgmlFun::GetFunctions() {
  auto set = ForEachGeoType(GmlOf<false>);
  for (const auto& type : {LogicalType::GEOMETRY(), LogicalType::GEOGRAPHY()}) {
    set.AddFunction(GmlOf<true>(type));
  }
  return set;
}

ScalarFunctionSet StAskmlFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    return MakeGeoFunction(
      std::array<GeoParameter, 3>{
        {{"geom", type},
         DecimalsParameter(),
         {"nprefix", LogicalType::VARCHAR, Value{""}}}},
      LogicalType::VARCHAR, AsKml, BindKml);
  });
}

ScalarFunction StAsx3DFun::GetFunction() {
  auto function = MakeGeoFunction(
    std::array<GeoParameter, 3>{
      {{"geom", LogicalType::GEOMETRY()},
       DecimalsParameter(),
       {"options", LogicalType::INTEGER, Value::INTEGER(0)}}},
    LogicalType::VARCHAR, AsX3d, GeoTypes::PropagateCRS);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

ScalarFunction StAsmarc21Fun::GetFunction() {
  return MakeGeoFunction(
    std::array<GeoParameter, 2>{
      {{"geom", LogicalType::GEOMETRY()},
       {"format", LogicalType::VARCHAR, Value{"hdddmmss"}}}},
    LogicalType::VARCHAR, AsMarc21, GeoTypes::PropagateCRS);
}

}  // namespace duckdb
