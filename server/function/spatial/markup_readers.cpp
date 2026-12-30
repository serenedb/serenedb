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
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <array>
#include <cmath>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/shape_draft.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/transforms.hpp"
#include "server/function/types/xml_reader.hpp"

namespace duckdb {
namespace {

using irs::geo::Columns;
using irs::geo::Evaluate;
using irs::geo::ShapeWriter;
using irs::pg::AsView;
using enum GeometryType;

using Names = std::span<const std::string_view>;

std::string_view WithoutPrefix(const xmlChar* name) {
  const auto text = AsView(name);
  const auto colon = text.rfind(':');
  return colon == std::string_view::npos ? text : text.substr(colon + 1);
}

std::string_view NameOf(const xmlNode& node) {
  return WithoutPrefix(node.name);
}

std::string_view Attribute(const xmlNode& node, std::string_view name) {
  for (const auto* attribute = node.properties; attribute;
       attribute = attribute->next) {
    if (WithoutPrefix(attribute->name) == name) {
      return attribute->children ? AsView(attribute->children->content)
                                 : std::string_view{};
    }
  }
  return {};
}

class MarkupReader {
 public:
  uint32_t Srid() const noexcept { return _srid; }

 protected:
  MarkupReader(std::string_view format, Names spaces) noexcept
    : _format{format}, _spaces{spaces} {}

  template<typename... Parts>
  [[noreturn]] void Fail(const Parts&... parts) const {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("invalid ", _format, ": ", parts...));
  }

  const xmlNode& Open(std::string_view text) {
    _srid = 0;
    if (absl::StrContains(text, "<!DOCTYPE")) {
      Fail("a document type declaration is not supported");
    }
    _doc =
      _xml.Read(text, irs::pg::kXmlOptions | XML_PARSE_HUGE, XML_ERR_FATAL);
    if (!_doc) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_XML_DOCUMENT),
                      ERR_MSG("invalid ", _format, ": not an XML document"),
                      ERR_DETAIL(_xml.Detail()));
    }
    const auto& root = *xmlDocGetRootElement(_doc.get());
    if (!IsOwn(root)) {
      Fail("<", AsView(root.name), "> is in the namespace ",
           AsView(root.ns->href));
    }
    return root;
  }

  bool IsOwn(const xmlNode& node) const {
    return node.type == XML_ELEMENT_NODE &&
           (!node.ns || absl::c_any_of(_spaces, [&](std::string_view space) {
             return AsView(node.ns->href).starts_with(space);
           }));
  }

  template<typename OnElement>
  void ForEachElement(const xmlNode& parent, OnElement&& on_element) const {
    for (const auto* child = parent.children; child; child = child->next) {
      if (IsOwn(*child)) {
        on_element(*child);
      }
    }
  }

  std::string_view TextOf(const xmlNode& node) {
    const auto* first = node.children;
    if (first && !first->next && first->type == XML_TEXT_NODE) {
      return AsView(first->content);
    }
    _text.clear();
    for (const auto* child = first; child; child = child->next) {
      if (child->type == XML_TEXT_NODE ||
          child->type == XML_CDATA_SECTION_NODE) {
        absl::StrAppend(&_text, AsView(child->content));
      }
    }
    return _text;
  }

  uint32_t _srid = 0;

 private:
  std::string_view _format;
  Names _spaces;
  irs::pg::XmlReader _xml;
  irs::pg::XmlDoc _doc;
  std::string _text;
};

struct Separators {
  char decimal = '.';
  char number = ',';
  char position = ' ';
};

class ShapeReader : public MarkupReader {
 protected:
  using MarkupReader::MarkupReader;

  void Start() noexcept {
    _draft.Clear();
    _all_have_height = true;
  }

  const irs::geo::ShapeDraft& Finish() {
    _draft.SetAxes(_all_have_height && _has_vertices ? VertexType::XYZ
                                                     : VertexType::XY);
    _has_vertices = false;
    return _draft;
  }

  void Tuples(std::string_view text, const Separators& separators) {
    const bool spaces_in_position = absl::ascii_isspace(separators.number);
    const bool spaces_between = absl::ascii_isspace(separators.position);
    const auto* at = text.data();
    const auto* const end = at + text.size();
    Columns::Values vertex{};
    size_t axes = 0;
    bool wants_more = false;
    while (true) {
      at = SkipSpaces(at, end);
      if (at == end) {
        break;
      }
      if (axes == kMostAxes) {
        Fail("a position has more than ", kMostAxes, " numbers");
      }
      at = Number(at, end, separators.decimal, vertex[axes++]);
      const auto* const next = SkipSpaces(at, end);
      const bool spaced = next != at;
      at = next;
      wants_more = false;
      if (at == end) {
        break;
      }
      if (!spaces_in_position && *at == separators.number) {
        wants_more = true;
        ++at;
        continue;
      }
      if (!spaces_between && *at == separators.position) {
        ++at;
      } else if (!spaced) {
        Fail("\"", std::string_view{at, 1}, "\" follows a number");
      } else if (spaces_in_position) {
        continue;
      }
      Add(vertex, axes);
      axes = 0;
    }
    if (wants_more) {
      Fail("a position ends with a separator");
    }
    if (axes != 0) {
      Add(vertex, axes);
    }
  }

  void Add(const Columns::Values& vertex, size_t axes) {
    if (axes < 2) {
      Fail("a position has only one number");
    }
    _has_vertices = true;
    _all_have_height &= axes == kMostAxes;
    _draft.Add(vertex);
  }

  void AddNowhere() {
    constexpr auto kNaN = std::numeric_limits<double>::quiet_NaN();
    _draft.Add({kNaN, kNaN, kNaN, kNaN});
  }

  static const char* SkipSpaces(const char* at, const char* end) noexcept {
    while (at != end && absl::ascii_isspace(*at)) {
      ++at;
    }
    return at;
  }

  const char* Number(const char* at, const char* end, char decimal,
                     double& value) const {
    const auto* const start = at;
    if (*at == '+' && at + 1 != end && at[1] != '-') {
      ++at;
    }
    const auto [rest, error] = fast_float::from_chars_advanced(
      at, end, value,
      fast_float::parse_options{fast_float::chars_format::general, decimal});
    if (error != std::errc{} || !std::isfinite(value)) {
      const auto* stop = start;
      while (stop != end && !absl::ascii_isspace(*stop)) {
        ++stop;
      }
      Fail("\"", std::string_view{start, stop}, "\" is not a number");
    }
    return rest;
  }

  void EndLine() {
    if (_draft.RunSize() == 1) {
      Fail("a line has only one position");
    }
    _draft.EndRun();
  }

  void EndRing() {
    if (const auto size = _draft.RunSize(); size < kFewestInRing) {
      Fail("a ring has ", size, " positions and needs at least ",
           kFewestInRing);
    }
    if (!IsRingClosed()) {
      Fail("a ring is not closed");
    }
    _draft.EndRun();
  }

  void CloseRing() {
    if (_draft.RunSize() >= kFewestInRing && !IsRingClosed()) {
      _draft.Add(Columns::At(_draft.Vertices().View(), _draft.RunStart()));
    }
  }

  bool IsRingClosed() noexcept {
    const auto first = _draft.RunStart();
    return AreSame(first, first + _draft.RunSize() - 1);
  }

  bool AreSame(idx_t left, idx_t right) noexcept {
    for (size_t axis = 0; axis != (_all_have_height ? 3 : 2); ++axis) {
      const auto* values = _draft.Vertices().Axis(axis);
      if (values[left] != values[right]) {
        return false;
      }
    }
    return true;
  }

  static constexpr size_t kMostAxes = 3;
  static constexpr idx_t kFewestInRing = 4;

  irs::geo::ShapeDraft _draft;

 private:
  bool _all_have_height = true;
  bool _has_vertices = false;
};

constexpr std::array<std::string_view, 1> kGmlSpaces{
  "http://www.opengis.net/gml"};

class GmlReader final : public ShapeReader {
 public:
  GmlReader() noexcept : ShapeReader{"GML", kGmlSpaces} {}

  const irs::geo::ShapeDraft& Read(std::string_view text) {
    _size = text.size();
    _links = 0;
    _ids.clear();
    Start();
    const auto& root = Open(text);
    _root = &root;
    _srid = SystemOf(root).srid;
    Shape(root);
    return Finish();
  }

 private:
  using System = CoordinateReferenceSystem::Reference;

  static constexpr std::array<std::string_view, 2> kPoints{"pointMember",
                                                           "pointMembers"};
  static constexpr std::array<std::string_view, 3> kLines{
    "lineStringMember", "curveMember", "curveMembers"};
  static constexpr std::array<std::string_view, 3> kPolygons{
    "polygonMember", "surfaceMember", "surfaceMembers"};
  static constexpr std::array<std::string_view, 2> kShapes{"geometryMember",
                                                           "geometryMembers"};
  static constexpr std::array<std::string_view, 1> kSegments{"segments"};
  static constexpr std::array<std::string_view, 3> kPatches{
    "patches", "polygonPatches", "trianglePatches"};
  static constexpr std::array<std::string_view, 2> kShell{"exterior",
                                                          "outerBoundaryIs"};
  static constexpr std::array<std::string_view, 2> kHoles{"interior",
                                                          "innerBoundaryIs"};

  void Shape(const xmlNode& given) {
    StackDepth::Check();
    const auto& node = Follow(given);
    const auto name = NameOf(node);
    if (name == "Point") {
      _draft.Begin(POINT);
      Point(node);
      _draft.EndRun();
    } else if (name == "LineString" || name == "Curve" ||
               name == "CompositeCurve") {
      _draft.Begin(LINESTRING);
      Line(node);
      EndLine();
    } else if (name == "LinearRing" || name == "Ring") {
      _draft.Begin(POLYGON);
      Line(node);
      EndRing();
    } else if (name == "Polygon" || name == "Triangle" || name == "Rectangle" ||
               name == "Surface") {
      Polygon(node);
      return;
    } else if (name == "MultiPoint") {
      _draft.Begin(MULTIPOINT);
      ForEachMember(node, kPoints,
                    [&](const xmlNode& member) { Point(Follow(member)); });
      _draft.EndRun();
    } else if (name == "MultiLineString" || name == "MultiCurve") {
      _draft.Begin(MULTILINESTRING);
      ForEachMember(node, kLines, [&](const xmlNode& member) {
        Line(member);
        EndLine();
      });
    } else if (name == "MultiPolygon" || name == "MultiSurface" ||
               name == "CompositeSurface") {
      _draft.Begin(MULTIPOLYGON);
      ForEachMember(node, kPolygons,
                    [&](const xmlNode& member) { Polygon(Follow(member)); });
    } else if (name == "MultiGeometry") {
      _draft.Begin(GEOMETRYCOLLECTION);
      ForEachMember(node, kShapes,
                    [&](const xmlNode& member) { Shape(member); });
    } else {
      Fail("<", name, "> is not a geometry it can read");
    }
    _draft.End();
  }

  template<typename OnValue>
  void ForEachValue(const xmlNode& property, OnValue&& on_value) {
    if (const auto& target = Follow(property); &target != &property) {
      on_value(target);
    } else {
      ForEachElement(property, on_value);
    }
  }

  template<typename OnMember>
  void ForEachMember(const xmlNode& node, Names names, OnMember&& on_member) {
    ForEachElement(node, [&](const xmlNode& property) {
      if (absl::c_linear_search(names, NameOf(property))) {
        ForEachValue(property, on_member);
      }
    });
  }

  void Point(const xmlNode& node) {
    if (NameOf(node) != "Point") {
      Fail("<", NameOf(node), "> is among the points");
    }
    const auto first = _draft.Vertices().size();
    Positions(node);
    const auto count = _draft.Vertices().size() - first;
    if (count == 0) {
      AddNowhere();
    } else if (count != 1) {
      Fail("a point has ", count, " positions");
    }
  }

  void Line(const xmlNode& given) {
    StackDepth::Check();
    const auto& node = Follow(given);
    const auto name = NameOf(node);
    if (name == "Curve") {
      ForEachMember(node, kSegments,
                    [&](const xmlNode& segment) { Line(segment); });
    } else if (name == "Ring" || name == "CompositeCurve") {
      ForEachMember(node, kLines, [&](const xmlNode& curve) { Line(curve); });
    } else if (name == "LineString" || name == "LinearRing" ||
               name == "LineStringSegment") {
      const auto first = _draft.Vertices().size();
      Positions(node);
      Join(first);
    } else {
      Fail("<", name, "> is not a line it can read");
    }
  }

  void Join(idx_t first) {
    auto& vertices = _draft.Vertices();
    if (first == _draft.RunStart() || first == vertices.size()) {
      return;
    }
    if (!AreSame(first - 1, first)) {
      Fail("the parts of a curve don't meet");
    }
    const auto size = vertices.size();
    for (size_t axis = 0; axis != irs::geo::kAxes; ++axis) {
      auto* values = vertices.Axis(axis);
      std::copy(values + first + 1, values + size, values + first);
    }
    vertices.Resize(size - 1);
  }

  void Polygon(const xmlNode& given) {
    const auto* node = &given;
    if (NameOf(given) == "Surface") {
      node = nullptr;
      ForEachMember(given, kPatches, [&](const xmlNode& patch) {
        if (node) {
          Fail("a surface of several patches is not a polygon");
        }
        node = &patch;
      });
    }
    _draft.Begin(POLYGON);
    if (node) {
      Rings(*node);
    }
    _draft.End();
  }

  void Rings(const xmlNode& node) {
    const auto name = NameOf(node);
    if (name != "Polygon" && name != "PolygonPatch" && name != "Triangle" &&
        name != "Rectangle") {
      Fail("<", name, "> is not a polygon it can read");
    }
    size_t shells = 0;
    ForEachMember(node, kShell, [&](const xmlNode& ring) {
      if (++shells != 1) {
        Fail("a polygon has two exteriors");
      }
      Line(ring);
      EndRing();
    });
    ForEachMember(node, kHoles, [&](const xmlNode& ring) {
      if (shells == 0) {
        Fail("a polygon has an interior and no exterior");
      }
      Line(ring);
      EndRing();
    });
  }

  void Positions(const xmlNode& node) {
    const auto system = SystemOf(node);
    ForEachElement(node, [&](const xmlNode& child) {
      const auto name = NameOf(child);
      const auto first = _draft.Vertices().size();
      if (name == "posList") {
        List(child);
      } else if (name == "pos") {
        Position(child);
      } else if (name == "coordinates") {
        Tuples(TextOf(child), SeparatorsOf(child));
      } else if (name == "coord") {
        Coordinate(child);
      } else {
        if (name == "pointProperty" || name == "pointRep") {
          ForEachValue(child,
                       [&](const xmlNode& point) { Point(Follow(point)); });
        }
        return;
      }
      Place(first, system);
    });
  }

  static size_t DimensionOf(const xmlNode& node) {
    for (const auto* at = &node; at && at->type == XML_ELEMENT_NODE;
         at = at->parent) {
      for (const std::string_view name : {"srsDimension", "dimension"}) {
        if (uint32_t dimension = 0;
            absl::SimpleAtoi(Attribute(*at, name), &dimension)) {
          return dimension;
        }
      }
    }
    return 0;
  }

  void List(const xmlNode& node) {
    const auto dimension = DimensionOf(node);
    const size_t axes = dimension == 0 ? 2 : dimension;
    if (axes != 2 && axes != kMostAxes) {
      Fail("a position of ", axes, " numbers");
    }
    const auto text = TextOf(node);
    const auto* at = text.data();
    const auto* const end = at + text.size();
    Columns::Values vertex{};
    size_t axis = 0;
    while ((at = SkipSpaces(at, end)) != end) {
      at = Number(at, end, '.', vertex[axis]);
      if (at != end && !absl::ascii_isspace(*at)) {
        Fail("\"", std::string_view{at, 1}, "\" follows a number");
      }
      if (++axis == axes) {
        Add(vertex, axes);
        axis = 0;
      }
    }
    if (axis != 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
        ERR_MSG("invalid GML: the last position of a list has only ", axis,
                " of ", axes, " numbers"),
        ERR_HINT("srsDimension says how many numbers a position has."));
    }
  }

  void Position(const xmlNode& node) {
    const auto before = _draft.Vertices().size();
    Tuples(TextOf(node), {.number = ' ', .position = '\0'});
    if (_draft.Vertices().size() != before + 1) {
      Fail("a position has no numbers");
    }
  }

  void Coordinate(const xmlNode& node) {
    constexpr std::array<std::string_view, 3> kAxisNames{"X", "Y", "Z"};
    Columns::Values vertex{};
    size_t axes = 0;
    ForEachElement(node, [&](const xmlNode& child) {
      if (axes == kMostAxes || NameOf(child) != kAxisNames[axes]) {
        Fail("<", NameOf(child), "> is not the next part of a position");
      }
      const auto text = absl::StripAsciiWhitespace(TextOf(child));
      const auto* const end = text.data() + text.size();
      if (text.empty() || Number(text.data(), end, '.', vertex[axes]) != end) {
        Fail("\"", text, "\" is not a number");
      }
      ++axes;
    });
    Add(vertex, axes);
  }

  Separators SeparatorsOf(const xmlNode& node) const {
    Separators separators;
    const auto set = [&](std::string_view name, char& separator) {
      const auto text = Attribute(node, name);
      if (text.size() > 1) {
        Fail("the separator \"", text, "\" has several characters");
      }
      if (!text.empty()) {
        separator = text[0];
      }
    };
    set("decimal", separators.decimal);
    set("cs", separators.number);
    set("ts", separators.position);
    return separators;
  }

  System SystemOf(const xmlNode& node) {
    for (const auto* at = &node; at && at->type == XML_ELEMENT_NODE;
         at = at->parent) {
      const auto name = Attribute(*at, "srsName");
      if (name.empty()) {
        continue;
      }
      if (name != _system_name) {
        _system = CoordinateReferenceSystem::ParseReference(name);
        if (_system.srid == 0) {
          _system_name.clear();
          Fail("\"", name, "\" is not a coordinate system it knows");
        }
        _system_name = name;
      }
      return _system;
    }
    return {};
  }

  void Place(idx_t first, const System& system) {
    if (system.srid == 0) {
      return;
    }
    if (_srid == 0) {
      _srid = system.srid;
    }
    auto& vertices = _draft.Vertices();
    auto* xs = vertices.Axis(0) + first;
    auto* ys = vertices.Axis(1) + first;
    const auto count = vertices.size() - first;
    if (system.north_first) {
      std::swap_ranges(xs, xs + count, ys);
    }
    if (system.srid == _srid) {
      return;
    }
    constexpr std::string_view kName = "ST_GeomFromGML";
    if (!_reprojection || _from != system.srid || _to != _srid) {
      _from = system.srid;
      _to = _srid;
      _reprojection.emplace(ProjectionOf(_from, kName),
                            ProjectionOf(_to, kName));
    }
    Reproject(*_reprojection, Slice(vertices.View(), first, count), _placed,
              kName);
    std::copy_n(_placed.Axis(0), count, xs);
    std::copy_n(_placed.Axis(1), count, ys);
  }

  const xmlNode& Follow(const xmlNode& node) {
    const auto link = Attribute(node, "href");
    if (link.empty()) {
      return node;
    }
    if (link[0] != '#') {
      Fail("\"", link, "\" is not in the document");
    }
    constexpr size_t kMostGrowth = 16;
    if (++_links > _size || _draft.Vertices().size() > kMostGrowth * _size) {
      Fail("its links repeat too much of the document");
    }
    if (_ids.empty()) {
      AddIds(*_root);
    }
    const auto* found = irs::FindIn(_ids, link.substr(1));
    if (!found) {
      Fail("\"", link, "\" is not in the document");
    }
    return *found;
  }

  void AddIds(const xmlNode& node) {
    StackDepth::Check();
    if (const auto id = Attribute(node, "id"); !id.empty()) {
      _ids.try_emplace(id, &node);
    }
    ForEachElement(node, [&](const xmlNode& child) { AddIds(child); });
  }

  irs::containers::FlatHashMap<std::string_view, const xmlNode*> _ids;
  std::string _system_name;
  std::optional<irs::geo::Reprojection> _reprojection;
  Columns _placed;
  const xmlNode* _root = nullptr;
  size_t _size = 0;
  size_t _links = 0;
  uint32_t _from = 0;
  uint32_t _to = 0;
  System _system;
};

constexpr std::array<std::string_view, 2> kKmlSpaces{
  "http://www.opengis.net/kml/", "http://earth.google.com/kml/"};

class KmlReader final : public ShapeReader {
 public:
  KmlReader() noexcept : ShapeReader{"KML", kKmlSpaces} {}

  const irs::geo::ShapeDraft& Read(std::string_view text) {
    Start();
    Shape(Open(text), /*is_member=*/false);
    return Finish();
  }

 private:
  void Shape(const xmlNode& node, bool is_member) {
    StackDepth::Check();
    const auto name = NameOf(node);
    if (name == "Point") {
      _draft.Begin(POINT);
      Coordinates(node);
      const auto size = _draft.RunSize();
      if (size > 1 || (size == 0 && !is_member)) {
        Fail("a point has ", size, " positions");
      }
      if (size == 0) {
        AddNowhere();
      }
      _draft.EndRun();
    } else if (name == "LineString") {
      _draft.Begin(LINESTRING);
      Coordinates(node);
      if (_draft.RunSize() == 0 && !is_member) {
        Fail("a line has no positions");
      }
      EndLine();
    } else if (name == "Polygon") {
      _draft.Begin(POLYGON);
      const auto shells = Rings(node, "outerBoundaryIs");
      const auto holes = Rings(node, "innerBoundaryIs");
      if (shells > 1 || (shells == 0 && (holes != 0 || !is_member))) {
        Fail("a polygon has ", shells, " outer boundaries");
      }
    } else if (name == "MultiGeometry") {
      _draft.Begin(GEOMETRYCOLLECTION);
      ForEachElement(
        node, [&](const xmlNode& child) { Shape(child, /*is_member=*/true); });
    } else {
      Fail("<", name, "> is not a geometry it can read");
    }
    _draft.End();
  }

  size_t Rings(const xmlNode& polygon, std::string_view side) {
    size_t rings = 0;
    ForEachElement(polygon, [&](const xmlNode& child) {
      if (NameOf(child) != side) {
        return;
      }
      ForEachElement(child, [&](const xmlNode& ring) {
        if (NameOf(ring) != "LinearRing") {
          Fail("<", NameOf(ring), "> is not a ring");
        }
        ++rings;
        Coordinates(ring);
        CloseRing();
        EndRing();
      });
    });
    return rings;
  }

  void Coordinates(const xmlNode& node) {
    ForEachElement(node, [&](const xmlNode& child) {
      if (NameOf(child) == "coordinates") {
        Tuples(TextOf(child), {});
      }
    });
  }
};

constexpr std::array<std::string_view, 1> kMarcSpaces{
  "http://www.loc.gov/MARC21/slim"};

class MarcReader final : public MarkupReader {
 public:
  MarcReader() noexcept : MarkupReader{"MARC21/XML", kMarcSpaces} {}

  std::span<const irs::geo::Box2d> Read(std::string_view text) {
    _boxes.clear();
    const auto& root = Open(text);
    if (NameOf(root) != "record") {
      Fail("the root is <", NameOf(root), ">, not <record>");
    }
    ForEachElement(root, [&](const xmlNode& field) {
      if (NameOf(field) == "datafield" && Attribute(field, "tag") == "034") {
        Field(field);
      }
    });
    return _boxes;
  }

 private:
  void Field(const xmlNode& field) {
    constexpr std::string_view kCodes = "defg";
    std::array<std::optional<double>, 4> sides;
    ForEachElement(field, [&](const xmlNode& subfield) {
      const auto code = Attribute(subfield, "code");
      const auto side =
        code.size() == 1 ? kCodes.find(code[0]) : std::string_view::npos;
      if (NameOf(subfield) == "subfield" && side != std::string_view::npos) {
        sides[side] = Degrees(TextOf(subfield), side < 2);
      }
    });
    const auto known = absl::c_count_if(
      sides, [](const auto& side) { return static_cast<bool>(side); });
    if (known == 0) {
      return;
    }
    if (known != static_cast<int64_t>(sides.size())) {
      Fail("the field 034 needs all of its subfields d, e, f and g");
    }
    const auto [west, east, north, south] = sides;
    _boxes.push_back({.low = {*west, *south}, .high = {*east, *north}});
  }

  double Degrees(std::string_view text, bool is_longitude) const {
    text = absl::StripAsciiWhitespace(text);
    const auto fail = [&] {
      Fail("\"", text, "\" is not a coordinate of the field 034");
    };
    auto rest = text;
    double sign = 1;
    if (!rest.empty() && !absl::ascii_isdigit(rest[0])) {
      const std::string_view known = is_longitude ? "+-EW" : "+-NS";
      if (!absl::StrContains(known, rest[0])) {
        fail();
      }
      sign = rest[0] == '-' || rest[0] == 'W' || rest[0] == 'S' ? -1 : 1;
      rest.remove_prefix(1);
    }
    const auto point = rest.find_first_of(".,");
    const auto whole = rest.substr(0, point);
    const auto fraction =
      point == std::string_view::npos ? "" : rest.substr(point + 1);
    const auto is_digits = [](std::string_view digits) {
      return absl::c_all_of(digits, absl::ascii_isdigit);
    };
    if ((whole.size() != 3 && whole.size() != 5 && whole.size() != 7) ||
        !is_digits(whole) || !is_digits(fraction)) {
      fail();
    }
    const auto number = [](std::string_view digits) {
      double value = 0;
      fast_float::from_chars(digits.data(), digits.data() + digits.size(),
                             value);
      return value;
    };
    const auto last_unit = whole.size() == 3 ? 0 : whole.size() - 2;
    const auto last = number(absl::StrCat(whole.substr(last_unit), ".",
                                          fraction.empty() ? "0" : fraction));
    const auto degrees = [&] {
      switch (whole.size()) {
        case 3:
          return last;
        case 5:
          return number(whole.substr(0, 3)) + last / 60;
        default:
          return number(whole.substr(0, 3)) + number(whole.substr(3, 2)) / 60 +
                 last / 3600;
      }
    }();
    return sign * degrees;
  }

  std::vector<irs::geo::Box2d> _boxes;
};

string_t WriteShape(const irs::geo::ShapeDraft& draft, ShapeWriter& writer) {
  draft.Read(writer);
  return writer.Finish();
}

void FromGml(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  GmlReader reader;
  Evaluate<string_t, string_t>(
    ArgumentsOf(args), args.size(), result, [&](const string_t& text) {
      return WriteShape(reader.Read(text.AsView()), writer);
    });
}

void FromGmlWithSrid(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  GmlReader reader;
  Evaluate<string_t, string_t, int32_t>(
    ArgumentsOf(args), args.size(), result, [&](const string_t& text, int32_t) {
      return WriteShape(reader.Read(text.AsView()), writer);
    });
}

std::optional<uint32_t> SridOfGml(std::string_view text) {
  GmlReader reader;
  try {
    reader.Read(text);
  } catch (const irs::SqlException&) {
    return std::nullopt;
  }
  return reader.Srid();
}

std::unique_ptr<FunctionData> BindGml(BindScalarFunctionInput& input) {
  return BindSridOfInput(input, SridOfGml);
}

std::unique_ptr<FunctionData> BindGmlWithSrid(BindScalarFunctionInput& input) {
  const auto srid = ConstantInteger(input, 1);
  return srid && *srid == 0 ? BindGml(input) : BindSrid(input);
}

void FromKml(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  KmlReader reader;
  irs::geo::GeometryTree tree;
  Evaluate<string_t, string_t>(ArgumentsOf(args), args.size(), result,
                               [&](const string_t& text) {
                                 tree.Read(reader.Read(text.AsView()));
                                 WriteByType(tree, writer);
                                 return writer.Finish();
                               });
}

void WriteBox(const irs::geo::Box2d& box, ShapeWriter& writer) {
  const auto [west, south] = box.low;
  const auto [east, north] = box.high;
  if (west == east && south == north) {
    const irs::geo::Point point{west, south};
    writer.Begin({POINT, VertexType::XY}, 1);
    writer.Part(irs::geo::VerticesOf({&point, 1}));
    return;
  }
  const std::array<irs::geo::Point, 5> ring{{
    {west, north},
    {east, north},
    {east, south},
    {west, south},
    {west, north},
  }};
  writer.Begin({POLYGON, VertexType::XY}, 1);
  writer.Part(irs::geo::VerticesOf(ring));
}

void FromMarc21(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  MarcReader reader;
  Evaluate<string_t, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const string_t& text) -> std::optional<string_t> {
      const auto boxes = reader.Read(text.AsView());
      if (boxes.empty()) {
        return std::nullopt;
      }
      const auto points = absl::c_count_if(
        boxes, [](const auto& box) { return box.low == box.high; });
      const auto type = points == 0 ? MULTIPOLYGON
                        : points == static_cast<int64_t>(boxes.size())
                          ? MULTIPOINT
                          : GEOMETRYCOLLECTION;
      if (boxes.size() != 1) {
        writer.Begin({type, VertexType::XY},
                     static_cast<uint32_t>(boxes.size()));
      }
      for (const auto& box : boxes) {
        WriteBox(box, writer);
      }
      return writer.Finish();
    });
}

ScalarFunctionSet GmlReaders() {
  ScalarFunctionSet set;
  const GeoParameter text{"geomgml", LogicalType::VARCHAR};
  set.AddFunction(MakeGeoFunction(std::array{text}, LogicalType::GEOMETRY(),
                                  FromGml, BindGml));
  set.AddFunction(MakeGeoFunction(
    std::array{text, GeoParameter{"srid", LogicalType::INTEGER}},
    LogicalType::GEOMETRY(), FromGmlWithSrid, BindGmlWithSrid));
  return set;
}

}  // namespace

ScalarFunctionSet StGeomfromgmlFun::GetFunctions() { return GmlReaders(); }

ScalarFunction StGeomfromkmlFun::GetFunction() {
  return MakeGeoFunction(
    std::array<GeoParameter, 1>{{{"geomkml", LogicalType::VARCHAR}}},
    GeometryOfSrid(static_cast<int32_t>(CoordinateReferenceSystem::kWgs84)),
    FromKml);
}

ScalarFunction StGeomfrommarc21Fun::GetFunction() {
  return MakeGeoFunction(
    std::array<GeoParameter, 1>{{{"marcxml", LogicalType::VARCHAR}}},
    LogicalType::GEOMETRY(), FromMarc21);
}

}  // namespace duckdb
