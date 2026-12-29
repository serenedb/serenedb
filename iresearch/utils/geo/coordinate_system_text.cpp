////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 1995-2003 Gerald Evenden
/// Copyright 2000-2026 Frank Warmerdam, Even Rouault and the authors of PROJ
///
/// Ported from PROJ, licensed under the MIT License, the text of which is in
/// resources/licenses/proj/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_replace.h>

#include <cmath>
#include <span>

#include "iresearch/utils/geo/coordinate_system.hpp"
#include "iresearch/utils/geo/coordinate_system_tables.hpp"
#include "iresearch/utils/geo/proj_string.hpp"
#include "iresearch/utils/geo/projection_methods.hpp"
#include "iresearch/utils/geo/projections/latitudes.hpp"
#include "iresearch/utils/json/builder.hpp"

namespace irs::geo {
namespace {

using Kind = CoordinateSystem::Kind;

constexpr uint16_t kDegreeUnit = 9102;
constexpr uint16_t kWrittenDegree = 9122;
constexpr uint32_t kLastOfEpsg = 32767;

std::string Number(double value) { return absl::StrFormat("%.15g", value); }

std::string Accuracy(const tables::DatumRow& datum) {
  return datum.accuracy == std::floor(datum.accuracy)
           ? absl::StrFormat("%.1f", datum.accuracy)
           : absl::StrFormat("%.6g", datum.accuracy);
}

struct Parts {
  const tables::GeodeticRow& Geodetic() const noexcept {
    return tables::kGeodetics[projected ? projected->base : geodetic];
  }
  const tables::ConversionRow& Conversion() const noexcept {
    return tables::kConversions[projected->conversion];
  }

  const tables::ProjectedRow* projected = nullptr;
  size_t geodetic = 0;
};

struct Unit {
  static Unit Of(uint8_t index) noexcept {
    const auto& row = tables::kUnits[index];
    if (row.code == kDegreeUnit || row.code == kWrittenDegree) {
      return {kWrittenDegree, "degree", kDegree};
    }
    return {row.code, tables::Text(row.name),
            row.factor == 0 ? kDegree : row.factor};
  }

  uint16_t code;
  std::string_view name;
  double factor;
};

class WktText {
 public:
  void Open(std::string_view keyword) {
    Separate();
    absl::StrAppend(&_text, keyword, "[");
    _is_first = true;
  }
  void Close() {
    _text += ']';
    _is_first = false;
  }
  void Quoted(std::string_view text) {
    Separate();
    absl::StrAppend(&_text, "\"", absl::StrReplaceAll(text, {{"\"", "\"\""}}),
                    "\"");
  }
  void Word(std::string_view word) {
    Separate();
    _text += word;
  }
  void Value(double value) { Word(Number(value)); }

  std::string Take() { return std::move(_text); }

 private:
  void Separate() {
    if (!_is_first) {
      _text += ',';
    }
    _is_first = false;
  }

  std::string _text;
  bool _is_first = true;
};

std::span<const tables::AxisRow> AxesOf(uint8_t axes) noexcept {
  const auto& row = tables::kAxisSets[axes];
  return {tables::kAxes + row.first, row.count};
}

std::string MorphedName(std::string_view name) {
  if (name == "World Geodetic System 1984 ensemble") {
    return "WGS_1984";
  }
  name = name.substr(0, name.find(" ensemble"));
  std::string morphed;
  for (const char c : name) {
    if (absl::ascii_isalnum(c) || (c & 0x80) != 0 || c == '+' || c == '-') {
      morphed += c;
    } else if (!morphed.empty() && morphed.back() != '_') {
      morphed += '_';
    }
  }
  while (!morphed.empty() && morphed.back() == '_') {
    morphed.pop_back();
  }
  return morphed;
}

class Wkt1Writer {
 public:
  std::string Write(const CoordinateSystem& system, const Parts& parts,
                    const tables::CompoundRow* compound) {
    if (compound) {
      _text.Open("COMPD_CS");
      _text.Quoted(tables::Text(compound->name));
    }
    if (parts.projected) {
      Projected(system, parts);
    } else {
      Geodetic(parts.Geodetic());
    }
    if (compound) {
      Vertical(tables::kVerticals[compound->vertical]);
      Authority("EPSG", compound->srid);
      _text.Close();
    }
    return _text.Take();
  }

 private:
  void Authority(std::string_view authority, uint32_t code) {
    _text.Open("AUTHORITY");
    _text.Quoted(authority);
    _text.Quoted(absl::StrCat(code));
    _text.Close();
  }

  void WriteUnit(const Unit& unit) {
    _text.Open("UNIT");
    _text.Quoted(unit.name);
    _text.Value(unit.factor);
    if (unit.code != 0) {
      Authority("EPSG", unit.code);
    }
    _text.Close();
  }

  void Axis(std::string_view name, std::string_view direction) {
    _text.Open("AXIS");
    _text.Quoted(name);
    _text.Word(direction);
    _text.Close();
  }

  void Geodetic(const tables::GeodeticRow& row) {
    const auto& datum = tables::kDatums[row.datum];
    const auto& ellipsoid = tables::kEllipsoids[datum.ellipsoid];
    const auto& meridian = tables::kMeridians[datum.meridian];
    const auto axes = AxesOf(row.axes);
    const bool is_geocentric = axes[0].direction == AxisDirection::GeocentricX;
    _text.Open(is_geocentric ? "GEOCCS" : "GEOGCS");
    _text.Quoted(tables::Text(row.name));
    _text.Open("DATUM");
    _text.Quoted(MorphedName(tables::Text(datum.name)));
    _text.Open("SPHEROID");
    _text.Quoted(tables::Text(ellipsoid.name));
    _text.Value(ellipsoid.radius);
    _text.Value(ellipsoid.inverse_flattening);
    Authority(ellipsoid.is_esri ? "ESRI" : "EPSG", ellipsoid.code);
    _text.Close();
    Authority(datum.is_esri ? "ESRI" : "EPSG", datum.code);
    _text.Close();
    _text.Open("PRIMEM");
    _text.Quoted(tables::Text(meridian.name));
    _text.Value(meridian.longitude * Unit::Of(meridian.unit).factor / kDegree);
    Authority(meridian.code > kLastOfEpsg ? "ESRI" : "EPSG", meridian.code);
    _text.Close();
    WriteUnit(Unit::Of(axes[0].unit));
    if (is_geocentric) {
      Axis("Geocentric X", "OTHER");
      Axis("Geocentric Y", "OTHER");
      Axis("Geocentric Z", "NORTH");
    }
    Authority(row.is_esri ? "ESRI" : "EPSG", row.srid);
    _text.Close();
  }

  static std::string_view ParameterName(uint16_t method,
                                        const tables::ParameterRow& parameter) {
    const bool from_centre = method == 9822 || method == 1119 ||
                             method == 9820 || method == 1027 ||
                             method == 1125 || method == 9832 || method == 1 ||
                             method == 14 || method == 20;
    switch (parameter.code) {
      case 1:
        return method == 37 ? "latitude_of_point_1" : "Latitude_Of_1st_Point";
      case 2:
        return method == 37 ? "longitude_of_point_1" : "Longitude_Of_1st_Point";
      case 3:
        return method == 37 ? "latitude_of_point_2" : "Latitude_Of_2nd_Point";
      case 4:
        return method == 37 ? "longitude_of_point_2" : "Longitude_Of_2nd_Point";
      case 5:
        return "satellite_height";
      case 6:
        return "XY_Plane_Rotation";
      case 7:
        return "Option";
      case 1036:
      case 8813:
        return "azimuth";
      case 8801:
      case 8821:
        return method == 9827 ? "standard_parallel_1"
               : from_centre  ? "latitude_of_center"
                              : "latitude_of_origin";
      case 8832:
        return "latitude_of_origin";
      case 8802:
      case 8822:
        return from_centre ? "longitude_of_center" : "central_meridian";
      case 8833:
        return method == 9819 || method == 1041 ? "longitude_of_center"
                                                : "central_meridian";
      case 8805:
      case 8815:
      case 8819:
        return "scale_factor";
      case 8806:
      case 8816:
      case 8826:
        return "false_easting";
      case 8807:
      case 8817:
      case 8827:
        return "false_northing";
      case 8811:
        return "latitude_of_center";
      case 8812:
        return "longitude_of_center";
      case 8814:
        return "rectified_grid_angle";
      case 8818:
        return "pseudo_standard_parallel_1";
      case 8823:
        return "standard_parallel_1";
      case 8824:
        return "standard_parallel_2";
      default:
        return tables::Text(parameter.name);
    }
  }

  void Parameter(std::string_view name, double value) {
    _text.Open("PARAMETER");
    _text.Quoted(name);
    _text.Value(value);
    _text.Close();
  }

  void Projected(const CoordinateSystem& system, const Parts& parts) {
    const auto& row = *parts.projected;
    const auto& conversion = parts.Conversion();
    const auto& method = tables::kMethods[conversion.method];
    const auto* known = ProjectionMethod::Find(method.code);
    const auto axes = AxesOf(row.axes);
    const auto unit = Unit::Of(axes[0].unit);
    const auto geodetic_unit = Unit::Of(AxesOf(parts.Geodetic().axes)[0].unit);
    const auto angle_unit = Unit::Of(conversion.angle_unit);
    const auto length_unit = Unit::Of(conversion.length_unit);
    constexpr uint16_t kMercator = 9804;
    constexpr uint16_t kWebMercator = 1024;
    const bool keeps_names = known && known->wkt1 == "*";
    _text.Open("PROJCS");
    _text.Quoted(tables::Text(row.name));
    Geodetic(parts.Geodetic());
    _text.Open("PROJECTION");
    _text.Quoted(
      method.code == kWebMercator ? "Mercator_1SP"
      : known && !keeps_names
        ? std::string{known->wkt1}
        : absl::StrReplaceAll(tables::Text(method.name), {{" ", "_"}}));
    _text.Close();
    for (uint8_t at = 0; at != method.parameters; ++at) {
      const auto& parameter =
        tables::kParameters[tables::kMethodParameters[method.first_parameter +
                                                      at]];
      auto value = tables::kValues[conversion.first_value + at];
      constexpr uint16_t kLatitude = 8801;
      constexpr uint16_t kLongitude = 8802;
      if (std::isnan(value) ||
          ((method.code == kMercator || method.code == kWebMercator) &&
           parameter.code == kLatitude)) {
        continue;
      }
      switch (ProjectionParameters::KindOf(parameter.code)) {
        case ProjectionParameters::Kind::Angle:
          if (angle_unit.code != geodetic_unit.code) {
            value *= angle_unit.factor / geodetic_unit.factor;
          }
          break;
        case ProjectionParameters::Kind::Length:
          if (length_unit.factor != unit.factor) {
            value *= length_unit.factor / unit.factor;
          }
          break;
        case ProjectionParameters::Kind::Scale:
          break;
      }
      Parameter(keeps_names ? tables::Text(parameter.name)
                            : ParameterName(method.code, parameter),
                value);
      if (method.code == kWebMercator && parameter.code == kLongitude) {
        Parameter("scale_factor", 1);
      }
    }
    WriteUnit(unit);
    if (axes[0].direction == AxisDirection::East &&
        axes[1].direction == AxisDirection::North) {
      Axis("Easting", "EAST");
      Axis("Northing", "NORTH");
    }
    if (method.code == kWebMercator) {
      _text.Open("EXTENSION");
      _text.Quoted("PROJ4");
      _text.Quoted(system.Text(CoordinateSystem::Format::Proj));
      _text.Close();
    }
    Authority(row.is_esri ? "ESRI" : "EPSG", row.srid);
    _text.Close();
  }

  void Vertical(const tables::VerticalRow& row) {
    const auto& axis = AxesOf(row.axes)[0];
    _text.Open("VERT_CS");
    _text.Quoted(tables::Text(row.name));
    _text.Open("VERT_DATUM");
    _text.Quoted(tables::Text(row.datum));
    _text.Word("2005");
    Authority("EPSG", row.datum_code);
    _text.Close();
    WriteUnit(Unit::Of(axis.unit));
    Axis(tables::Text(axis.name),
         axis.direction == AxisDirection::Down ? "DOWN" : "UP");
    Authority("EPSG", row.code);
    _text.Close();
  }

  WktText _text;
};

struct OgcSystem {
  uint32_t srid;
  std::string_view code;
};

constexpr OgcSystem kOgcSystems[] = {
  {4326, "CRS84"}, {4269, "CRS83"}, {4267, "CRS27"}};

std::string OgcName(std::string_view name, std::string_view ogc) {
  return ogc.empty() ? std::string{name} : absl::StrCat(name, " (", ogc, ")");
}

std::string_view DirectionName(AxisDirection direction) noexcept {
  switch (direction) {
    case AxisDirection::North:
      return "north";
    case AxisDirection::South:
      return "south";
    case AxisDirection::East:
      return "east";
    case AxisDirection::West:
      return "west";
    case AxisDirection::Up:
      return "up";
    case AxisDirection::Down:
      return "down";
    case AxisDirection::GeocentricX:
      return "geocentricX";
    case AxisDirection::GeocentricY:
      return "geocentricY";
    case AxisDirection::GeocentricZ:
      return "geocentricZ";
  }
}

class Wkt2Writer {
 public:
  explicit Wkt2Writer(std::string_view ogc = {}) noexcept : _ogc{ogc} {}

  std::string Write(const Parts& parts, const tables::CompoundRow* compound) {
    if (compound) {
      _text.Open("COMPOUNDCRS");
      _text.Quoted(tables::Text(compound->name));
    }
    if (parts.projected) {
      Projected(parts, !compound);
    } else {
      Geodetic(parts.Geodetic(), compound ? Role::Part : Role::Root);
    }
    if (compound) {
      Vertical(tables::kVerticals[compound->vertical]);
      Id("EPSG", compound->srid);
      _text.Close();
    }
    return _text.Take();
  }

 private:
  void Id(std::string_view authority, uint32_t code) {
    _text.Open("ID");
    _text.Quoted(authority);
    _text.Value(code);
    _text.Close();
  }

  void WriteUnit(std::string_view keyword, const Unit& unit) {
    _text.Open(keyword);
    _text.Quoted(unit.name);
    _text.Value(unit.factor);
    _text.Close();
  }

  void WriteDatum(const tables::DatumRow& datum) {
    const auto& ellipsoid = tables::kEllipsoids[datum.ellipsoid];
    if (datum.epoch != 0) {
      _text.Open("DYNAMIC");
      _text.Open("FRAMEEPOCH");
      _text.Value(datum.epoch);
      _text.Close();
      _text.Close();
    }
    _text.Open(datum.members == 0 ? "DATUM" : "ENSEMBLE");
    _text.Quoted(tables::Text(datum.name));
    for (uint8_t at = 0; at != datum.members; ++at) {
      _text.Open("MEMBER");
      _text.Quoted(
        tables::Text(tables::kMembers[datum.first_member + at].name));
      _text.Close();
    }
    _text.Open("ELLIPSOID");
    _text.Quoted(tables::Text(ellipsoid.name));
    _text.Value(ellipsoid.radius);
    _text.Value(ellipsoid.inverse_flattening);
    WriteUnit("LENGTHUNIT", {0, "metre", 1});
    _text.Close();
    if (datum.members != 0) {
      _text.Open("ENSEMBLEACCURACY");
      _text.Word(Accuracy(datum));
      _text.Close();
    }
    _text.Close();
  }

  enum class Role : uint8_t {
    Root,
    Base,
    Part,
  };

  void Geodetic(const tables::GeodeticRow& row, Role role) {
    const bool is_base = role == Role::Base;
    const auto& datum = tables::kDatums[row.datum];
    const auto& meridian = tables::kMeridians[datum.meridian];
    const bool is_geocentric =
      AxesOf(row.axes)[0].direction == AxisDirection::GeocentricX;
    _text.Open(is_base ? "BASEGEOGCRS" : is_geocentric ? "GEODCRS" : "GEOGCRS");
    _text.Quoted(OgcName(tables::Text(row.name), _ogc));
    WriteDatum(datum);
    _text.Open("PRIMEM");
    _text.Quoted(tables::Text(meridian.name));
    _text.Value(meridian.longitude);
    WriteUnit("ANGLEUNIT", Unit::Of(meridian.unit));
    _text.Close();
    if (!is_base) {
      Axes(is_geocentric ? "Cartesian" : "ellipsoidal", row.axes);
    }
    if (_ogc.empty()) {
      if (role != Role::Part) {
        Id(row.is_esri ? "ESRI" : "EPSG", row.srid);
      }
    } else {
      _text.Open("ID");
      _text.Quoted("OGC");
      _text.Quoted(_ogc);
      _text.Close();
    }
    _text.Close();
  }

  static std::string AxisName(const tables::AxisRow& axis, bool is_east_first) {
    const auto name = tables::Text(axis.name);
    const auto short_name = tables::Text(axis.abbreviation);
    const bool is_plain =
      (is_east_first && ((name == "Easting" && short_name == "E") ||
                         (name == "Northing" && short_name == "N"))) ||
      axis.direction >= AxisDirection::GeocentricX;
    if (is_plain) {
      return absl::StrCat("(", short_name, ")");
    }
    std::string written{name};
    if (!written.empty()) {
      written[0] = absl::ascii_tolower(written[0]);
    }
    return name == "Longitude" || name == "Latitude" || short_name.empty()
             ? written
             : absl::StrCat(written, " (", short_name, ")");
  }

  void Axes(std::string_view kind, uint8_t axes) {
    const auto rows = AxesOf(axes);
    _text.Open("CS");
    _text.Word(kind);
    _text.Value(static_cast<double>(rows.size()));
    _text.Close();
    for (size_t at = 0; at != rows.size(); ++at) {
      const auto& axis = rows[_ogc.empty() ? at : rows.size() - 1 - at];
      const auto unit = Unit::Of(axis.unit);
      _text.Open("AXIS");
      _text.Quoted(AxisName(axis, rows[0].direction == AxisDirection::East));
      _text.Word(DirectionName(axis.direction));
      if (axis.meridian != tables::kNoMeridian) {
        _text.Open("MERIDIAN");
        _text.Value(axis.meridian);
        WriteUnit("ANGLEUNIT", {0, "degree", kDegree});
        _text.Close();
      }
      if (rows.size() != 1) {
        _text.Open("ORDER");
        _text.Value(static_cast<double>(at + 1));
        _text.Close();
      }
      const bool is_angle =
        kind == "ellipsoidal" && axis.direction != AxisDirection::Up;
      WriteUnit(is_angle ? "ANGLEUNIT" : "LENGTHUNIT", unit);
      _text.Close();
    }
  }

  void Projected(const Parts& parts, bool is_root) {
    const auto& row = *parts.projected;
    const auto& conversion = parts.Conversion();
    const auto& method = tables::kMethods[conversion.method];
    constexpr uint16_t kFirstOfEpsg = 1000;
    _text.Open("PROJCRS");
    _text.Quoted(tables::Text(row.name));
    Geodetic(parts.Geodetic(), Role::Base);
    _text.Open("CONVERSION");
    _text.Quoted(tables::Text(conversion.name));
    _text.Open("METHOD");
    _text.Quoted(tables::Text(method.name));
    if (method.code >= kFirstOfEpsg) {
      Id("EPSG", method.code);
    }
    _text.Close();
    for (uint8_t at = 0; at != method.parameters; ++at) {
      const auto value = tables::kValues[conversion.first_value + at];
      if (std::isnan(value)) {
        continue;
      }
      const auto& parameter =
        tables::kParameters[tables::kMethodParameters[method.first_parameter +
                                                      at]];
      _text.Open("PARAMETER");
      _text.Quoted(tables::Text(parameter.name));
      _text.Value(value);
      switch (ProjectionParameters::KindOf(parameter.code)) {
        case ProjectionParameters::Kind::Angle:
          WriteUnit("ANGLEUNIT", Unit::Of(conversion.angle_unit));
          break;
        case ProjectionParameters::Kind::Length:
          WriteUnit("LENGTHUNIT", Unit::Of(conversion.length_unit));
          break;
        case ProjectionParameters::Kind::Scale:
          WriteUnit("SCALEUNIT", {0, "unity", 1});
          break;
      }
      if (parameter.code >= kFirstOfEpsg) {
        Id("EPSG", parameter.code);
      }
      _text.Close();
    }
    _text.Close();
    Axes("Cartesian", row.axes);
    if (is_root) {
      Id(row.is_esri ? "ESRI" : "EPSG", row.srid);
    }
    _text.Close();
  }

  void Vertical(const tables::VerticalRow& row) {
    _text.Open("VERTCRS");
    _text.Quoted(tables::Text(row.name));
    _text.Open("VDATUM");
    _text.Quoted(tables::Text(row.datum));
    _text.Close();
    Axes("vertical", row.axes);
    _text.Close();
  }

  std::string_view _ogc;
  WktText _text;
};

class ProjJsonWriter {
 public:
  explicit ProjJsonWriter(std::string_view ogc = {}) noexcept : _ogc{ogc} {}

  std::string Write(const Parts& parts, const tables::CompoundRow* compound) {
    if (compound) {
      _json.StartObject();
      Schema();
      Text("type", "CompoundCRS");
      Text("name", tables::Text(compound->name));
      Key("components");
      _json.StartArray();
    }
    if (parts.projected) {
      Projected(parts, !compound);
    } else {
      Geodetic(parts.Geodetic(), compound ? Role::Part : Role::Root);
    }
    if (compound) {
      _json.Comma();
      Vertical(tables::kVerticals[compound->vertical]);
      _json.EndArray();
      Id("EPSG", compound->srid);
      _json.EndObject();
    }
    return std::string{_json.View()};
  }

 private:
  void Key(std::string_view key) {
    if (!_json.View().ends_with('{')) {
      _json.Comma();
    }
    _json.AppendQuoted(key);
    _json.Colon();
  }

  void Text(std::string_view key, std::string_view text) {
    Key(key);
    _json.AppendQuoted(text);
  }

  void Value(std::string_view key, double value) {
    Key(key);
    _json.AppendRaw(Number(value));
  }

  void Schema() {
    Text("$schema", "https://proj.org/schemas/v0.7/projjson.schema.json");
  }

  void Id(std::string_view authority, uint32_t code) {
    Key("id");
    _json.StartObject();
    Text("authority", authority);
    Value("code", code);
    _json.EndObject();
  }

  void WriteUnit(std::string_view type, const Unit& unit) {
    Key("unit");
    if (unit.name == "degree" || unit.name == "metre" || unit.name == "unity") {
      _json.AppendQuoted(unit.name);
      return;
    }
    _json.StartObject();
    Text("type", type);
    Text("name", unit.name);
    Value("conversion_factor", unit.factor);
    _json.EndObject();
  }

  void WriteDatum(const tables::DatumRow& datum) {
    const auto& ellipsoid = tables::kEllipsoids[datum.ellipsoid];
    const auto& meridian = tables::kMeridians[datum.meridian];
    const bool is_ensemble = datum.members != 0;
    Key(is_ensemble ? "datum_ensemble" : "datum");
    _json.StartObject();
    if (!is_ensemble) {
      Text("type", datum.epoch != 0 ? "DynamicGeodeticReferenceFrame"
                                    : "GeodeticReferenceFrame");
    }
    Text("name", tables::Text(datum.name));
    if (is_ensemble) {
      Key("members");
      _json.StartArray();
      for (uint8_t at = 0; at != datum.members; ++at) {
        if (at != 0) {
          _json.Comma();
        }
        const auto& member = tables::kMembers[datum.first_member + at];
        _json.StartObject();
        Text("name", tables::Text(member.name));
        Id("EPSG", member.code);
        _json.EndObject();
      }
      _json.EndArray();
    } else if (datum.epoch != 0) {
      Value("frame_reference_epoch", datum.epoch);
    }
    Key("ellipsoid");
    _json.StartObject();
    Text("name", tables::Text(ellipsoid.name));
    if (ellipsoid.inverse_flattening == 0) {
      Value("radius", ellipsoid.radius);
    } else {
      Value("semi_major_axis", ellipsoid.radius);
      if (ellipsoid.polar_radius != 0) {
        Value("semi_minor_axis", ellipsoid.polar_radius);
      } else {
        Value("inverse_flattening", ellipsoid.inverse_flattening);
      }
    }
    _json.EndObject();
    if (is_ensemble) {
      Text("accuracy", Accuracy(datum));
      Id("EPSG", datum.code);
    } else if (meridian.longitude != 0) {
      Key("prime_meridian");
      _json.StartObject();
      Text("name", tables::Text(meridian.name));
      const auto unit = Unit::Of(meridian.unit);
      if (unit.code == kWrittenDegree) {
        Value("longitude", meridian.longitude);
      } else {
        Key("longitude");
        _json.StartObject();
        Value("value", meridian.longitude);
        WriteUnit("AngularUnit", unit);
        _json.EndObject();
      }
      _json.EndObject();
    }
    _json.EndObject();
  }

  void Axes(std::string_view kind, uint8_t axes) {
    Key("coordinate_system");
    _json.StartObject();
    Text("subtype", kind);
    Key("axis");
    _json.StartArray();
    const auto rows = AxesOf(axes);
    for (size_t at = 0; at != rows.size(); ++at) {
      const auto& axis = rows[_ogc.empty() ? at : rows.size() - 1 - at];
      if (at != 0) {
        _json.Comma();
      }
      _json.StartObject();
      Text("name", tables::Text(axis.name));
      Text("abbreviation", tables::Text(axis.abbreviation));
      Text("direction", DirectionName(axis.direction));
      if (axis.meridian != tables::kNoMeridian) {
        Key("meridian");
        _json.StartObject();
        Value("longitude", axis.meridian);
        _json.EndObject();
      }
      const bool is_angle =
        kind == "ellipsoidal" && axis.direction != AxisDirection::Up;
      WriteUnit(is_angle ? "AngularUnit" : "LinearUnit", Unit::Of(axis.unit));
      _json.EndObject();
    }
    _json.EndArray();
    _json.EndObject();
  }

  enum class Role : uint8_t {
    Root,
    Base,
    Part,
  };

  void Geodetic(const tables::GeodeticRow& row, Role role) {
    const bool is_geocentric =
      AxesOf(row.axes)[0].direction == AxisDirection::GeocentricX;
    _json.StartObject();
    if (role == Role::Root) {
      Schema();
    }
    Text("type", is_geocentric ? "GeodeticCRS" : "GeographicCRS");
    Text("name", OgcName(tables::Text(row.name), _ogc));
    WriteDatum(tables::kDatums[row.datum]);
    Axes(is_geocentric ? "Cartesian" : "ellipsoidal", row.axes);
    if (_ogc.empty()) {
      if (role != Role::Part) {
        Id(row.is_esri ? "ESRI" : "EPSG", row.srid);
      }
    } else {
      Key("id");
      _json.StartObject();
      Text("authority", "OGC");
      Text("code", _ogc);
      _json.EndObject();
    }
    _json.EndObject();
  }

  void Projected(const Parts& parts, bool is_root) {
    const auto& row = *parts.projected;
    const auto& conversion = parts.Conversion();
    const auto& method = tables::kMethods[conversion.method];
    constexpr uint16_t kFirstOfEpsg = 1000;
    _json.StartObject();
    if (is_root) {
      Schema();
    }
    Text("type", "ProjectedCRS");
    Text("name", tables::Text(row.name));
    Key("base_crs");
    Geodetic(parts.Geodetic(), Role::Base);
    Key("conversion");
    _json.StartObject();
    Text("name", tables::Text(conversion.name));
    Key("method");
    _json.StartObject();
    Text("name", tables::Text(method.name));
    if (method.code >= kFirstOfEpsg) {
      Id("EPSG", method.code);
    }
    _json.EndObject();
    Key("parameters");
    _json.StartArray();
    bool is_first = true;
    for (uint8_t at = 0; at != method.parameters; ++at) {
      const auto value = tables::kValues[conversion.first_value + at];
      if (std::isnan(value)) {
        continue;
      }
      const auto& parameter =
        tables::kParameters[tables::kMethodParameters[method.first_parameter +
                                                      at]];
      if (!is_first) {
        _json.Comma();
      }
      is_first = false;
      _json.StartObject();
      Text("name", tables::Text(parameter.name));
      Value("value", value);
      switch (ProjectionParameters::KindOf(parameter.code)) {
        case ProjectionParameters::Kind::Angle:
          WriteUnit("AngularUnit", Unit::Of(conversion.angle_unit));
          break;
        case ProjectionParameters::Kind::Length:
          WriteUnit("LinearUnit", Unit::Of(conversion.length_unit));
          break;
        case ProjectionParameters::Kind::Scale:
          WriteUnit("ScaleUnit", {0, "unity", 1});
          break;
      }
      if (parameter.code >= kFirstOfEpsg) {
        Id("EPSG", parameter.code);
      }
      _json.EndObject();
    }
    _json.EndArray();
    _json.EndObject();
    Axes("Cartesian", row.axes);
    if (is_root) {
      Id(row.is_esri ? "ESRI" : "EPSG", row.srid);
    }
    _json.EndObject();
  }

  void Vertical(const tables::VerticalRow& row) {
    _json.StartObject();
    Text("type", "VerticalCRS");
    Text("name", tables::Text(row.name));
    Key("datum");
    _json.StartObject();
    Text("type", "VerticalReferenceFrame");
    Text("name", tables::Text(row.datum));
    _json.EndObject();
    Axes("vertical", row.axes);
    _json.EndObject();
  }

  std::string_view _ogc;
  sdb::utils::JsonBuilder _json;
};

}  // namespace

std::string CoordinateSystem::Text(Format format) const {
  const auto* compound =
    _kind == Kind::Compound ? &tables::kCompounds[_row] : nullptr;
  const auto flat = Horizontal();
  const Parts parts{
    .projected =
      flat._kind == Kind::Projected ? &tables::kProjecteds[flat._row] : nullptr,
    .geodetic = flat._row,
  };
  switch (format) {
    case Format::Wkt1: {
      const auto* method =
        parts.projected ? ProjectionMethod::Find(
                            tables::kMethods[parts.Conversion().method].code)
                        : nullptr;
      if (flat._kind != Kind::Geographic3D &&
          !(method && method->wkt1.empty())) {
        return Wkt1Writer{}.Write(*this, parts, compound);
      }
      [[fallthrough]];
    }
    case Format::Wkt2:
      return Wkt2Writer{}.Write(parts, compound);
    case Format::ProjJson:
      return ProjJsonWriter{}.Write(parts, compound);
    case Format::Proj: {
      const auto spec = Spec();
      return spec ? WriteProjString(*spec) : std::string{};
    }
  }
}

std::optional<CoordinateSystem> CoordinateSystem::OfOgc(
  std::string_view code) noexcept {
  for (const auto& known : kOgcSystems) {
    if (absl::EqualsIgnoreCase(known.code, code)) {
      return Find(known.srid);
    }
  }
  return std::nullopt;
}

std::string_view CoordinateSystem::OgcCode() const noexcept {
  for (const auto& known : kOgcSystems) {
    if (_kind == Kind::Geographic && Srid() == known.srid) {
      return known.code;
    }
  }
  return {};
}

std::string CoordinateSystem::OgcText(Format format) const {
  const Parts parts{.geodetic = _row};
  switch (format) {
    case Format::Wkt2:
      return Wkt2Writer{OgcCode()}.Write(parts, nullptr);
    case Format::ProjJson:
      return ProjJsonWriter{OgcCode()}.Write(parts, nullptr);
    default:
      return Text(format);
  }
}

}  // namespace irs::geo
