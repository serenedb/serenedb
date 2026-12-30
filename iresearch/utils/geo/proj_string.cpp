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

#include "iresearch/utils/geo/proj_string.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <cmath>
#include <optional>
#include <system_error>
#include <vector>

#include "iresearch/utils/geo/coordinate_system.hpp"
#include "iresearch/utils/geo/projections/latitudes.hpp"

namespace irs::geo {
namespace {

using Kind = ProjectionSpec::Kind;

struct NamedEllipsoid {
  std::string_view name;
  double radius;
  double inverse_flattening;
  double polar_radius = 0;
};

constexpr NamedEllipsoid kEllipsoids[] = {
  {"MERIT", 6378137, 298.257},
  {"SGS85", 6378136, 298.257},
  {"GRS80", 6378137, 298.257222101},
  {"IAU76", 6378140, 298.257},
  {"airy", 6377563.396, 299.3249646},
  {"APL4.9", 6378137, 298.25},
  {"NWL9D", 6378145, 298.25},
  {"mod_airy", 6377340.189, 0, 6356034.446},
  {"andrae", 6377104.43, 300},
  {"danish", 6377019.2563, 300},
  {"aust_SA", 6378160, 298.25},
  {"GRS67", 6378160, 298.2471674270},
  {"GSK2011", 6378136.5, 298.2564151},
  {"bessel", 6377397.155, 299.1528128},
  {"bess_nam", 6377483.865, 299.1528128},
  {"clrk66", 6378206.4, 0, 6356583.8},
  {"clrk80", 6378249.145, 293.4663},
  {"clrk80ign", 6378249.2, 293.4660212936269},
  {"CPM", 6375738.7, 334.29},
  {"delmbr", 6376428, 311.5},
  {"engelis", 6378136.05, 298.2566},
  {"evrst30", 6377276.345, 300.8017},
  {"evrst48", 6377304.063, 300.8017},
  {"evrst56", 6377301.243, 300.8017},
  {"evrst69", 6377295.664, 300.8017},
  {"evrstSS", 6377298.556, 300.8017},
  {"fschr60", 6378166, 298.3},
  {"fschr60m", 6378155, 298.3},
  {"fschr68", 6378150, 298.3},
  {"helmert", 6378200, 298.3},
  {"hough", 6378270, 297},
  {"intl", 6378388, 297},
  {"krass", 6378245, 298.3},
  {"kaula", 6378163, 298.24},
  {"lerch", 6378139, 298.257},
  {"mprts", 6397300, 191},
  {"new_intl", 6378157.5, 0, 6356772.2},
  {"plessis", 6376523, 0, 6355863},
  {"PZ90", 6378136, 298.25784},
  {"SEasia", 6378155, 0, 6356773.3205},
  {"walbeck", 6376896, 0, 6355834.8467},
  {"WGS60", 6378165, 298.3},
  {"WGS66", 6378145, 298.25},
  {"WGS72", 6378135, 298.26},
  {"WGS84", 6378137, 298.257223563},
  {"sphere", 6370997, 0, 6370997},
};

struct NamedDatum {
  std::string_view name;
  std::string_view ellipsoid;
  uint32_t srid;
  std::array<double, 7> shift;
};

constexpr NamedDatum kDatums[] = {
  {"WGS84", "WGS84", 4326, {}},
  {"NAD83", "GRS80", 4269, {}},
  {"NAD27", "clrk66", 4267, {}},
  {"GGRS87", "GRS80", 0, {-199.87, 74.79, 246.62}},
  {"potsdam", "bessel", 0, {598.1, 73.7, 418.2, 0.202, 0.045, -2.455, 6.7}},
  {"carthage", "clrk80ign", 0, {-263, 6, 431}},
  {"hermannskogel",
   "bessel",
   0,
   {577.326, 90.129, 463.919, 5.137, 1.474, 5.297, 2.4232}},
  {"ire65",
   "mod_airy",
   0,
   {482.530, -130.596, 564.557, -1.042, -0.214, -0.631, 8.15}},
  {"nzgd49", "intl", 0, {59.47, -5.04, 187.44, 0.47, -0.1, 1.024, -4.5993}},
  {"OSGB36",
   "airy",
   0,
   {446.448, -125.157, 542.060, 0.1502, 0.2470, 0.8421, -20.4894}},
};

struct Named {
  std::string_view name;
  double value;
};

constexpr double Sexagesimal(double degrees, double minutes,
                             double seconds) noexcept {
  return degrees + minutes / 60 + seconds / 3600;
}

constexpr Named kMeridians[] = {
  {"greenwich", 0},
  {"lisbon", -Sexagesimal(9, 7, 54.862)},
  {"paris", Sexagesimal(2, 20, 14.025)},
  {"bogota", -Sexagesimal(74, 4, 51.3)},
  {"madrid", -Sexagesimal(3, 41, 16.58)},
  {"rome", Sexagesimal(12, 27, 8.4)},
  {"bern", Sexagesimal(7, 26, 22.5)},
  {"jakarta", Sexagesimal(106, 48, 27.79)},
  {"ferro", -Sexagesimal(17, 40, 0)},
  {"brussels", Sexagesimal(4, 22, 4.71)},
  {"stockholm", Sexagesimal(18, 3, 29.8)},
  {"athens", Sexagesimal(23, 42, 58.815)},
  {"oslo", Sexagesimal(10, 43, 22.5)},
  {"copenhagen", Sexagesimal(12, 34, 40.35)},
};

constexpr Named kUnits[] = {
  {"km", 1000},
  {"m", 1},
  {"dm", 0.1},
  {"cm", 0.01},
  {"mm", 0.001},
  {"kmi", 1852},
  {"in", 0.0254},
  {"ft", 0.3048},
  {"yd", 0.9144},
  {"mi", 1609.344},
  {"fath", 1.8288},
  {"ch", 20.1168},
  {"link", 0.201168},
  {"us-in", 100 / 3937.0},
  {"us-ft", 1200 / 3937.0},
  {"us-yd", 3600 / 3937.0},
  {"us-ch", 79200 / 3937.0},
  {"us-mi", 6336000 / 3937.0},
  {"ind-yd", 0.91439523},
  {"ind-ft", 0.30479841},
  {"ind-ch", 20.11669506},
};

constexpr double kWinkelParallel = 50.4597762521898;

struct NamedProjection {
  std::string_view name;
  Kind kind;
};

constexpr NamedProjection kProjections[] = {
  {"tmerc", Kind::TransverseMercator},
  {"etmerc", Kind::TransverseMercator},
  {"utm", Kind::TransverseMercator},
  {"merc", Kind::Mercator},
  {"webmerc", Kind::Mercator},
  {"lcc", Kind::LambertConic},
  {"aea", Kind::AlbersConic},
  {"leac", Kind::AlbersConic},
  {"laea", Kind::LambertAzimuthal},
  {"stere", Kind::Stereographic},
  {"ups", Kind::Stereographic},
  {"sterea", Kind::ObliqueStereographic},
  {"cea", Kind::CylindricalEqualArea},
  {"eqc", Kind::Equirectangular},
  {"cass", Kind::Cassini},
  {"omerc", Kind::ObliqueMercator},
  {"somerc", Kind::SwissMercator},
  {"labrd", Kind::LabordeMercator},
  {"krovak", Kind::Krovak},
  {"mod_krovak", Kind::Krovak},
  {"poly", Kind::Polyconic},
  {"bonne", Kind::Bonne},
  {"eqdc", Kind::EquidistantConic},
  {"lcca", Kind::LambertNearConformal},
  {"aeqd", Kind::AzimuthalEquidistant},
  {"ortho", Kind::Orthographic},
  {"gnom", Kind::Gnomonic},
  {"nsper", Kind::Perspective},
  {"tpers", Kind::Perspective},
  {"geos", Kind::Geostationary},
  {"tpeqd", Kind::TwoPointEquidistant},
  {"col_urban", Kind::ColombiaUrban},
  {"nzmg", Kind::NewZealandGrid},
  {"sinu", Kind::Sinusoidal},
  {"eqearth", Kind::EqualEarth},
  {"moll", Kind::Mollweide},
  {"wag4", Kind::Wagner4},
  {"wag5", Kind::Wagner5},
  {"wag7", Kind::Wagner7},
  {"eck1", Kind::Eckert1},
  {"eck2", Kind::Eckert2},
  {"eck3", Kind::Eckert3},
  {"eck4", Kind::Eckert4},
  {"eck5", Kind::Eckert5},
  {"eck6", Kind::Eckert6},
  {"wink1", Kind::Winkel1},
  {"wink2", Kind::Winkel2},
  {"wintri", Kind::WinkelTripel},
  {"aitoff", Kind::Aitoff},
  {"hammer", Kind::Hammer},
  {"robin", Kind::Robinson},
  {"natearth", Kind::NaturalEarth},
  {"natearth2", Kind::NaturalEarth2},
  {"patterson", Kind::Patterson},
  {"times", Kind::Times},
  {"gall", Kind::Gall},
  {"mill", Kind::Miller},
  {"comill", Kind::CompactMiller},
  {"vandg", Kind::VanDerGrinten},
  {"loxim", Kind::Loximuthal},
  {"crast", Kind::CrasterParabolic},
  {"qua_aut", Kind::QuarticAuthalic},
  {"mbtfpq", Kind::FlatPolarQuartic},
  {"igh", Kind::Goode},
  {"igh_o", Kind::GoodeOcean},
  {"adams_ws2", Kind::AdamsSquare},
  {"spilhaus", Kind::Spilhaus},
  {"tmerczoned", Kind::ZonedMercator},
  {"peirce_q", Kind::PeirceDiamond},
  {"longlat", Kind::LonLat},
  {"latlong", Kind::LonLat},
  {"lonlat", Kind::LonLat},
  {"latlon", Kind::LonLat},
  {"geocent", Kind::Geocentric},
};

struct NamedOrder {
  std::string_view name;
  AxisOrder order;
};

constexpr NamedOrder kOrders[] = {
  {"en", AxisOrder::EastNorth}, {"ne", AxisOrder::EastNorth},
  {"ws", AxisOrder::WestSouth}, {"sw", AxisOrder::SouthWest},
  {"wn", AxisOrder::WestNorth}, {"nw", AxisOrder::NorthWest},
  {"es", AxisOrder::EastSouth}, {"se", AxisOrder::SouthEast},
};

template<typename Rows>
const auto* FindNamed(const Rows& rows, std::string_view name) noexcept {
  const auto* found =
    absl::c_find_if(rows, [&](const auto& row) { return row.name == name; });
  return found == std::end(rows) ? nullptr : found;
}

std::optional<double> Number(std::string_view text) noexcept {
  double value;
  absl::ConsumePrefix(&text, "+");
  const auto [end, error] =
    fast_float::from_chars(text.data(), text.data() + text.size(), value);
  return error == std::errc{} && end == text.data() + text.size() &&
             std::isfinite(value)
           ? std::optional{value}
           : std::nullopt;
}

std::optional<double> Angle(std::string_view text) noexcept {
  if (const auto plain = Number(text)) {
    return plain;
  }
  double sign = 1;
  if (absl::ConsumePrefix(&text, "-")) {
    sign = -1;
  }
  if (!text.empty()) {
    const auto side = absl::ascii_toupper(text.back());
    if (side == 'W' || side == 'S') {
      sign = -sign;
    }
    if (side == 'W' || side == 'S' || side == 'E' || side == 'N') {
      text.remove_suffix(1);
    }
  }
  double degrees = 0;
  double scale = 1;
  for (const auto mark : {'d', '\'', '"'}) {
    if (text.empty()) {
      break;
    }
    const auto end = text.find(mark);
    const auto part = Number(text.substr(0, end));
    if (!part || *part < 0) {
      return std::nullopt;
    }
    degrees += *part * scale;
    scale /= 60;
    text =
      end == std::string_view::npos ? std::string_view{} : text.substr(end + 1);
  }
  return text.empty() ? std::optional{sign * degrees} : std::nullopt;
}

std::optional<double> Fraction(std::string_view text) noexcept {
  const auto slash = text.find('/');
  const auto above = Number(text.substr(0, slash));
  if (slash == std::string_view::npos || !above) {
    return above;
  }
  const auto below = Number(text.substr(slash + 1));
  return below && *below != 0 ? std::optional{*above / *below} : std::nullopt;
}

std::optional<AxisOrder> Axes(std::string_view axes) noexcept {
  if (axes.size() != 3 || axes[2] != 'u') {
    return std::nullopt;
  }
  const auto* found = FindNamed(kOrders, axes.substr(0, 2));
  return found ? std::optional{found->order} : std::nullopt;
}

using Failure = std::unexpected<std::string>;

class Reader {
 public:
  std::expected<ProjectionSpec, std::string> Read(std::string_view text);

 private:
  struct Word {
    std::string_view name;
    std::string_view value;
  };

  std::string Take(const Word& word);
  std::string TakeFigure(const Word& word);
  std::string TakeNumber(const Word& word);
  std::string Finish();

  void SetEllipsoid(const NamedEllipsoid& ellipsoid) noexcept {
    _radius = ellipsoid.radius;
    _flattening = ellipsoid.polar_radius != 0
                    ? 1 - ellipsoid.polar_radius / ellipsoid.radius
                    : 1 / ellipsoid.inverse_flattening;
  }

  ProjectionSpec _spec{.first_parallel = kNoPlace, .second_parallel = kNoPlace};
  std::string_view _projection;
  double _radius = 6378137;
  double _flattening = 1 / 298.257223563;
  std::optional<double> _centre;
  std::optional<double> _zone;
  std::optional<double> _scale;
  std::optional<double> _easting;
  std::optional<double> _northing;
  std::optional<double> _latitude;
  std::optional<double> _longitude;
  bool _is_south = false;
  bool _is_czech = false;
  bool _is_guam = false;
  bool _is_authalic = false;
};

std::string Reader::TakeFigure(const Word& word) {
  const auto& [name, value] = word;
  if (name == "ellps") {
    const auto* ellipsoid = FindNamed(kEllipsoids, value);
    if (!ellipsoid) {
      return absl::StrCat("the ellipsoid \"", value, "\" is not known");
    }
    SetEllipsoid(*ellipsoid);
    return {};
  }
  if (name == "datum") {
    const auto* datum = FindNamed(kDatums, value);
    if (!datum) {
      return absl::StrCat("the datum \"", value, "\" is not known");
    }
    SetEllipsoid(*FindNamed(kEllipsoids, datum->ellipsoid));
    if (datum->srid != 0) {
      _spec.datum.known = CoordinateSystem::Find(datum->srid)->GetDatum().known;
    } else {
      _spec.datum.own = DatumShift{.values = datum->shift};
    }
    return {};
  }
  if (name == "towgs84") {
    DatumShift shift;
    size_t at = 0;
    for (const auto part : absl::StrSplit(value, ',')) {
      const auto number = Number(part);
      if (!number || at == shift.values.size()) {
        return absl::StrCat("+towgs84=", value, " is not a shift");
      }
      shift.values[at++] = *number;
    }
    if (at != 3 && at != shift.values.size()) {
      return "+towgs84 takes three or seven numbers";
    }
    _spec.datum.own = shift;
    return {};
  }
  if (name == "nadgrids") {
    for (const auto grid : absl::StrSplit(value, ',')) {
      if (!grid.starts_with('@')) {
        return absl::StrCat("grid files such as ", grid, " are not supported");
      }
    }
    return {};
  }
  if (name == "pm") {
    const auto* meridian = FindNamed(kMeridians, value);
    const auto angle = meridian ? std::optional{meridian->value} : Angle(value);
    if (!angle) {
      return absl::StrCat("the prime meridian \"", value, "\" is not known");
    }
    _spec.datum.meridian = *angle;
    return {};
  }
  if (name == "R_A") {
    _is_authalic = true;
    return {};
  }
  const auto number = Number(value);
  if (!number) {
    return absl::StrCat("+", name, " takes a number, not \"", value, "\"");
  }
  if (name == "a") {
    _radius = *number;
  } else if (name == "R") {
    _radius = *number;
    _flattening = 0;
  } else if (name == "b") {
    _flattening = 1 - *number / _radius;
  } else if (name == "rf") {
    _flattening = *number == 0 ? 0 : 1 / *number;
  } else if (name == "f") {
    _flattening = *number;
  } else if (name == "es") {
    _flattening = 1 - std::sqrt(1 - *number);
  } else {
    _flattening = 1 - std::sqrt(1 - *number * *number);
  }
  return _radius > 0 && _flattening >= 0 && _flattening < 1
           ? std::string{}
           : absl::StrCat("+", name, "=", value, " makes no ellipsoid");
}

std::string Reader::TakeNumber(const Word& word) {
  const auto& [name, value] = word;
  const auto number = Angle(value);
  if (!number) {
    return absl::StrCat("+", name, " takes a number, not \"", value, "\"");
  }
  if (name == "lon_0") {
    _longitude = number;
  } else if (name == "lat_0") {
    _latitude = number;
  } else if (name == "lat_1") {
    _spec.first_parallel = *number;
  } else if (name == "lat_2") {
    _spec.second_parallel = *number;
  } else if (name == "lon_1") {
    _spec.first_longitude = *number;
  } else if (name == "lon_2") {
    _spec.second_longitude = *number;
  } else if (name == "lonc") {
    _centre = number;
  } else if (name == "lat_ts") {
    _spec.true_scale = number;
  } else if (name == "k" || name == "k_0") {
    _scale = number;
  } else if (name == "x_0") {
    _easting = number;
  } else if (name == "y_0") {
    _northing = number;
  } else if (name == "alpha" || name == "azi") {
    _spec.azimuth = number;
  } else if (name == "gamma" || name == "rot") {
    _spec.rectified = number;
  } else if (name == "tilt") {
    _spec.tilt = *number;
  } else if (name == "h" || name == "h_0") {
    _spec.height = *number;
  } else if (name == "zone") {
    _zone = number;
  } else if (name == "width") {
    _spec.zone_width = *number;
  } else {
    return absl::StrCat("+", name, " is not known");
  }
  return {};
}

std::string Reader::Take(const Word& word) {
  const auto& [name, value] = word;
  const auto is_one_of = [&](auto... names) {
    return ((name == names) || ...);
  };
  if (is_one_of("no_defs", "wktext", "over", "type", "vunits", "vto_meter",
                "title", "geoid_crs", "algo", "approx")) {
    return {};
  }
  if (name == "proj") {
    _projection = value;
  } else if (name == "south") {
    _is_south = true;
  } else if (name == "czech") {
    _is_czech = true;
  } else if (name == "guam") {
    _is_guam = true;
  } else if (is_one_of("no_uoff", "no_off", "hyperbolic")) {
    _spec.is_variant = true;
  } else if (name == "sweep") {
    _spec.is_variant = value == "x";
  } else if (name == "shape") {
    if (value != "square" && value != "diamond") {
      return absl::StrCat("the shape ", value, " is not supported");
    }
    _spec.is_variant = value == "square";
  } else if (name == "units") {
    const auto* unit = FindNamed(kUnits, value);
    if (!unit) {
      return absl::StrCat("the unit \"", value, "\" is not known");
    }
    _spec.unit = unit->value;
  } else if (name == "to_meter") {
    const auto factor = Fraction(value);
    if (!factor || *factor <= 0) {
      return absl::StrCat("+to_meter=", value, " is not a factor");
    }
    _spec.unit = *factor;
  } else if (name == "axis") {
    const auto axes = Axes(value);
    if (!axes) {
      return absl::StrCat("+axis=", value, " is not supported");
    }
    _spec.axes = *axes;
  } else if (is_one_of("ellps", "datum", "towgs84", "nadgrids", "pm", "R_A",
                       "a", "R", "b", "rf", "f", "es", "e")) {
    return TakeFigure(word);
  } else {
    return TakeNumber(word);
  }
  return {};
}

std::string Reader::Finish() {
  const auto* projection = FindNamed(kProjections, _projection);
  if (!projection) {
    return _projection.empty()
             ? "a PROJ string has to name a projection with +proj"
             : absl::StrCat("the projection \"", _projection,
                            "\" is not supported");
  }
  _spec.kind = projection->kind;
  if (_spec.kind == Kind::Krovak) {
    SetEllipsoid(*FindNamed(kEllipsoids, "bessel"));
  } else if (_spec.kind == Kind::NewZealandGrid) {
    SetEllipsoid(*FindNamed(kEllipsoids, "intl"));
  }
  _spec.datum.radius = _radius;
  _spec.datum.flattening = _flattening;
  _spec.radius = _radius;
  _spec.flattening = _flattening;
  _spec.has_height = _spec.kind == Kind::Geocentric;
  if (_is_authalic) {
    _spec.radius *= std::sqrt(Figure{_flattening}.PolarAuthalic() / 2);
    _spec.flattening = 0;
  }
  const bool has_first = !std::isnan(_spec.first_parallel);
  if (!has_first) {
    _spec.first_parallel =
      _spec.kind == Kind::WinkelTripel ? kWinkelParallel : 0;
  }
  if (std::isnan(_spec.second_parallel)) {
    _spec.second_parallel = _spec.first_parallel;
  }
  constexpr double kApart = 1e-10;
  switch (_spec.kind) {
    case Kind::LonLat:
      return {};
    case Kind::TransverseMercator:
      if (_projection == "utm") {
        const auto zone = _zone.value_or(std::clamp(
          std::floor((_longitude.value_or(0) + 180) / 6) + 1, 1.0, 60.0));
        if (zone < 1 || zone > 60 || zone != std::floor(zone)) {
          return "+zone takes a number from 1 to 60";
        }
        _longitude = 6 * zone - 183;
        _latitude = 0;
        _scale = 0.9996;
        _easting = 500000;
        _northing = _is_south ? 10000000 : 0;
      }
      break;
    case Kind::Mercator:
      if (_projection == "webmerc") {
        _spec.flattening = 0;
      }
      break;
    case Kind::AlbersConic:
      if (_projection == "leac") {
        _spec.second_parallel = _spec.first_parallel;
        _spec.first_parallel = _is_south ? -90 : 90;
      }
      break;
    case Kind::LambertConic:
      if (!_latitude) {
        _latitude = _spec.first_parallel;
      }
      break;
    case Kind::Stereographic:
      if (_projection == "ups") {
        _latitude = _is_south ? -90 : 90;
        _longitude = 0;
        _scale = 0.994;
        _easting = 2000000;
        _northing = 2000000;
        _spec.true_scale.reset();
      }
      break;
    case Kind::ObliqueMercator:
      _longitude = _spec.azimuth || _spec.rectified ? _centre.value_or(0) : 0;
      break;
    case Kind::TwoPointEquidistant:
      _longitude =
        _spec.first_longitude +
        std::remainder(_spec.second_longitude - _spec.first_longitude, 360) / 2;
      break;
    case Kind::Krovak:
      _latitude = _latitude.value_or(49.5);
      _longitude = _longitude.value_or(24 + 50.0 / 60);
      _scale = _scale.value_or(0.9999);
      _easting = -_easting.value_or(0);
      _northing = -_northing.value_or(0);
      _spec.azimuth.reset();
      _spec.first_parallel = 0;
      _spec.is_variant = _projection == "mod_krovak";
      if (_is_czech) {
        _spec.axes = AxisOrder::WestSouth;
      }
      break;
    case Kind::AzimuthalEquidistant:
      if (_is_guam) {
        _spec.kind = Kind::Guam;
      }
      break;
    case Kind::NewZealandGrid:
      _latitude = -41;
      _longitude = 173;
      _easting = 2510000;
      _northing = 6023150;
      break;
    case Kind::Spilhaus:
      _latitude = _latitude.value_or(-49.56371678);
      _longitude = _longitude.value_or(66.94970198);
      _spec.azimuth = _spec.azimuth.value_or(40.17823482);
      _spec.rectified = _spec.rectified.value_or(45);
      break;
    case Kind::PeirceDiamond:
      if (_spec.is_variant) {
        _spec.kind = Kind::PeirceSquare;
      }
      break;
    case Kind::Perspective:
    case Kind::Geostationary:
      if (_spec.height <= 0) {
        return absl::StrCat("+proj=", _projection, " needs a height +h");
      }
      break;
    default:
      break;
  }
  _spec.latitude = _latitude.value_or(0);
  if (IsConic(_spec) &&
      std::abs(_spec.first_parallel + _spec.second_parallel) < kApart) {
    return "+lat_1 and +lat_2 can't lie opposite of each other";
  }
  if ((_spec.kind == Kind::Bonne && _spec.first_parallel == 0) ||
      (_spec.kind == Kind::LambertNearConformal && _spec.latitude == 0)) {
    return absl::StrCat("+proj=", _projection,
                        " needs a parallel other than the equator");
  }
  if (_spec.kind == Kind::ObliqueMercator && std::abs(_spec.latitude) == 90) {
    return "+proj=omerc can't start at a pole";
  }
  _spec.longitude = _longitude.value_or(0);
  _spec.scale = _scale.value_or(1);
  _spec.easting = _easting.value_or(0);
  _spec.northing = _northing.value_or(0);
  return {};
}

std::expected<ProjectionSpec, std::string> Reader::Read(std::string_view text) {
  std::vector<Word> words;
  for (const auto part :
       absl::StrSplit(text, absl::ByAnyChar(" \t\r\n"), absl::SkipEmpty())) {
    std::string_view word = part;
    absl::ConsumePrefix(&word, "+");
    if (word.empty()) {
      continue;
    }
    const auto at = word.find('=');
    const auto value =
      at == std::string_view::npos ? std::string_view{} : word.substr(at + 1);
    const auto name = word.substr(0, at);
    if (name == "init") {
      const auto colon = value.find(':');
      const auto srid = Number(value.substr(colon + 1));
      const auto system =
        srid && *srid >= 0 && *srid <= 999999
          ? CoordinateSystem::Find(static_cast<uint32_t>(*srid))
          : std::nullopt;
      const auto spec = system ? system->Spec() : std::nullopt;
      return spec ? std::expected<ProjectionSpec, std::string>{*spec}
                  : Failure{absl::StrCat(value, " is not known")};
    }
    words.push_back({name, value});
  }
  const auto order = [](const Word& word) {
    return word.name == "datum" ? 0 : word.name == "ellps" ? 1 : 2;
  };
  absl::c_stable_sort(words, [&](const Word& left, const Word& right) {
    return order(left) < order(right);
  });
  for (const auto& word : words) {
    if (auto error = Take(word); !error.empty()) {
      return Failure{std::move(error)};
    }
  }
  if (auto error = Finish(); !error.empty()) {
    return Failure{std::move(error)};
  }
  return _spec;
}

class Writer {
 public:
  std::string Write(const ProjectionSpec& spec) {
    if (spec.kind == Kind::Mercator && spec.flattening == 0 &&
        spec.datum.flattening != 0) {
      return absl::StrCat(
        "+proj=merc +a=", Number(spec.radius), " +b=", Number(spec.radius),
        " +lat_ts=0 +lon_0=", Number(spec.longitude),
        " +x_0=", Number(spec.easting), " +y_0=", Number(spec.northing),
        " +k=1 +units=m +nadgrids=@null +wktext +no_defs");
    }
    Projection(spec);
    Datum(spec);
    if (spec.kind != Kind::LonLat) {
      const auto* unit = absl::c_find_if(kUnits, [&](const Named& named) {
        return std::abs(named.value / spec.unit - 1) < 1e-12;
      });
      if (unit != std::end(kUnits)) {
        Add("units", unit->name);
      } else {
        Add("to_meter", spec.unit);
      }
    }
    Add("no_defs");
    return std::move(_text);
  }

 private:
  static std::string Number(double value) {
    return absl::StrFormat("%.15g", value);
  }

  void Add(std::string_view name) {
    absl::StrAppend(&_text, _text.empty() ? "+" : " +", name);
  }
  void Add(std::string_view name, std::string_view value) {
    Add(name);
    absl::StrAppend(&_text, "=", value);
  }
  void Add(std::string_view name, double value) { Add(name, Number(value)); }

  void Origin(const ProjectionSpec& spec) {
    Add("lat_0", spec.latitude);
    Add("lon_0", spec.longitude);
  }

  void Projection(const ProjectionSpec& spec);
  void Datum(const ProjectionSpec& spec);

  std::string _text;
};

void Writer::Projection(const ProjectionSpec& spec) {
  const auto zone = (spec.longitude + 183) / 6;
  const bool is_utm = spec.kind == Kind::TransverseMercator &&
                      spec.latitude == 0 && spec.scale == 0.9996 &&
                      spec.easting == 500000 &&
                      (spec.northing == 0 || spec.northing == 10000000) &&
                      zone == std::floor(zone) && zone >= 1 && zone <= 60 &&
                      spec.axes == AxisOrder::EastNorth;
  if (is_utm) {
    Add("proj", "utm");
    Add("zone", zone);
    if (spec.northing != 0) {
      Add("south");
    }
    return;
  }
  const auto kind = spec.kind == Kind::Guam ? Kind::AzimuthalEquidistant
                    : spec.kind == Kind::PeirceSquare ? Kind::PeirceDiamond
                                                      : spec.kind;
  const auto* projection = absl::c_find_if(
    kProjections,
    [&](const NamedProjection& known) { return known.kind == kind; });
  Add("proj", spec.kind == Kind::Krovak && spec.is_variant ? "mod_krovak"
                                                           : projection->name);
  if (spec.kind == Kind::LonLat || spec.kind == Kind::Geocentric) {
    return;
  }
  for (const auto& [name, order] : kOrders) {
    if (order == spec.axes && order != AxisOrder::EastNorth) {
      Add("axis", absl::StrCat(name, "u"));
    }
  }
  const auto parallels = [&] {
    Add("lat_1", spec.first_parallel);
    if (spec.second_parallel != spec.first_parallel) {
      Add("lat_2", spec.second_parallel);
    }
  };
  const auto has_scale = [&](std::string_view name) {
    if (spec.true_scale) {
      Add("lat_ts", *spec.true_scale);
    } else {
      Add(name, spec.scale);
    }
  };
  switch (spec.kind) {
    case Kind::Mercator:
    case Kind::CylindricalEqualArea:
      Add("lon_0", spec.longitude);
      has_scale("k");
      break;
    case Kind::Equirectangular:
      Add("lat_ts", spec.true_scale.value_or(0));
      Origin(spec);
      break;
    case Kind::TransverseMercator:
    case Kind::ObliqueStereographic:
      Origin(spec);
      Add("k", spec.scale);
      break;
    case Kind::Stereographic:
      Origin(spec);
      has_scale("k");
      break;
    case Kind::SwissMercator:
    case Kind::LambertNearConformal:
      Origin(spec);
      Add("k_0", spec.scale);
      break;
    case Kind::ZonedMercator:
      Origin(spec);
      Add("width", spec.zone_width);
      Add("k_0", spec.scale);
      break;
    case Kind::LambertConic:
      Origin(spec);
      parallels();
      if (spec.scale != 1 || spec.first_parallel == spec.second_parallel) {
        Add("k_0", spec.scale);
      }
      break;
    case Kind::AlbersConic:
    case Kind::EquidistantConic:
      Origin(spec);
      parallels();
      break;
    case Kind::Bonne:
    case Kind::Loximuthal:
    case Kind::Winkel2:
    case Kind::WinkelTripel:
      Add("lon_0", spec.longitude);
      Add("lat_1", spec.first_parallel);
      break;
    case Kind::Winkel1:
      Add("lon_0", spec.longitude);
      Add("lat_ts", spec.true_scale.value_or(0));
      break;
    case Kind::ObliqueMercator:
      if (spec.is_variant) {
        Add("no_uoff");
      }
      Add("lat_0", spec.latitude);
      if (spec.azimuth || spec.rectified) {
        Add("lonc", spec.longitude);
        if (spec.azimuth) {
          Add("alpha", *spec.azimuth);
        }
        if (spec.rectified) {
          Add("gamma", *spec.rectified);
        }
      } else {
        Add("lat_1", spec.first_parallel);
        Add("lon_1", spec.first_longitude);
        Add("lat_2", spec.second_parallel);
        Add("lon_2", spec.second_longitude);
      }
      Add("k", spec.scale);
      break;
    case Kind::TwoPointEquidistant:
      Add("lat_1", spec.first_parallel);
      Add("lon_1", spec.first_longitude);
      Add("lat_2", spec.second_parallel);
      Add("lon_2", spec.second_longitude);
      break;
    case Kind::LabordeMercator:
      Origin(spec);
      Add("azi", spec.azimuth.value_or(0));
      Add("k", spec.scale);
      break;
    case Kind::Spilhaus:
      Origin(spec);
      Add("azi", spec.azimuth.value_or(0));
      Add("rot", spec.rectified.value_or(0));
      Add("k_0", spec.scale);
      break;
    case Kind::Krovak:
      Origin(spec);
      Add("k", spec.scale);
      Add("x_0", -spec.easting);
      Add("y_0", -spec.northing);
      return;
    case Kind::Cassini:
      if (spec.is_variant) {
        Add("hyperbolic");
      }
      Origin(spec);
      break;
    case Kind::Guam:
      Add("guam");
      Origin(spec);
      break;
    case Kind::Orthographic:
      Origin(spec);
      if (spec.azimuth) {
        Add("alpha", *spec.azimuth);
      }
      Add("k", spec.scale);
      break;
    case Kind::Perspective:
      Origin(spec);
      Add("h", spec.height);
      break;
    case Kind::Geostationary:
      Add("lon_0", spec.longitude);
      Add("h", spec.height);
      if (spec.is_variant) {
        Add("sweep", "x");
      }
      break;
    case Kind::ColombiaUrban:
      Origin(spec);
      Add("h_0", spec.height);
      break;
    case Kind::PeirceSquare:
    case Kind::PeirceDiamond:
      Add("shape", spec.kind == Kind::PeirceSquare ? "square" : "diamond");
      Origin(spec);
      Add("k_0", spec.scale);
      break;
    case Kind::LambertAzimuthal:
    case Kind::AzimuthalEquidistant:
    case Kind::Gnomonic:
    case Kind::Polyconic:
    case Kind::NewZealandGrid:
      Origin(spec);
      break;
    default:
      Add("lon_0", spec.longitude);
      break;
  }
  Add("x_0", spec.easting);
  Add("y_0", spec.northing);
}

void Writer::Datum(const ProjectionSpec& spec) {
  const auto& datum = spec.datum;
  if (spec.flattening == 0 && datum.flattening != 0) {
    Add(spec.radius == datum.radius ? "f=0" : "R_A");
  }
  const auto polar = datum.radius * (1 - datum.flattening);
  const auto* ellipsoid =
    absl::c_find_if(kEllipsoids, [&](const NamedEllipsoid& known) {
      constexpr double kSame = 1e-4;
      const auto known_polar =
        known.polar_radius != 0
          ? known.polar_radius
          : known.radius * (1 - 1 / known.inverse_flattening);
      return std::abs(known.radius - datum.radius) < kSame &&
             std::abs(known_polar - polar) < kSame;
    });
  if (datum.meridian == 0 && !datum.own) {
    for (const auto& known : kDatums) {
      if (known.srid != 0 && ellipsoid != std::end(kEllipsoids) &&
          ellipsoid->name == known.ellipsoid &&
          CoordinateSystem::Find(known.srid)->GetDatum().known.data() ==
            datum.known.data()) {
        Add("datum", known.name);
        return;
      }
    }
  }
  if (ellipsoid != std::end(kEllipsoids)) {
    Add("ellps", ellipsoid->name);
  } else if (datum.flattening == 0) {
    Add("R", datum.radius);
  } else {
    Add("a", datum.radius);
    Add("rf", 1 / datum.flattening);
  }
  if (datum.meridian != 0) {
    const auto* meridian = absl::c_find_if(kMeridians, [&](const Named& named) {
      return std::abs(named.value - datum.meridian) < 1e-8;
    });
    if (meridian != std::end(kMeridians)) {
      Add("pm", meridian->name);
    } else {
      Add("pm", datum.meridian);
    }
  }
  const auto* shift = datum.MainShift(spec.area);
  if (!shift) {
    if (ellipsoid != std::end(kEllipsoids) && ellipsoid->name == "GRS80") {
      Add("towgs84", "0,0,0,0,0,0,0");
    }
    return;
  }
  std::string values;
  for (const auto value : shift->values) {
    absl::StrAppend(&values, values.empty() ? "" : ",",
                    Number(shift->is_inverse && value != 0 ? -value : value));
  }
  Add("towgs84", values);
}

}  // namespace

std::expected<ProjectionSpec, std::string> ParseProjString(
  std::string_view text) {
  return Reader{}.Read(text);
}

std::string WriteProjString(const ProjectionSpec& spec) {
  return Writer{}.Write(spec);
}

}  // namespace irs::geo
