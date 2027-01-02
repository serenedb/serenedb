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

#include "iresearch/utils/geo/coordinate_system_reader.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <iterator>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/coordinate_system_tables.hpp"
#include "iresearch/utils/geo/proj_string.hpp"
#include "iresearch/utils/geo/projection_methods.hpp"
#include "iresearch/utils/geo/projections/latitudes.hpp"
#include "iresearch/utils/geo/wkt_tree.hpp"
#include "iresearch/utils/json/document.hpp"

namespace irs::geo {
namespace {

using Failure = std::unexpected<std::string>;

class Folded {
 public:
  explicit Folded(std::string_view text) noexcept : _text{text} {}

  int Next() noexcept {
    while (_at != _text.size()) {
      const char letter = _text[_at++];
      if (absl::ascii_isalnum(letter) || letter == '+') {
        return absl::ascii_tolower(letter);
      }
    }
    return 0;
  }

 private:
  std::string_view _text;
  size_t _at = 0;
};

int CompareFolded(std::string_view left, std::string_view right) noexcept {
  Folded ours{left};
  Folded theirs{right};
  while (true) {
    const int letter = ours.Next();
    if (const int difference = letter - theirs.Next();
        difference != 0 || letter == 0) {
      return difference;
    }
  }
}

struct NamedCode {
  std::string_view name;
  uint16_t code;
};

std::optional<uint16_t> FindCode(std::span<const NamedCode> codes,
                                 std::string_view name) noexcept {
  const auto* found = FindIf(codes, [&](const NamedCode& known) {
    return CompareFolded(known.name, name) == 0;
  });
  return found ? std::optional{found->code} : std::nullopt;
}

constexpr uint16_t kPlaneRotation = 6;
constexpr uint16_t kOption = 7;
constexpr uint16_t kScaleOfX = 60;
constexpr uint16_t kScaleOfY = 61;
constexpr uint16_t kSphereType = 62;

constexpr NamedCode kParameters[] = {
  {"latitude_of_origin", 8801},
  {"Latitude of natural origin", 8801},
  {"central_parallel", 8801},
  {"latitude_of_center", 8811},
  {"Latitude of projection centre", 8811},
  {"Latitude of false origin", 8821},
  {"Latitude of topocentric origin", 8834},
  {"central_meridian", 8802},
  {"Longitude of natural origin", 8802},
  {"longitude_of_center", 8812},
  {"Longitude of projection centre", 8812},
  {"Longitude of false origin", 8822},
  {"Longitude of origin", 8833},
  {"Longitude of topocentric origin", 8835},
  {"Initial longitude", 8830},
  {"Zone width", 8831},
  {"standard_parallel_1", 8823},
  {"Latitude of 1st standard parallel", 8823},
  {"standard_parallel_2", 8824},
  {"Latitude of 2nd standard parallel", 8824},
  {"Latitude of standard parallel", 8832},
  {"scale_factor", 8805},
  {"Scale factor at natural origin", 8805},
  {"Scale factor at projection centre", 8815},
  {"Scale factor on pseudo standard parallel", 8819},
  {"Ellipsoid scaling factor", 1038},
  {"false_easting", 8806},
  {"Easting at false origin", 8826},
  {"Easting at projection centre", 8816},
  {"false_northing", 8807},
  {"Northing at false origin", 8827},
  {"Northing at projection centre", 8817},
  {"azimuth", 8813},
  {"Azimuth at projection centre", 8813},
  {"Azimuth of initial line", 8813},
  {"Co-latitude of cone axis", 1036},
  {"rectified_grid_angle", 8814},
  {"Angle from Rectified to Skew Grid", 8814},
  {"pseudo_standard_parallel_1", 8818},
  {"Latitude of pseudo standard parallel", 8818},
  {"satellite_height", 5},
  {"height", 8840},
  {"Viewpoint height", 8840},
  {"Topocentric height", 8840},
  {"Projection plane origin height", 1039},
  {"Latitude of 1st point", 1},
  {"Longitude of 1st point", 2},
  {"Latitude of 2nd point", 3},
  {"Longitude of 2nd point", 4},
  {"Latitude_Of_Point_1", 1},
  {"Longitude_Of_Point_1", 2},
  {"Latitude_Of_Point_2", 3},
  {"Longitude_Of_Point_2", 4},
  {"XY_Plane_Rotation", kPlaneRotation},
  {"option", kOption},
  {"X_Scale", kScaleOfX},
  {"Y_Scale", kScaleOfY},
  {"Auxiliary_Sphere_Type", kSphereType},
};

constexpr uint16_t kConic = 60000;
constexpr uint16_t kPolar = 60001;
constexpr uint16_t kSwiss = 60002;
constexpr uint16_t kGoode = 60003;
constexpr uint16_t kBehrmann = 60004;
constexpr uint16_t kPeirce = 60005;
constexpr uint16_t kSweepX = 60006;
constexpr uint16_t kMercator = 60007;

constexpr NamedCode kMethods[] = {
  {"Lambert_Conformal_Conic", kConic},
  {"Albers", 9822},
  {"Mercator", 9805},
  {"Mercator_1SP", kMercator},
  {"Mercator_Variant_C", 9805},
  {"Mercator_Auxiliary_Sphere", 1024},
  {"Gauss_Kruger", 9807},
  {"Transverse_Mercator_Complex", 9807},
  {"Double_Stereographic", 9809},
  {"Polar_Stereographic", kPolar},
  {"Stereographic_North_Pole", 9829},
  {"Stereographic_South_Pole", 9829},
  {"Hotine_Oblique_Mercator_Azimuth_Natural_Origin", 9812},
  {"Hotine_Oblique_Mercator_Two_Point_Center", 37},
  {"Rectified_Skew_Orthomorphic_Natural_Origin", 9812},
  {"Rectified_Skew_Orthomorphic_Center", 9815},
  {"Swiss_Oblique_Cylindrical", kSwiss},
  {"Swiss_Oblique_Mercator", kSwiss},
  {"Cassini", 9806},
  {"Cylindrical_Equal_Area", 9835},
  {"Plate_Carree", 1028},
  {"Equidistant_Cylindrical_Ellipsoidal", 1028},
  {"Behrmann", kBehrmann},
  {"Van_der_Grinten_I", 22},
  {"Vertical_Near_Side_Perspective", 9838},
  {"Local", 1130},
  {"Orthographic", 9840},
  {"Goode_Homolosine", kGoode},
  {"Gnomonic_Ellipsoidal", 32},
  {"IGAC_Plano_Cartesiano", 1052},
  {"Peirce_Quincuncial", kPeirce},
  {"Geostationary Satellite (Sweep X)", kSweepX},
};

std::optional<uint16_t> FindMethod(std::string_view name) noexcept {
  if (const auto code = FindCode(kMethods, name)) {
    return code;
  }
  for (const auto& method : tables::kMethods) {
    if (CompareFolded(tables::Text(method.name), name) == 0) {
      return method.code;
    }
  }
  for (const auto& method : ProjectionMethod::All()) {
    if (method.wkt1.size() > 1 && CompareFolded(method.wkt1, name) == 0) {
      return method.code;
    }
  }
  return std::nullopt;
}

std::string_view PlainDatum(std::string_view name) noexcept {
  absl::ConsumePrefix(&name, "D_");
  absl::ConsumeSuffix(&name, " ensemble");
  return name;
}

const tables::GeodeticRow* SystemOf(uint16_t datum) noexcept {
  const tables::GeodeticRow* found = nullptr;
  for (const auto& row : tables::kGeodetics) {
    if (row.datum != datum) {
      continue;
    }
    if (!row.is_deprecated) {
      return &row;
    }
    if (!found) {
      found = &row;
    }
  }
  return found;
}

struct KnownDatum {
  uint16_t row;
  Datum datum;
};

std::optional<KnownDatum> FittingDatum(uint16_t row, double radius,
                                       double flattening) noexcept {
  constexpr double kMostMetres = 1;
  constexpr double kMostFlattening = 1e-8;
  const auto* system = SystemOf(row);
  SDB_ASSERT(system);
  const auto datum = CoordinateSystem::Find(system->srid)->GetDatum();
  return std::abs(datum.radius - radius) < kMostMetres &&
             std::abs(datum.flattening - flattening) < kMostFlattening
           ? std::optional{KnownDatum{row, datum}}
           : std::nullopt;
}

std::optional<KnownDatum> FindDatum(std::string_view name,
                                    std::string_view identifier, double radius,
                                    double flattening) noexcept {
  uint32_t code = 0;
  if (absl::ConsumePrefix(&identifier, "EPSG:") &&
      absl::SimpleAtoi(identifier, &code)) {
    if (const auto* found =
          FindIf(tables::kDatums, [&](const tables::DatumRow& datum) {
            return datum.code == code && !datum.is_esri;
          })) {
      return FittingDatum(static_cast<uint16_t>(found - tables::kDatums),
                          radius, flattening);
    }
  }
  name = PlainDatum(name);
  const auto compared = [&](const tables::DatumNameRow& row) {
    return CompareFolded(PlainDatum(tables::Text(row.name)), name);
  };
  const auto* end = std::end(tables::kDatumNames);
  for (const auto* at = absl::c_partition_point(
         tables::kDatumNames,
         [&](const tables::DatumNameRow& row) { return compared(row) < 0; });
       at != end && compared(*at) == 0; ++at) {
    if (const auto found = FittingDatum(at->datum, radius, flattening)) {
      return found;
    }
  }
  return std::nullopt;
}

double MetresPerUnit(double factor) noexcept {
  constexpr double kClose = 1e-8;
  const auto apart = [&](const tables::UnitRow& unit) {
    return std::abs(unit.factor - factor);
  };
  const auto* nearest = absl::c_min_element(
    tables::kUnits, [&](const auto& left, const auto& right) {
      return apart(left) < apart(right);
    });
  return apart(*nearest) < kClose * factor ? nearest->factor : factor;
}

struct Units {
  double angle = kRadian;
  double length = 1;
};

struct NamedValue {
  std::string_view name;
  double value;
  std::optional<double> factor;
};

bool IsClose(double left, double right, double most) noexcept {
  return std::abs(left - right) <= most;
}

bool IsSame(const ProjectionSpec& left, const ProjectionSpec& right) noexcept {
  constexpr double kDegrees = 1e-8;
  constexpr double kMetres = 1e-2;
  constexpr double kRatio = 1e-9;
  const auto is_close = [&](auto member, double most) {
    return IsClose(left.*member, right.*member, most);
  };
  const auto is_same_angle = [&](auto member) {
    return std::abs(std::remainder(
             (left.*member).value_or(0) - (right.*member).value_or(0), 360)) <=
           kDegrees;
  };
  using Spec = ProjectionSpec;
  return left.kind == right.kind && left.axes == right.axes &&
         left.is_variant == right.is_variant &&
         IsClose(left.unit / right.unit, 1, kRatio) &&
         IsClose(left.datum.meridian, right.datum.meridian, kDegrees) &&
         is_close(&Spec::angle_unit, kRatio) &&
         is_close(&Spec::radius, kMetres) &&
         is_close(&Spec::flattening, kRatio) &&
         is_close(&Spec::longitude, kDegrees) &&
         is_close(&Spec::latitude, kDegrees) &&
         ((is_close(&Spec::first_parallel, kDegrees) &&
           is_close(&Spec::second_parallel, kDegrees)) ||
          (IsConic(left) &&
           IsClose(left.first_parallel, right.second_parallel, kDegrees) &&
           IsClose(left.second_parallel, right.first_parallel, kDegrees))) &&
         is_close(&Spec::first_longitude, kDegrees) &&
         is_close(&Spec::second_longitude, kDegrees) &&
         is_same_angle(&Spec::true_scale) && is_same_angle(&Spec::azimuth) &&
         is_same_angle(&Spec::rectified) && is_close(&Spec::height, kMetres) &&
         is_close(&Spec::scale, kRatio) && is_close(&Spec::easting, kMetres) &&
         is_close(&Spec::northing, kMetres);
}

class Builder {
 public:
  void SetIdentifier(std::string_view identifier) {
    if (_identifier.empty()) {
      _identifier = identifier;
    }
  }

  void SetArea(double west, double south, double east, double north) noexcept {
    const auto hundredths = [](double degrees, double most) {
      return static_cast<int16_t>(
        std::lround(std::clamp(degrees, -most, most) * 100));
    };
    _area = {.west = hundredths(west, 180),
             .south = hundredths(south, 90),
             .east = hundredths(east, 180),
             .north = hundredths(north, 90)};
  }

  void SetName(std::string_view name) { _name = name; }

  void SetDatum(std::string_view name, std::string_view identifier) {
    _datum_name = name;
    _datum_identifier = identifier;
  }

  void SetEllipsoid(double radius, double inverse_flattening) noexcept {
    _has_ellipsoid = true;
    _datum.radius = radius;
    _datum.flattening = inverse_flattening == 0 ? 0 : 1 / inverse_flattening;
  }

  void SetPolarRadius(double radius) noexcept {
    _datum.flattening = 1 - radius / _datum.radius;
  }

  void SetMeridian(std::string_view name, double value,
                   double radians) noexcept {
    constexpr double kClose = 1e-6;
    _datum.meridian = value * DegreesPerUnit(radians);
    for (const auto& row : tables::kMeridians) {
      const auto known =
        row.longitude * DegreesPerUnit(tables::kUnits[row.unit].factor);
      if (CompareFolded(tables::Text(row.name), name) == 0 &&
          (std::abs(value - known) < kClose ||
           std::abs(_datum.meridian - known) < kClose)) {
        _datum.meridian = known;
      }
    }
  }

  void SetShift(const std::array<double, 7>& values) noexcept {
    _datum.own = DatumShift{.values = values};
    _is_shifted = true;
  }

  void SetShift(std::string_view method, std::span<const NamedValue> values);

  void SetGeocentric() noexcept { _is_geocentric = true; }
  void SetHeight() noexcept { _has_height = true; }
  void SetAngleUnit(double radians) noexcept { _angle_unit = radians; }
  void SetLengthUnit(double factor) noexcept { _length_unit = factor; }

  void AddAxis(std::string_view direction) {
    _axes += direction.empty() ? '-' : absl::ascii_tolower(direction[0]);
  }

  void SetMethod(std::string_view name, std::string_view identifier) {
    _is_projected = true;
    _method_name = name;
    _method = FindMethod(name);
    uint32_t code = 0;
    if (!_method && absl::ConsumePrefix(&identifier, "EPSG:") &&
        absl::SimpleAtoi(identifier, &code) && code <= 0xffff &&
        ProjectionMethod::Find(static_cast<uint16_t>(code))) {
      _method = static_cast<uint16_t>(code);
    }
  }

  void SetProjString(std::string_view text) {
    if (auto spec = ParseProjString(text)) {
      _written = std::move(*spec);
    }
  }

  void SetWebMercator() {
    SetDatum("WGS 84", "EPSG:6326");
    SetEllipsoid(6378137, 298.257223563);
    SetMethod("Popular Visualisation Pseudo Mercator", {});
  }

  void AddParameter(const NamedValue& parameter, const Units& units);

  void Fail(std::string problem) {
    if (_problem.empty()) {
      _problem = std::move(problem);
    }
  }

  WrittenSystem Finish() &&;

 private:
  using Kind = ProjectionParameters::Kind;

  struct Parameter {
    uint16_t code;
    double value;
  };

  std::optional<double> Find(uint16_t code) const noexcept {
    const auto* found = FindBy(_parameters, &Parameter::code, code);
    return found ? std::optional{found->value} : std::nullopt;
  }

  void Rename(uint16_t from, uint16_t to) noexcept {
    for (auto& parameter : _parameters) {
      if (parameter.code == from) {
        parameter.code = to;
      }
    }
  }

  uint16_t Resolve(uint16_t method);
  AxisOrder Axes(uint16_t method) const noexcept;
  std::expected<ProjectionSpec, std::string> Project();

  std::string _identifier;
  std::string _name;
  std::string _datum_name;
  std::string _datum_identifier;
  std::string _problem;
  std::string _method_name;
  std::string _axes;
  std::vector<Parameter> _parameters;
  std::optional<ProjectionSpec> _written;
  Datum _datum;
  double _angle_unit = kRadian;
  double _length_unit = 1;
  Area _area;
  std::optional<uint16_t> _method;
  bool _has_ellipsoid = false;
  bool _is_shifted = false;
  bool _is_projected = false;
  bool _is_geocentric = false;
  bool _has_height = false;
};

void Builder::SetShift(std::string_view method,
                       std::span<const NamedValue> values) {
  constexpr std::array<std::string_view, 7> kNames = {
    "X-axis translation", "Y-axis translation", "Z-axis translation",
    "X-axis rotation",    "Y-axis rotation",    "Z-axis rotation",
    "Scale difference"};
  constexpr size_t kFirstTurn = 3;
  constexpr size_t kScale = 6;
  constexpr double kSecond = kRadian / 3600;
  constexpr double kMillion = 1e6;
  constexpr double kClose = 1e-8;
  const bool is_frame = method.starts_with("Coordinate Frame");
  _is_shifted = true;
  if (!is_frame && !method.starts_with("Position Vector") &&
      !method.starts_with("Geocentric translations")) {
    return Fail(
      absl::StrCat("the transformation \"", method, "\" is not supported"));
  }
  std::array<double, 7> shift{};
  for (const auto& [name, value, factor] : values) {
    const auto at =
      static_cast<size_t>(absl::c_find(kNames, name) - kNames.begin());
    if (at < kFirstTurn) {
      shift[at] = value * factor.value_or(1);
    } else if (at < kScale) {
      const auto seconds = factor.value_or(kSecond) / kSecond;
      shift[at] = value * (std::abs(seconds - 1) < kClose ? 1 : seconds) *
                  (is_frame ? -1 : 1);
    } else if (at == kScale) {
      shift[at] = factor ? value * *factor * kMillion : (value - 1) * kMillion;
    }
  }
  SetShift(shift);
}

void Builder::AddParameter(const NamedValue& parameter, const Units& units) {
  const auto& [name, value, factor] = parameter;
  const auto code = FindCode(kParameters, name);
  if (!code) {
    if (value != 0) {
      Fail(absl::StrCat("the parameter \"", name, "\" is not known"));
    }
    return;
  }
  if (Find(*code)) {
    return;
  }
  const auto kind = *code >= kScaleOfX && *code <= kSphereType
                      ? Kind::Scale
                      : ProjectionParameters::KindOf(*code);
  const auto size = [&] {
    switch (kind) {
      case Kind::Angle:
        return DegreesPerUnit(factor.value_or(units.angle));
      case Kind::Length:
        return MetresPerUnit(factor.value_or(units.length));
      case Kind::Scale:
        return factor.value_or(1);
    }
  }();
  _parameters.push_back({*code, value * size});
}

uint16_t Builder::Resolve(uint16_t method) {
  constexpr uint16_t kUnsupported = 0;
  const auto is_pole = [](double latitude) {
    return std::abs(std::abs(latitude) - 90) < 1e-10;
  };
  switch (method) {
    case kConic: {
      if (Find(8824)) {
        return 9802;
      }
      const auto parallel = Find(8823);
      if (const auto origin = Find(8801); parallel && origin != parallel) {
        _parameters.push_back({8824, *parallel});
        return 9802;
      }
      [[fallthrough]];
    }
    case 9801:
    case 9827:
    case 9828:
      if (!Find(8801)) {
        Rename(8823, 8801);
      }
      return method == kConic ? 9801 : method;
    case kPolar: {
      const auto latitude = Find(8801).value_or(90);
      if (is_pole(latitude)) {
        return 9810;
      }
      if (Find(8805).value_or(1) != 1) {
        return kUnsupported;
      }
      Rename(8801, 8832);
      return 9829;
    }
    case 9829:
      Rename(8823, 8832);
      if (!Find(8832)) {
        Rename(8801, 8832);
      }
      return method;
    case kSwiss:
      _parameters.push_back({8813, 90});
      _parameters.push_back({8814, 90});
      return 9815;
    case 9812:
    case 9815:
      Rename(kPlaneRotation, 8814);
      if (!Find(8814)) {
        _parameters.push_back({8814, Find(8813).value_or(0)});
      }
      return method;
    case kBehrmann:
      _parameters.push_back({8823, 30});
      return 9835;
    case kGoode: {
      const auto option = Find(kOption).value_or(0);
      return option == 1 ? 30 : option == 2 ? 31 : kUnsupported;
    }
    case kPeirce:
      return Find(kOption).value_or(0) == 0 ? 38 : 39;
    case kSweepX:
      return 36;
    case 36:
      return Find(kOption).value_or(0) == 0 ? method : kUnsupported;
    case 1024:
      return Find(kSphereType).value_or(0) == 0 ? method : kUnsupported;
    case kMercator:
      if (Find(8801).value_or(0) == 0) {
        return 9804;
      }
      if (Find(8805).value_or(1) != 1) {
        return kUnsupported;
      }
      Rename(8801, 8823);
      return 9805;
    case 9805:
      return Find(8823) ? 9805 : 9804;
    case 1041:
    case 9819:
      if (!_axes.empty()) {
        return _axes.starts_with("sw") ? 9819 : 1041;
      }
      return Find(kScaleOfX) == 1 && Find(kPlaneRotation).value_or(0) == 0
               ? 9819
               : 1041;
    case 9840:
      return _datum_name.starts_with("D_") ? 34 : method;
    default:
      return method;
  }
}

AxisOrder Builder::Axes(uint16_t method) const noexcept {
  struct Order {
    std::string_view name;
    AxisOrder order;
  };
  constexpr Order kOrders[] = {
    {"ws", AxisOrder::WestSouth}, {"sw", AxisOrder::SouthWest},
    {"wn", AxisOrder::WestNorth}, {"nw", AxisOrder::NorthWest},
    {"es", AxisOrder::EastSouth}, {"se", AxisOrder::SouthEast},
  };
  for (const auto& [name, order] : kOrders) {
    if (_axes.starts_with(name)) {
      return order;
    }
  }
  if (!_axes.empty()) {
    return AxisOrder::EastNorth;
  }
  switch (method) {
    case 1042:
    case 9819:
    case 9828:
      return AxisOrder::SouthWest;
    case 9808:
      return AxisOrder::WestSouth;
    case 9826:
      return AxisOrder::WestNorth;
    default:
      return AxisOrder::EastNorth;
  }
}

std::expected<ProjectionSpec, std::string> Builder::Project() {
  if (!_problem.empty()) {
    return Failure{std::move(_problem)};
  }
  if (_written) {
    _written->datum = _datum;
    _written->area = _area;
    return *_written;
  }
  if (!_is_projected) {
    ProjectionSpec spec{.kind = _is_geocentric
                                  ? ProjectionSpec::Kind::Geocentric
                                  : ProjectionSpec::Kind::LonLat,
                        .datum = _datum,
                        .radius = _datum.radius,
                        .flattening = _datum.flattening,
                        .area = _area,
                        .has_height = _is_geocentric || _has_height};
    if (_is_geocentric) {
      spec.unit = MetresPerUnit(_length_unit);
    } else {
      spec.angle_unit = DegreesPerUnit(_angle_unit);
    }
    return spec;
  }
  const auto method = _method ? Resolve(*_method) : uint16_t{0};
  if (_parameters.size() > ProjectionParameters::kMost) {
    return Failure{absl::StrCat("no projection has more than ",
                                ProjectionParameters::kMost, " parameters")};
  }
  ProjectionParameters parameters;
  for (const auto& [code, value] : _parameters) {
    parameters.Set(code, value, 1, 1);
  }
  auto spec = parameters.Spec(method, _datum);
  if (!spec) {
    return Failure{
      absl::StrCat("the projection \"", _method_name, "\" is not supported")};
  }
  if (_method == kSweepX) {
    spec->is_variant = true;
  }
  if (const auto flaw = FlawOf(*spec); !flaw.empty()) {
    return Failure{std::string{flaw}};
  }
  spec->unit = MetresPerUnit(_length_unit);
  spec->axes = Axes(method);
  spec->area = _area;
  return *spec;
}

WrittenSystem Builder::Finish() && {
  WrittenSystem system;
  if (const auto known = FindDatum(_datum_name, _datum_identifier,
                                   _datum.radius, _datum.flattening)) {
    _datum.radius = known->datum.radius;
    _datum.flattening = known->datum.flattening;
    _datum.area = known->datum.area;
    _datum.known = known->datum.known;
    system.datum_row = known->row;
  }
  system.name = std::move(_name);
  system.identifier = std::move(_identifier);
  system.datum = _datum;
  system.datum_name = std::move(_datum_name);
  system.is_projected = _is_projected;
  system.is_north_first = _axes.starts_with("ne");
  system.spec = Project();
  const auto known =
    _is_shifted
      ? std::nullopt
      : CoordinateSystem::Find(CoordinateSystem::SridOf(system.identifier));
  const auto spec = known ? known->Spec() : std::nullopt;
  if (spec && _has_ellipsoid && system.spec) {
    auto written = *system.spec;
    if (_axes.empty()) {
      written.axes = spec->axes;
    }
    system.contradicts_identifier = !IsSame(written, *spec);
  }
  if (system.contradicts_identifier) {
    return system;
  }
  system.known = known;
  if (spec) {
    system.datum = spec->datum;
    system.spec = *spec;
  }
  return system;
}

class WktReader {
 public:
  std::expected<WrittenSystem, std::string> Read(const WktNode& root) {
    const auto* system = &root;
    while (system->Child("SOURCECRS") || IsCompound(*system)) {
      if (IsCompound(*system)) {
        _builder.SetIdentifier(system->Identifier());
        system = FirstSystem(*system);
      } else {
        ReadShift(*system);
        system = FirstSystem(*system->Child("SOURCECRS"));
      }
      if (!system) {
        return Failure{"it names no coordinate system"};
      }
    }
    _builder.SetIdentifier(system->Identifier());
    _builder.SetName(system->TextAt(0));
    if (system->Is("PROJCS") || system->Is("PROJCRS") ||
        system->Is("PROJECTEDCRS")) {
      ReadProjected(*system);
    } else if (system->Is("GEOGCS") || system->Is("GEOCCS") ||
               system->Is("GEOGCRS") || system->Is("GEOGRAPHICCRS") ||
               system->Is("GEODCRS") || system->Is("GEODETICCRS")) {
      ReadGeodetic(*system);
    } else {
      return Failure{absl::StrCat("a system of the kind ",
                                  system->text.substr(0, 40),
                                  " is not supported")};
    }
    ReadArea(*system);
    return std::move(_builder).Finish();
  }

 private:
  static bool IsCompound(const WktNode& node) noexcept {
    return node.Is("COMPD_CS") || node.Is("COMPOUNDCRS");
  }

  static const WktNode* FirstSystem(const WktNode& node) noexcept {
    return FindBy(node.children, &WktNode::kind, WktNode::Kind::Keyword);
  }

  static std::optional<double> FactorOf(const WktNode& node) noexcept {
    const auto* unit =
      node.Child("ANGLEUNIT", "LENGTHUNIT", "SCALEUNIT", "UNIT");
    const auto factor = unit ? unit->NumberAt(1) : 0;
    return factor > 0 ? std::optional{factor} : std::nullopt;
  }

  void ReadShift(const WktNode& node) {
    const auto* change = node.Child("ABRIDGEDTRANSFORMATION");
    const auto* method = change ? change->Child("METHOD") : nullptr;
    if (!method) {
      return _builder.Fail("a BOUNDCRS needs a transformation");
    }
    std::vector<NamedValue> values;
    for (const auto& child : change->children) {
      if (child.Is("PARAMETER")) {
        values.push_back({child.TextAt(0), child.NumberAt(1), FactorOf(child)});
      }
    }
    _builder.SetShift(method->TextAt(0), values);
  }

  void ReadArea(const WktNode& node) {
    const auto* usage = node.Child("USAGE");
    const auto* box = (usage ? *usage : node).Child("BBOX");
    if (box && box->children.size() == 4) {
      _builder.SetArea(box->NumberAt(1), box->NumberAt(0), box->NumberAt(3),
                       box->NumberAt(2));
    }
  }

  void ReadDatum(const WktNode& node) {
    _builder.SetDatum(node.TextAt(0), node.Identifier());
    if (const auto* ellipsoid = node.Child("SPHEROID", "ELLIPSOID")) {
      if (const auto radius =
            ellipsoid->NumberAt(1) * FactorOf(*ellipsoid).value_or(1);
          radius > 0) {
        _builder.SetEllipsoid(radius, ellipsoid->NumberAt(2));
      }
    }
    if (const auto* shift = node.Child("TOWGS84")) {
      std::array<double, 7> values;
      for (size_t at = 0; at != values.size(); ++at) {
        values[at] = shift->NumberAt(at);
      }
      _builder.SetShift(values);
    }
  }

  double ReadGeodetic(const WktNode& node) {
    const auto* system = node.Child("CS");
    const auto* kind = system ? FirstSystem(*system) : nullptr;
    const bool is_geocentric =
      node.Is("GEOCCS") || (kind && kind->Is("Cartesian"));
    if (kind && kind->Is("spherical")) {
      _builder.Fail("planetocentric latitudes are not supported");
    }
    const auto* axis = node.Child("AXIS");
    const auto unit =
      FactorOf(node).value_or((axis ? FactorOf(*axis) : std::nullopt)
                                .value_or(is_geocentric ? 1 : kRadian));
    if (is_geocentric) {
      _builder.SetGeocentric();
      _builder.SetLengthUnit(unit);
    } else {
      _builder.SetAngleUnit(unit);
      if (system && system->NumberAt(1) == 3) {
        _builder.SetHeight();
      }
    }
    if (const auto* datum =
          node.Child("DATUM", "GEODETICDATUM", "TRF", "ENSEMBLE")) {
      ReadDatum(*datum);
    }
    const auto angle = is_geocentric ? kRadian : unit;
    if (const auto* meridian = node.Child("PRIMEM", "PRIMEMERIDIAN")) {
      _builder.SetMeridian(meridian->TextAt(0), meridian->NumberAt(1),
                           FactorOf(*meridian).value_or(angle));
    }
    return angle;
  }

  void ReadConversion(const WktNode& node, const Units& units) {
    if (const auto* method = node.Child("PROJECTION", "METHOD")) {
      _builder.SetMethod(method->TextAt(0), method->Identifier());
    } else {
      _builder.Fail("it names no projection");
    }
    for (const auto& child : node.children) {
      if (child.Is("PARAMETER")) {
        _builder.AddParameter(
          {child.TextAt(0), child.NumberAt(1), FactorOf(child)}, units);
      }
    }
  }

  void ReadProjected(const WktNode& node) {
    Units units;
    if (const auto* base = node.Child("GEOGCS", "BASEGEOGCRS", "BASEGEODCRS")) {
      units.angle = ReadGeodetic(*base);
    }
    const auto* axis = node.Child("AXIS");
    units.length = FactorOf(node).value_or(
      (axis ? FactorOf(*axis) : std::nullopt).value_or(1));
    _builder.SetLengthUnit(units.length);
    for (const auto& child : node.children) {
      if (child.Is("AXIS") && child.children.size() > 1) {
        _builder.AddAxis(child.children[1].text);
      }
    }
    if (const auto name = node.TextAt(0);
        CompareFolded(name, "WGS_1984_Web_Mercator") == 0 ||
        CompareFolded(name, "WGS_84_Pseudo_Mercator") == 0) {
      return _builder.SetWebMercator();
    }
    if (const auto* conversion = node.Child("CONVERSION")) {
      return ReadConversion(*conversion, {});
    }
    ReadConversion(node, units);
    if (const auto* extension = node.Child("EXTENSION");
        extension && extension->TextAt(0) == "PROJ4") {
      _builder.SetProjString(extension->TextAt(1));
    }
  }

  Builder _builder;
};

class JsonReader {
 public:
  using Node = duckdb::JSONNode;

  std::expected<WrittenSystem, std::string> Read(const Node& root) {
    const auto* system = &root;
    while (true) {
      const auto type = TextOf(*system, "type");
      if (absl::EqualsIgnoreCase(type, "BoundCRS")) {
        ReadShift(Member(*system, "transformation"));
        system = system->Get("source_crs");
      } else if (absl::EqualsIgnoreCase(type, "CompoundCRS")) {
        SetIdentifier(*system);
        const auto* parts = system->Get("components");
        system = parts ? parts->Get(duckdb::idx_t{0}) : nullptr;
      } else {
        break;
      }
      if (!system) {
        return Failure{"it names no coordinate system"};
      }
    }
    SetIdentifier(*system);
    _builder.SetName(TextOf(*system, "name"));
    const auto type = TextOf(*system, "type");
    if (absl::EqualsIgnoreCase(type, "ProjectedCRS")) {
      ReadGeodetic(Member(*system, "base_crs"));
      ReadConversion(Member(*system, "conversion"));
      ReadAxes(*system, true);
    } else if (absl::EqualsIgnoreCase(type, "GeographicCRS") ||
               absl::EqualsIgnoreCase(type, "GeodeticCRS")) {
      ReadGeodetic(*system);
      const auto kind = TextOf(Member(*system, "coordinate_system"), "subtype");
      const bool is_geocentric = absl::EqualsIgnoreCase(kind, "Cartesian");
      if (is_geocentric) {
        _builder.SetGeocentric();
      } else if (absl::EqualsIgnoreCase(kind, "spherical")) {
        _builder.Fail("planetocentric latitudes are not supported");
      }
      ReadAxes(*system, is_geocentric);
    } else {
      return Failure{absl::StrCat("a system of the type ", type.substr(0, 40),
                                  " is not supported")};
    }
    ReadArea(*system);
    return std::move(_builder).Finish();
  }

 private:
  static const Node& Member(const Node& node, std::string_view key) noexcept {
    static constexpr Node kNothing{.type = duckdb::JSONValueType::JSON_NULL,
                                   .boolean = false,
                                   .size = 0,
                                   .unsigned_integer = 0};
    const auto* found = node.Get(key);
    return found ? *found : kNothing;
  }

  static std::string_view TextOf(const Node& node,
                                 std::string_view key) noexcept {
    const auto& found = Member(node, key);
    return found.type == duckdb::JSONValueType::STRING ? found.GetString()
                                                       : std::string_view{};
  }

  static double NumberOf(const Node& node, std::string_view key) noexcept {
    const auto& found = Member(node, key);
    const auto number = found.IsNumber() ? found.GetNumber() : 0;
    return std::isfinite(number) ? number : 0;
  }

  static std::string IdentifierOf(const Node& node) {
    const auto& id = Member(node, "id");
    const auto authority = TextOf(id, "authority");
    if (authority.empty()) {
      return {};
    }
    const auto& code = Member(id, "code");
    return code.IsUnsignedInteger()
             ? absl::StrCat(authority, ":", code.unsigned_integer)
             : absl::StrCat(authority, ":", TextOf(id, "code"));
  }

  void SetIdentifier(const Node& system) {
    _builder.SetIdentifier(IdentifierOf(system));
  }

  static std::optional<double> FactorOf(const Node& unit) noexcept {
    if (unit.type == duckdb::JSONValueType::STRING) {
      return unit.GetString() == "degree" ? kRadian : 1;
    }
    const auto factor = NumberOf(unit, "conversion_factor");
    return factor > 0 ? std::optional{factor} : std::nullopt;
  }

  static double LengthOf(const Node& node, std::string_view key) noexcept {
    const auto& found = Member(node, key);
    return found.type == duckdb::JSONValueType::OBJECT
             ? NumberOf(found, "value") *
                 FactorOf(Member(found, "unit")).value_or(1)
             : NumberOf(node, key);
  }

  static std::vector<NamedValue> ValuesOf(const Node& operation) {
    std::vector<NamedValue> values;
    const auto& parameters = Member(operation, "parameters");
    if (parameters.type == duckdb::JSONValueType::ARRAY) {
      for (const auto& parameter : parameters.Elements()) {
        values.push_back({TextOf(parameter, "name"),
                          NumberOf(parameter, "value"),
                          FactorOf(Member(parameter, "unit"))});
      }
    }
    return values;
  }

  void ReadShift(const Node& transformation) {
    _builder.SetShift(TextOf(Member(transformation, "method"), "name"),
                      ValuesOf(transformation));
  }

  void ReadGeodetic(const Node& system) {
    const auto* datum = system.Get("datum");
    if (!datum) {
      datum = &Member(system, "datum_ensemble");
    }
    _builder.SetDatum(TextOf(*datum, "name"), IdentifierOf(*datum));
    const auto& ellipsoid = Member(*datum, "ellipsoid");
    if (const auto radius = LengthOf(ellipsoid, "radius"); radius > 0) {
      _builder.SetEllipsoid(radius, 0);
    } else if (const auto axis = LengthOf(ellipsoid, "semi_major_axis");
               axis > 0) {
      _builder.SetEllipsoid(axis, NumberOf(ellipsoid, "inverse_flattening"));
      if (const auto polar = LengthOf(ellipsoid, "semi_minor_axis");
          polar > 0) {
        _builder.SetPolarRadius(polar);
      }
    }
    const auto& meridian = Member(*datum, "prime_meridian");
    const auto& longitude = Member(meridian, "longitude");
    if (longitude.type == duckdb::JSONValueType::OBJECT) {
      _builder.SetMeridian(
        TextOf(meridian, "name"), NumberOf(longitude, "value"),
        FactorOf(Member(longitude, "unit")).value_or(kRadian));
    } else {
      _builder.SetMeridian(TextOf(meridian, "name"),
                           NumberOf(meridian, "longitude"), kRadian);
    }
  }

  void ReadConversion(const Node& conversion) {
    const auto& method = Member(conversion, "method");
    _builder.SetMethod(TextOf(method, "name"), IdentifierOf(method));
    for (const auto& value : ValuesOf(conversion)) {
      _builder.AddParameter(value, {});
    }
  }

  void ReadAxes(const Node& system, bool is_cartesian) {
    const auto& axes = Member(Member(system, "coordinate_system"), "axis");
    if (axes.type != duckdb::JSONValueType::ARRAY) {
      return;
    }
    bool is_first = true;
    for (const auto& axis : axes.Elements()) {
      const auto factor = FactorOf(Member(axis, "unit"));
      if (is_cartesian) {
        _builder.AddAxis(TextOf(axis, "direction"));
      }
      if (std::exchange(is_first, false) && factor) {
        if (is_cartesian) {
          _builder.SetLengthUnit(*factor);
        } else {
          _builder.SetAngleUnit(*factor);
        }
      }
    }
    if (!is_cartesian && axes.size == 3) {
      _builder.SetHeight();
    }
  }

  void ReadArea(const Node& system) {
    const auto* box = system.Get("bbox");
    if (!box) {
      const auto& usages = Member(system, "usages");
      const auto* usage = usages.type == duckdb::JSONValueType::ARRAY
                            ? usages.Get(duckdb::idx_t{0})
                            : nullptr;
      box = usage ? usage->Get("bbox") : nullptr;
    }
    if (box) {
      _builder.SetArea(
        NumberOf(*box, "west_longitude"), NumberOf(*box, "south_latitude"),
        NumberOf(*box, "east_longitude"), NumberOf(*box, "north_latitude"));
    }
  }

  Builder _builder;
};

class Search {
 public:
  Search(const WrittenSystem& written, uint16_t datum) noexcept
    : _written{written},
      _spec{*written.spec},
      _datum{tables::kDatums[datum]},
      _row{datum} {
    const auto compared = [&](const tables::TwinRow& row) {
      return CompareFolded(tables::Text(row.name), written.name);
    };
    const auto* end = std::end(tables::kTwins);
    const auto* twin = absl::c_partition_point(
      tables::kTwins,
      [&](const tables::TwinRow& row) { return compared(row) < 0; });
    if (twin != end && compared(*twin) == 0) {
      _twin = twin->srid;
    }
  }

  std::optional<CoordinateSystem> Find() {
    if (_written.is_projected) {
      for (const auto& row : tables::kProjecteds) {
        Consider(row, tables::kGeodetics[row.base]);
      }
    } else {
      for (const auto& row : tables::kGeodetics) {
        Consider(row, row);
      }
    }
    return _found;
  }

 private:
  static constexpr uint32_t kIsEsri = 1;
  static constexpr uint32_t kIsOtherOrder = 2;
  static constexpr uint32_t kIsRealization = 4;
  static constexpr uint32_t kIsNameless = 8;
  static constexpr uint32_t kIsDeprecated = 16;
  static constexpr uint32_t kIsAnother = 32;

  uint32_t RankOf(const tables::GeodeticRow& row) const noexcept {
    const auto& other = tables::kDatums[row.datum];
    auto name = tables::Text(other.name);
    if (row.datum == _row ||
        CompareFolded(PlainDatum(name), PlainDatum(_written.datum_name)) == 0 ||
        (_spec.datum.meridian != 0 &&
         absl::ConsumePrefix(&name, tables::Text(_datum.name)) &&
         CompareFolded(
           name, tables::Text(tables::kMeridians[other.meridian].name)) == 0)) {
      return 0;
    }
    constexpr uint32_t kEurope = 6258;
    return _datum.code == kEurope &&
               tables::Text(row.name).starts_with("ETRS89-")
             ? kIsRealization
             : kIsAnother;
  }

  void Consider(const auto& row, const tables::GeodeticRow& base) {
    auto rank = RankOf(base) | (row.is_esri ? kIsEsri : 0) |
                (row.is_deprecated ? kIsDeprecated : 0) | kIsNameless;
    if (row.srid == _twin ||
        CompareFolded(tables::Text(row.name), _written.name) == 0) {
      rank &= ~kIsNameless;
    }
    if (rank >= _rank) {
      return;
    }
    const auto system = CoordinateSystem::Find(row.srid);
    if (_written.is_projected &&
        system->IsNorthFirst() != _written.is_north_first) {
      rank |= kIsOtherOrder;
    }
    const auto known = rank < _rank ? system->Spec() : std::nullopt;
    if (known && known->has_height == _spec.has_height &&
        IsSame(_spec, *known)) {
      _found = system;
      _rank = rank;
    }
  }

  const WrittenSystem& _written;
  const ProjectionSpec& _spec;
  const tables::DatumRow& _datum;
  uint32_t _twin = 0;
  uint32_t _rank = kIsAnother;
  uint16_t _row;
  std::optional<CoordinateSystem> _found;
};

}  // namespace

std::optional<CoordinateSystem> WrittenSystem::Identify() const {
  if (known || !spec || !datum_row) {
    return known;
  }
  return Search{*this, *datum_row}.Find();
}

bool WrittenSystem::SharesCoordinates(const WrittenSystem& other) const {
  if (!spec || !other.spec || datum_row != other.datum_row ||
      (!datum_row && datum_name != other.datum_name)) {
    return false;
  }
  auto theirs = *other.spec;
  theirs.area = spec->area;
  return *spec == theirs;
}

std::expected<WrittenSystem, std::string> ReadCoordinateSystem(
  std::string_view text) {
  text = absl::StripAsciiWhitespace(text);
  if (text.starts_with('+') || text.starts_with("proj=")) {
    auto spec = ParseProjString(text);
    if (!spec) {
      return Failure{std::move(spec.error())};
    }
    return WrittenSystem{.datum = spec->datum, .spec = *spec};
  }
  if (text.starts_with('{')) {
    duckdb::JSONParseError error;
    const auto document =
      duckdb::JSONDocument::TryParse(text.data(), text.size(), error);
    if (!document) {
      return Failure{"it is not valid JSON"};
    }
    return JsonReader{}.Read(document->GetRoot());
  }
  const auto root = ParseWkt(text);
  if (!root) {
    return Failure{root.error()};
  }
  return WktReader{}.Read(*root);
}

}  // namespace irs::geo
