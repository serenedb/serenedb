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

#include "iresearch/utils/geo/projection_methods.hpp"

#include <absl/algorithm/container.h>

#include <cmath>
#include <numbers>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/projections/latitudes.hpp"

namespace irs::geo {
namespace {

using Kind = ProjectionSpec::Kind;

constexpr ProjectionMethod kMethods[] = {
  {1, Kind::Sinusoidal, "Sinusoidal", "sinu"},
  {2, Kind::Mollweide, "Mollweide", "moll"},
  {3, Kind::Eckert1, "Eckert_I", "eck1"},
  {4, Kind::Eckert2, "Eckert_II", "eck2"},
  {5, Kind::Eckert3, "Eckert_III", "eck3"},
  {6, Kind::Eckert4, "Eckert_IV", "eck4"},
  {7, Kind::Eckert5, "Eckert_V", "eck5"},
  {8, Kind::Eckert6, "Eckert_VI", "eck6"},
  {9, Kind::Winkel1, "Winkel_I", "wink1"},
  {10, Kind::Winkel2, "Winkel_II", "wink2"},
  {11, Kind::WinkelTripel, "Winkel_Tripel", "wintri"},
  {12, Kind::Aitoff, "Aitoff", "aitoff"},
  {13, Kind::Hammer, "Hammer_Aitoff", "hammer"},
  {14, Kind::Robinson, "Robinson", "robin"},
  {15, Kind::NaturalEarth, "Natural_Earth", "natearth"},
  {16, Kind::NaturalEarth2, "Natural_Earth_II", "natearth2"},
  {17, Kind::Patterson, "Patterson", "patterson"},
  {18, Kind::Times, "Times", "times"},
  {19, Kind::Gall, "Gall_Stereographic", "gall"},
  {20, Kind::Miller, "Miller_Cylindrical", "mill", "R_A"},
  {21, Kind::CompactMiller, "Compact_Miller", "comill"},
  {22, Kind::VanDerGrinten, "VanDerGrinten", "vandg", "R_A"},
  {23, Kind::Loximuthal, "Loximuthal", "loxim"},
  {24, Kind::CrasterParabolic, "Craster_Parabolic", "crast"},
  {25, Kind::QuarticAuthalic, "Quartic_Authalic", "qua_aut"},
  {26, Kind::FlatPolarQuartic, "Flat_Polar_Quartic", "mbtfpq"},
  {27, Kind::Wagner4, "Wagner_IV", "wag4"},
  {28, Kind::Wagner5, "Wagner_V", "wag5"},
  {29, Kind::Wagner7, "Wagner_VII", "wag7"},
  {30, Kind::Goode, "Interrupted_Goode_Homolosine", "igh"},
  {31, Kind::GoodeOcean, "", "igh_o"},
  {32, Kind::Gnomonic, "Gnomonic", "gnom"},
  {33, Kind::Stereographic, "Stereographic", "stere"},
  {34, Kind::Orthographic, "Orthographic", "ortho", "f=0"},
  {35, Kind::TwoPointEquidistant, "Two_Point_Equidistant", "tpeqd"},
  {36, Kind::Geostationary, "Geostationary_Satellite", "geos"},
  {37, Kind::ObliqueMercator,
   "Hotine_Oblique_Mercator_Two_Point_Natural_Origin", "omerc"},
  {38, Kind::PeirceSquare, "", "peirce_q", "shape=square"},
  {39, Kind::PeirceDiamond, "", "peirce_q", "shape=diamond"},
  {40, Kind::Spilhaus, "Adams_Square_II", "spilhaus"},
  {1024, Kind::Mercator, "Popular_Visualisation_Pseudo_Mercator", "webmerc"},
  {1027, Kind::LambertAzimuthal, "Lambert_Azimuthal_Equal_Area", "laea", "R_A"},
  {1028, Kind::Equirectangular, "Equirectangular", "eqc"},
  {1029, Kind::Equirectangular, "Equirectangular", "eqc"},
  {1041, Kind::Krovak, "Krovak", "krovak"},
  {1042, Kind::Krovak, "", "mod_krovak"},
  {1043, Kind::Krovak, "", "mod_krovak"},
  {1051, Kind::LambertConic, "", "lcc"},
  {1052, Kind::ColombiaUrban, "", "col_urban"},
  {1078, Kind::EqualEarth, "", "eqearth"},
  {1102, Kind::LambertConic, "", "lcc"},
  {1111, Kind::TransverseMercator, "", "tmerc"},
  {1119, Kind::EquidistantConic, "Equidistant_Conic", "eqdc"},
  {1125, Kind::AzimuthalEquidistant, "Azimuthal_Equidistant", "aeqd"},
  {1130, Kind::Orthographic, "Local Orthographic", "ortho"},
  {9801, Kind::LambertConic, "Lambert_Conformal_Conic_1SP", "lcc"},
  {9802, Kind::LambertConic, "Lambert_Conformal_Conic_2SP", "lcc"},
  {9803, Kind::LambertConic, "Lambert_Conformal_Conic_2SP_Belgium", "lcc"},
  {9804, Kind::Mercator, "Mercator_1SP", "merc"},
  {9805, Kind::Mercator, "Mercator_2SP", "merc"},
  {9806, Kind::Cassini, "Cassini_Soldner", "cass"},
  {9807, Kind::TransverseMercator, "Transverse_Mercator", "tmerc"},
  {9808, Kind::TransverseMercator, "Transverse_Mercator_South_Orientated",
   "tmerc", "axis=wsu"},
  {9809, Kind::ObliqueStereographic, "Oblique_Stereographic", "sterea"},
  {9810, Kind::Stereographic, "Polar_Stereographic", "stere"},
  {9811, Kind::NewZealandGrid, "New_Zealand_Map_Grid", "nzmg"},
  {9812, Kind::ObliqueMercator, "Hotine_Oblique_Mercator", "omerc", "no_uoff"},
  {9813, Kind::LabordeMercator, "Laborde_Oblique_Mercator", "labrd"},
  {9815, Kind::ObliqueMercator, "Hotine_Oblique_Mercator_Azimuth_Center",
   "omerc"},
  {9817, Kind::LambertNearConformal, "*", "lcca"},
  {9818, Kind::Polyconic, "Polyconic", "poly"},
  {9819, Kind::Krovak, "Krovak", "krovak", "axis=swu"},
  {9820, Kind::LambertAzimuthal, "Lambert_Azimuthal_Equal_Area", "laea"},
  {9822, Kind::AlbersConic, "Albers_Conic_Equal_Area", "aea"},
  {9824, Kind::ZonedMercator, "", "tmerczoned"},
  {9826, Kind::LambertConic, "*", "lcc", "axis=wnu"},
  {9827, Kind::Bonne, "Bonne", "bonne"},
  {9828, Kind::Bonne, "*", "bonne", "axis=wsu"},
  {9829, Kind::Stereographic, "Polar_Stereographic", "stere"},
  {9830, Kind::Stereographic, "*", "stere"},
  {9831, Kind::Guam, "", "aeqd", "guam"},
  {9832, Kind::AzimuthalEquidistant, "Azimuthal_Equidistant", "aeqd"},
  {9833, Kind::Cassini, "", "cass", "hyperbolic"},
  {9834, Kind::CylindricalEqualArea, "Cylindrical_Equal_Area", "cea", "R_A"},
  {9835, Kind::CylindricalEqualArea, "Cylindrical_Equal_Area", "cea"},
  {9838, Kind::Perspective, "", "nsper"},
  {9840, Kind::Orthographic, "Orthographic", "ortho"},
};

}  // namespace

std::span<const ProjectionMethod> ProjectionMethod::All() noexcept {
  return kMethods;
}

const ProjectionMethod* ProjectionMethod::Find(uint16_t code) noexcept {
  const auto* found = absl::c_lower_bound(
    kMethods, code, [](const ProjectionMethod& method, uint16_t wanted) {
      return method.code < wanted;
    });
  return found != std::end(kMethods) && found->code == code ? found : nullptr;
}

std::string_view FlawOf(const ProjectionSpec& spec) noexcept {
  using enum ProjectionSpec::Kind;
  constexpr double kApart = 1e-10;
  constexpr double kPole = 90;
  const auto at_pole = [](double latitude) {
    return std::abs(latitude) > kPole - kApart;
  };
  if (spec.kind == LonLat || spec.kind == Geocentric) {
    return {};
  }
  if (spec.scale == 0) {
    return "the scale factor of a projection can't be 0";
  }
  for (const auto latitude : {spec.latitude, spec.first_parallel,
                              spec.second_parallel,
                              spec.true_scale.value_or(0)}) {
    if (!(std::abs(latitude) <= kPole)) {
      return "a latitude of a projection lies between -90 and 90 degrees";
    }
  }
  const auto apart = [](double left, double right) {
    return std::abs(std::remainder(left - right, 360));
  };
  switch (spec.kind) {
    case Mercator:
    case CylindricalEqualArea:
    case Equirectangular:
      return at_pole(spec.true_scale.value_or(0))
               ? "a cylinder can't have its true scale at a pole"
               : "";
    case LambertConic:
      if (at_pole(spec.first_parallel) || at_pole(spec.second_parallel)) {
        return "a conformal cone can't touch the globe at a pole";
      }
      [[fallthrough]];
    case AlbersConic:
    case EquidistantConic:
      return std::abs(spec.first_parallel + spec.second_parallel) < kApart
               ? "the parallels of a cone can't lie opposite of each other"
               : "";
    case Bonne:
      return spec.first_parallel == 0
               ? "this projection needs a parallel other than the equator"
               : "";
    case LambertNearConformal:
      return spec.latitude == 0
               ? "this projection needs a parallel other than the equator"
               : "";
    case ObliqueMercator: {
      if (at_pole(spec.latitude)) {
        return "an oblique Mercator projection can't start at a pole";
      }
      const auto first = spec.first_parallel;
      const bool is_line =
        spec.azimuth || spec.rectified ||
        (!at_pole(first) && std::abs(first - spec.second_parallel) > kApart);
      return is_line ? ""
                     : "the line of an oblique Mercator projection needs two "
                       "points of different latitudes, the first one not at a "
                       "pole";
    }
    case TwoPointEquidistant:
      return apart(spec.first_parallel, spec.second_parallel) < kApart &&
                 apart(spec.first_longitude, spec.second_longitude) < kApart
               ? "the two points of a projection have to differ"
               : "";
    case ZonedMercator:
      return spec.zone_width > 0 ? "" : "zones need a width above 0";
    case Perspective:
    case Geostationary:
      return spec.height > 0 ? "" : "this projection needs a height above 0";
    default:
      return {};
  }
}

ProjectionParameters::Kind ProjectionParameters::KindOf(
  uint16_t code) noexcept {
  switch (code) {
    case 7:
    case 1038:
    case 8805:
    case 8815:
    case 8819:
      return Kind::Scale;
    case 5:
    case 1039:
    case 8806:
    case 8807:
    case 8816:
    case 8817:
    case 8826:
    case 8827:
    case 8840:
      return Kind::Length;
    default:
      return Kind::Angle;
  }
}

void ProjectionParameters::Set(uint16_t code, double value, double degrees,
                               double metres) noexcept {
  SDB_ASSERT(_count != _parameters.size());
  const auto kind = KindOf(code);
  _parameters[_count++] = {code, value * (kind == Kind::Angle    ? degrees
                                          : kind == Kind::Length ? metres
                                                                 : 1)};
}

std::optional<ProjectionSpec> ProjectionParameters::Spec(
  uint16_t code, const Datum& datum) const noexcept {
  const auto* method = ProjectionMethod::Find(code);
  if (!method) {
    return std::nullopt;
  }
  ProjectionSpec spec{.kind = method->kind,
                      .datum = datum,
                      .radius = datum.radius,
                      .flattening = datum.flattening};
  spec.latitude = Get<8801, 8811, 8821, 8834>();
  spec.longitude = Get<8802, 8812, 8822, 8830, 8833, 8835>();
  spec.first_parallel = Get<8823, 8818, 1>();
  spec.second_parallel = Get<8824, 3>();
  spec.first_longitude = Get<2>();
  spec.second_longitude = Get<4>();
  spec.scale = Get<8805, 8815, 8819, 1038>(1);
  spec.easting = Get<8806, 8816, 8826>();
  spec.northing = Get<8807, 8817, 8827>();
  spec.azimuth = Find<8813, 1036>();
  spec.rectified = Find<8814>();
  spec.height = Get<8840, 1039, 5>();
  const auto on_sphere = [&](double radius) {
    spec.radius = radius;
    spec.flattening = 0;
  };
  if (method->extra == "R_A") {
    on_sphere(datum.radius *
              std::sqrt(Figure{datum.flattening}.PolarAuthalic() / 2));
  }
  switch (code) {
    case 9:
    case 1028:
    case 1029:
    case 9805:
    case 9834:
    case 9835:
      spec.true_scale = spec.first_parallel;
      break;
    case 9828:
      spec.easting = -spec.easting;
      spec.northing = -spec.northing;
      [[fallthrough]];
    case 23:
    case 9827:
      spec.first_parallel = spec.latitude;
      break;
    case 34:
    case 1024:
      on_sphere(datum.radius);
      break;
    case 35:
      spec.longitude =
        spec.first_longitude +
        std::remainder(spec.second_longitude - spec.first_longitude, 360) / 2;
      break;
    case 40:
      spec.rectified = Get<6>();
      spec.scale *= std::numbers::sqrt2;
      break;
    case 1042:
    case 1043:
      spec.is_variant = true;
      [[fallthrough]];
    case 1041:
    case 9819:
      spec.azimuth.reset();
      [[fallthrough]];
    case 9808:
      spec.easting = -spec.easting;
      spec.northing = -spec.northing;
      break;
    case 1102:
      spec.first_parallel = Get<8801>();
      spec.second_parallel = spec.first_parallel;
      spec.latitude = Get<8821>();
      break;
    case 9824:
      spec.zone_width = Get<8831>(spec.zone_width);
      break;
    case 9826:
      spec.easting = -spec.easting;
      [[fallthrough]];
    case 9801:
      spec.first_parallel = spec.latitude;
      spec.second_parallel = spec.latitude;
      break;
    case 9812:
    case 9833:
      spec.is_variant = true;
      break;
    case 9815:
      if (spec.azimuth == 90 && spec.rectified == 90) {
        spec.kind = ProjectionSpec::Kind::SwissMercator;
      }
      break;
    case 9829:
    case 9830: {
      const auto parallel = Get<8832>();
      spec.latitude = std::copysign(90, parallel);
      spec.true_scale = parallel;
      if (code == 9830) {
        spec.northing += std::copysign(
          datum.radius *
            Figure{datum.flattening}.ParallelRadius(Turn{parallel * kRadian}),
          parallel);
      }
      break;
    }
    default:
      break;
  }
  return spec;
}

}  // namespace irs::geo
