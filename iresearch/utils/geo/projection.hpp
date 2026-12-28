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

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

namespace irs::geo {

struct ProjectionSpec {
  enum class Kind : uint8_t {
    LonLat,
    Mercator,
    TransverseMercator,
    LambertConic,
    AlbersConic,
    LambertAzimuthal,
    PolarStereographic,
    CylindricalEqualArea,
    Equirectangular,
  };

  static std::optional<ProjectionSpec> OfSrid(uint32_t srid);

  static std::optional<ProjectionSpec> Parse(std::string_view text);

  Kind kind = Kind::LonLat;
  double radius = 6378137;
  double flattening = 1 / 298.257223563;
  double longitude = 0;
  double latitude = 0;
  double first_parallel = 0;
  double second_parallel = 0;
  std::optional<double> true_scale = std::nullopt;
  double scale = 1;
  double easting = 0;
  double northing = 0;
  double unit = 1;
};

class Projection {
 public:
  explicit Projection(const ProjectionSpec& spec);

  bool IsLonLat() const noexcept {
    return _spec.kind == ProjectionSpec::Kind::LonLat;
  }

  void FromLonLat(double* xs, double* ys, size_t count) const;
  void ToLonLat(double* xs, double* ys, size_t count) const;

 private:
  using Series = std::array<double, 6>;

  struct Place {
    double x;
    double y;
  };

  template<ProjectionSpec::Kind Kind>
  Place Forward(double turn, double latitude) const noexcept;
  template<ProjectionSpec::Kind Kind>
  Place Inverse(double x, double y) const noexcept;

  double Isometric(double sin, double tan) const noexcept;
  double LatitudeOfIsometric(double isometric) const noexcept;
  double ParallelRadius(double latitude) const noexcept;
  double Authalic(double sin) const noexcept;
  double LatitudeOfAuthalic(double authalic) const noexcept;

  void PrepareTransverse();
  void PrepareConic();
  void PrepareAlbers();
  void PrepareAzimuthal();
  void PreparePolar();
  void PrepareEquirectangular();

  ProjectionSpec _spec;
  double _e2;
  double _e;
  double _scale = 1;
  double _polar = 0;
  double _cone = 1;
  double _constant = 0;
  double _origin = 0;
  double _side = 1;
  double _sin_origin = 0;
  double _cos_origin = 1;
  double _stretch = 1;
  Series _forward{};
  Series _inverse{};
};

}  // namespace irs::geo
