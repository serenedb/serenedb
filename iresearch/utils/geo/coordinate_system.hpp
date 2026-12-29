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

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/utils/geo/projection_spec.hpp"

namespace irs::geo {

enum class AxisDirection : uint8_t {
  North,
  South,
  East,
  West,
  Up,
  Down,
  GeocentricX,
  GeocentricY,
  GeocentricZ,
};

class CoordinateSystem {
 public:
  enum class Kind : uint8_t {
    Geographic,
    Geographic3D,
    Geocentric,
    Projected,
    Compound,
  };

  enum class Format : uint8_t {
    Wkt1,
    Wkt2,
    ProjJson,
    Proj,
  };

  static std::optional<CoordinateSystem> Find(uint32_t srid) noexcept;
  static std::optional<CoordinateSystem> Named(std::string_view name) noexcept;
  static uint32_t SridOf(std::string_view identifier) noexcept;
  static size_t Count() noexcept;
  static CoordinateSystem At(size_t index) noexcept;
  static std::string_view Registries() noexcept;

  Kind GetKind() const noexcept { return _kind; }
  uint32_t Srid() const noexcept;
  std::string_view Authority() const noexcept;
  std::string_view Name() const noexcept;
  bool IsDeprecated() const noexcept;
  std::string_view Body() const noexcept;
  Area AreaOfUse() const noexcept;

  CoordinateSystem Horizontal() const noexcept;
  bool IsProjected() const noexcept {
    return Horizontal()._kind == Kind::Projected;
  }
  bool IsLonLat() const noexcept {
    const auto kind = Horizontal()._kind;
    return kind == Kind::Geographic || kind == Kind::Geographic3D;
  }
  bool IsNorthFirst() const noexcept;

  Datum GetDatum() const noexcept;
  std::optional<ProjectionSpec> Spec() const noexcept;

  std::string Text(Format format) const;

  static std::optional<CoordinateSystem> OfOgc(std::string_view code) noexcept;
  std::string_view OgcCode() const noexcept;
  std::string OgcText(Format format) const;

  friend bool operator==(const CoordinateSystem&,
                         const CoordinateSystem&) = default;

 private:
  CoordinateSystem(Kind kind, size_t row) noexcept
    : _kind{kind}, _row{static_cast<uint32_t>(row)} {}

  uint32_t GeodeticRow() const noexcept;

  Kind _kind;
  uint32_t _row;
};

}  // namespace irs::geo
