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

#include <cmath>
#include <cstdint>
#include <limits>
#include <span>
#include <string_view>

#include "iresearch/utils/geo/coordinate_system.hpp"
#include "iresearch/utils/geo/projection_spec.hpp"

namespace irs::geo::tables {

inline constexpr double kAbsent = std::numeric_limits<double>::quiet_NaN();
inline constexpr int16_t kNoMeridian = 999;

struct NameRow {
  uint32_t offset : 24;
  uint32_t size : 8;
};

struct UnitRow {
  uint16_t code;
  NameRow name;
  double factor;
};

struct EllipsoidRow {
  uint32_t code;
  NameRow name;
  double radius;
  double inverse_flattening;
  double polar_radius;
  NameRow body;
  bool is_esri;
};

struct MeridianRow {
  uint32_t code;
  NameRow name;
  double longitude;
  uint8_t unit;
};

struct MemberRow {
  uint32_t code;
  NameRow name;
};

struct DatumRow {
  uint32_t code;
  NameRow name;
  uint16_t ellipsoid;
  uint8_t meridian;
  uint8_t members;
  uint16_t first_member;
  float accuracy;
  double epoch;
  bool is_esri;
};

struct DatumNameRow {
  NameRow name;
  uint16_t datum;
};

struct AxisRow {
  NameRow name;
  NameRow abbreviation;
  AxisDirection direction;
  uint8_t unit;
  int16_t meridian;
};

struct AxesRow {
  uint16_t first;
  uint8_t count;
};

using AreaRow = Area;

struct ParameterRow {
  uint16_t code;
  NameRow name;
};

struct MethodRow {
  uint16_t code;
  NameRow name;
  uint16_t first_parameter;
  uint8_t parameters;
};

struct ConversionRow {
  uint32_t code;
  NameRow name;
  uint8_t method;
  uint8_t angle_unit;
  uint8_t length_unit;
  uint32_t first_value;
};

struct GeodeticRow {
  uint32_t srid;
  NameRow name;
  uint16_t datum;
  uint8_t axes;
  uint16_t area;
  uint16_t first_shift;
  uint8_t shifts;
  bool is_esri;
  bool is_deprecated;
};

struct ProjectedRow {
  uint32_t srid;
  NameRow name;
  uint16_t base;
  uint16_t conversion;
  uint8_t axes;
  uint16_t area;
  bool is_esri;
  bool is_deprecated;
};

struct TwinRow {
  NameRow name;
  uint32_t srid;
};

struct VerticalRow {
  uint32_t code;
  NameRow name;
  uint16_t datum_code;
  NameRow datum;
  uint8_t axes;
};

struct CompoundRow {
  uint32_t srid;
  NameRow name;
  uint32_t horizontal;
  uint8_t vertical;
  uint16_t area;
  bool is_deprecated;
};

#include "iresearch/utils/geo/coordinate_systems.gen.inc"

inline constexpr std::string_view Text(const NameRow& name) noexcept {
  return {kNames + name.offset, name.size};
}

inline constexpr std::span<const AxisRow> AxesOf(uint8_t axes) noexcept {
  const auto& row = kAxisSets[axes];
  return {kAxes + row.first, row.count};
}

template<typename Each>
void ForEachValue(const ConversionRow& conversion, Each&& each) {
  const auto& method = kMethods[conversion.method];
  for (uint8_t at = 0; at != method.parameters; ++at) {
    const auto value = kValues[conversion.first_value + at];
    if (!std::isnan(value)) {
      each(kParameters[kMethodParameters[method.first_parameter + at]], value);
    }
  }
}

}  // namespace irs::geo::tables
