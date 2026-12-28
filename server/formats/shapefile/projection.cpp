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

#include "server/formats/shapefile/projection.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <cstdint>

namespace irs::shapefile {
namespace {

struct KnownName {
  std::string_view name;
  uint32_t srid;
};

constexpr KnownName kNames[] = {
  {"GCS_WGS_1984", 4326},
  {"WGS 84", 4326},
  {"WGS84", 4326},
  {"WGS_1984_Web_Mercator_Auxiliary_Sphere", 3857},
  {"WGS_1984_Web_Mercator", 3857},
  {"WGS 84 / Pseudo-Mercator", 3857},
  {"GCS_ETRS_1989", 4258},
  {"GCS_North_American_1983", 4269},
  {"GCS_North_American_1927", 4267},
  {"ETRS_1989_LAEA", 3035},
  {"British_National_Grid", 27700},
  {"RD_New", 28992},
  {"RGF_1993_Lambert_93", 2154},
  {"CH1903+_LV95", 2056},
  {"NAD_1983_Contiguous_USA_Albers", 5070},
};

struct KnownZones {
  std::string_view prefix;
  std::string_view suffix;
  uint32_t first;
  uint32_t last;
  uint32_t srid_of_zero;
};

constexpr KnownZones kZones[] = {
  {"WGS_1984_UTM_Zone_", "N", 1, 60, 32600},
  {"WGS_1984_UTM_Zone_", "S", 1, 60, 32700},
  {"ETRS_1989_UTM_Zone_", "N", 28, 38, 25800},
  {"NAD_1983_UTM_Zone_", "N", 1, 23, 26900},
  {"GDA_1994_MGA_Zone_", "", 48, 58, 28300},
};

std::optional<uint32_t> Number(std::string_view text) {
  uint32_t number = 0;
  const auto* end = text.data() + text.size();
  const auto [at, error] = fast_float::from_chars(text.data(), end, number);
  if (error != std::errc{} || at != end) {
    return std::nullopt;
  }
  return number;
}

std::optional<uint32_t> SridOfAuthority(std::string_view wkt) {
  constexpr std::string_view kAuthority = "AUTHORITY[\"EPSG\",\"";
  const auto at = wkt.rfind(kAuthority);
  if (at == std::string_view::npos) {
    return std::nullopt;
  }
  auto code = wkt.substr(at + kAuthority.size());
  if (!absl::ConsumeSuffix(&code, "\"]]")) {
    return std::nullopt;
  }
  return Number(code);
}

std::optional<uint32_t> SridOfName(std::string_view name) {
  for (const auto& known : kNames) {
    if (absl::EqualsIgnoreCase(name, known.name)) {
      return known.srid;
    }
  }
  for (const auto& zones : kZones) {
    if (!absl::StartsWithIgnoreCase(name, zones.prefix) ||
        !absl::EndsWithIgnoreCase(name, zones.suffix)) {
      continue;
    }
    const auto digits = name.size() - zones.prefix.size() - zones.suffix.size();
    const auto zone = Number(name.substr(zones.prefix.size(), digits));
    if (zone && *zone >= zones.first && *zone <= zones.last) {
      return zones.srid_of_zero + *zone;
    }
  }
  return std::nullopt;
}

}  // namespace

std::optional<uint32_t> SridOfProjection(std::string_view wkt) {
  wkt = absl::StripAsciiWhitespace(wkt);
  if (const auto srid = SridOfAuthority(wkt)) {
    return srid;
  }
  const auto open = wkt.find('"');
  const auto close =
    open == std::string_view::npos ? open : wkt.find('"', open + 1);
  if (close == std::string_view::npos) {
    return std::nullopt;
  }
  return SridOfName(wkt.substr(open + 1, close - open - 1));
}

}  // namespace irs::shapefile
