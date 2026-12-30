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

#include <s2/s2latlng.h>

#include <cmath>

#include "iresearch/utils/compiler.hpp"

namespace irs::geo {

IRS_FORCE_INLINE inline S2LatLng NormalizedLatLng(double lat_deg,
                                                  double lng_deg) noexcept {
  const auto lat_lng = S2LatLng::FromDegrees(lat_deg, lng_deg);
  if (std::fabs(lat_lng.lat().radians()) <= M_PI_2 &&
      std::fabs(lat_lng.lng().radians()) <= M_PI) [[likely]] {
    return lat_lng;
  }
  return lat_lng.Normalized();
}

}  // namespace irs::geo
