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

#include <algorithm>
#include <cmath>

namespace irs::geo {

inline constexpr double kWestmost = -180;
inline constexpr double kEastmost = 180;
inline constexpr double kFullCircle = 360;
inline constexpr double kLongitudeSlack = 1e-9;

inline double Wrapped(double degrees) noexcept {
  return degrees - kFullCircle * std::nearbyint(degrees * (1 / kFullCircle));
}

constexpr double Eastward(double from, double to) noexcept {
  const auto degrees = to - from;
  if (degrees < 0) {
    return degrees + kFullCircle;
  }
  return degrees == kFullCircle ? 0 : degrees;
}

constexpr double ShorterTurn(double from, double to) noexcept {
  const auto degrees = to - from;
  if (degrees > kEastmost) {
    return (to - kEastmost) - (from - kWestmost);
  }
  return degrees < kWestmost ? (to - kWestmost) - (from - kEastmost) : degrees;
}

inline double DegreesBetween(double from, double to) noexcept {
  return std::abs(ShorterTurn(Wrapped(from), Wrapped(to)));
}

template<typename Position>
double DegreesBetween(const Position& from, const Position& to) noexcept {
  return DegreesBetween(from.longitude, to.longitude);
}

struct Longitudes {
  static constexpr Longitudes All() noexcept { return {kWestmost, kEastmost}; }

  constexpr bool IsAll() const noexcept {
    return west == kWestmost && east == kEastmost;
  }

  constexpr double Width() const noexcept {
    return IsAll() ? kFullCircle : Eastward(west, east);
  }

  constexpr bool Contains(double longitude) const noexcept {
    return Eastward(west, longitude) <= Width();
  }

  constexpr double SharedWidth(const Longitudes& other) const noexcept {
    const auto shared = [&](double start) {
      return std::max(
        0.0, std::min(Width(), start + other.Width()) - std::max(0.0, start));
    };
    const auto start = Eastward(west, other.west);
    return shared(start) + shared(start - kFullCircle);
  }

  constexpr bool Overlaps(const Longitudes& other) const noexcept {
    return Eastward(west, other.west) <= Width() + kLongitudeSlack ||
           Eastward(other.west, west) <= other.Width() + kLongitudeSlack;
  }

  constexpr bool Covers(const Longitudes& other) const noexcept {
    const auto width = Width() - kLongitudeSlack;
    const auto start = Eastward(west, other.west);
    return IsAll() || (start <= width && start + other.Width() <= width);
  }

  constexpr Longitudes Merged(const Longitudes& other) const noexcept {
    const auto width = Width();
    const auto other_width = other.Width();
    const auto to_other = Eastward(west, other.west);
    if (to_other <= width) {
      const auto end = to_other + other_width;
      if (end <= width) {
        return *this;
      }
      return end >= kFullCircle ? All() : Longitudes{west, other.east};
    }
    const auto from_other = kFullCircle - to_other;
    if (from_other <= other_width) {
      const auto end = from_other + width;
      if (end <= other_width) {
        return other;
      }
      return end >= kFullCircle ? All() : Longitudes{other.west, east};
    }
    return to_other - width <= from_other - other_width
             ? Longitudes{west, other.east}
             : Longitudes{other.west, east};
  }

  double west;
  double east;
};

}  // namespace irs::geo
