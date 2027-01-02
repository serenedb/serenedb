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
#include <compare>
#include <cstdint>
#include <limits>
#include <utility>

#include "iresearch/utils/compiler.hpp"

namespace irs::geo {

inline constexpr double kLargestCoordinate = 1e75;

struct Point {
  friend bool operator==(const Point&, const Point&) noexcept = default;
  friend auto operator<=>(const Point&, const Point&) noexcept = default;

  template<typename H>
  friend H AbslHashValue(H state, const Point& point) {
    return H::combine(std::move(state), point.x, point.y);
  }

  bool IsFinite() const noexcept {
    return std::isfinite(x) && std::isfinite(y);
  }

  double x;
  double y;
};

inline constexpr double kMostSquared = kLargestCoordinate * kLargestCoordinate;
inline constexpr double kLeastSquared = 1 / kMostSquared;

inline double PartAlong(const Point& from, const Point& to,
                        const Point& point) noexcept {
  auto dx = to.x - from.x;
  auto dy = to.y - from.y;
  auto length = dx * dx + dy * dy;
  if (!(length > kLeastSquared && length < kMostSquared)) [[unlikely]] {
    const auto most = std::max(std::abs(dx), std::abs(dy));
    if (!(most > 0)) {
      return 0;
    }
    dx /= most;
    dy /= most;
    length = (dx * dx + dy * dy) * most;
  }
  const auto along = (point.x - from.x) * dx + (point.y - from.y) * dy;
  return std::clamp(along / length, 0.0, 1.0);
}

inline double SquareWithin(double distance) noexcept {
  constexpr auto kMost = std::numeric_limits<double>::max();
  auto square = std::min(distance * distance, kMost);
  while (std::sqrt(square) > distance) {
    square = std::nextafter(square, 0.0);
  }
  while (square < kMost) {
    const auto next = std::nextafter(square, kMost);
    if (std::sqrt(next) > distance) {
      break;
    }
    square = next;
  }
  return square;
}

inline double SquaredGap(const Point& left, const Point& right) noexcept {
  const auto dx = left.x - right.x;
  const auto dy = left.y - right.y;
  return dx * dx + dy * dy;
}

inline double GapBetween(const Point& left, const Point& right) noexcept {
  const auto squared = SquaredGap(left, right);
  return squared > kLeastSquared && squared < kMostSquared
           ? std::sqrt(squared)
           : std::hypot(left.x - right.x, left.y - right.y);
}

inline double GapToEdge(const Point& point, const Point& from,
                        const Point& to) noexcept {
  const auto part = PartAlong(from, to, point);
  if (part <= 0 || part >= 1) {
    return GapBetween(point, part <= 0 ? from : to);
  }
  const auto dx = to.x - from.x;
  const auto dy = to.y - from.y;
  const auto length = dx * dx + dy * dy;
  if (!(length > kLeastSquared && length < kMostSquared)) [[unlikely]] {
    return GapBetween(point, {from.x + part * dx, from.y + part * dy});
  }
  const auto across =
    ((from.y - point.y) * dx - (from.x - point.x) * dy) / length;
  return std::abs(across) * std::sqrt(length);
}

inline double SquaredGap(const Point& point, const Point& from,
                         const Point& to) noexcept {
  const auto dx = to.x - from.x;
  const auto dy = to.y - from.y;
  const auto length = dx * dx + dy * dy;
  const auto along = (point.x - from.x) * dx + (point.y - from.y) * dy;
  if (along <= 0 || length == 0) {
    return SquaredGap(point, from);
  }
  if (along >= length) {
    return SquaredGap(point, to);
  }
  const auto across = (from.y - point.y) * dx - (from.x - point.x) * dy;
  return across * across / length;
}

struct Box {
  friend bool operator==(const Box&, const Box&) noexcept = default;

  static constexpr Box Nothing() noexcept {
    constexpr auto kInfinity = std::numeric_limits<double>::infinity();
    return {{kInfinity, kInfinity}, {-kInfinity, -kInfinity}};
  }

  static constexpr Box Of(const Point& left, const Point& right) noexcept {
    return {{std::min(left.x, right.x), std::min(left.y, right.y)},
            {std::max(left.x, right.x), std::max(left.y, right.y)}};
  }

  constexpr bool IsEmpty() const noexcept { return low.x > high.x; }

  bool IsFinite() const noexcept {
    return std::isfinite(low.x) && std::isfinite(low.y) &&
           std::isfinite(high.x) && std::isfinite(high.y);
  }

  constexpr double Magnitude() const noexcept {
    return std::max(
      {std::abs(low.x), std::abs(low.y), std::abs(high.x), std::abs(high.y)});
  }

  constexpr void Add(const Point& point) noexcept {
    low = {std::min(low.x, point.x), std::min(low.y, point.y)};
    high = {std::max(high.x, point.x), std::max(high.y, point.y)};
  }

  constexpr void Add(const Box& box) noexcept {
    low = {std::min(low.x, box.low.x), std::min(low.y, box.low.y)};
    high = {std::max(high.x, box.high.x), std::max(high.y, box.high.y)};
  }

  constexpr bool Covers(const Point& point) const noexcept {
    return point.x >= low.x && point.x <= high.x && point.y >= low.y &&
           point.y <= high.y;
  }

  constexpr bool Covers(const Box& box) const noexcept {
    return box.low.x >= low.x && box.high.x <= high.x && box.low.y >= low.y &&
           box.high.y <= high.y;
  }

  constexpr bool Meets(const Box& box) const noexcept {
    return low.x <= box.high.x && box.low.x <= high.x && low.y <= box.high.y &&
           box.low.y <= high.y;
  }

  constexpr Box Grown(double margin) const noexcept {
    return {{low.x - margin, low.y - margin},
            {high.x + margin, high.y + margin}};
  }

  constexpr double Reach() const noexcept {
    return high.x - low.x + high.y - low.y;
  }

  constexpr double SquaredDistance(const Box& box) const noexcept {
    const auto dx = std::max({0.0, box.low.x - high.x, low.x - box.high.x});
    const auto dy = std::max({0.0, box.low.y - high.y, low.y - box.high.y});
    return dx * dx + dy * dy;
  }

  constexpr double SquaredReach(const Box& box) const noexcept {
    const auto dx = std::max(high.x - box.low.x, box.high.x - low.x);
    const auto dy = std::max(high.y - box.low.y, box.high.y - low.y);
    return dx * dx + dy * dy;
  }

  Point low;
  Point high;
};

inline constexpr double kSideError =
  (3 + 8 * std::numeric_limits<double>::epsilon()) *
  (std::numeric_limits<double>::epsilon() / 2);

int ExactSide(const Point& from, const Point& to, const Point& point) noexcept;

Point LinesCrossing(const Point& from, const Point& to, const Point& other_from,
                    const Point& other_to) noexcept;

Point CrossingOf(const Point& from, const Point& to, const Point& other_from,
                 const Point& other_to) noexcept;

struct Meeting {
  Point points[2];
  uint8_t count = 0;
  bool proper = false;
};

Meeting MeetingOf(const Point& from, const Point& to, const Point& other_from,
                  const Point& other_to) noexcept;

IRS_FORCE_INLINE inline int Side(const Point& from, const Point& to,
                                 const Point& point) noexcept {
  const auto from_x = from.x - point.x;
  const auto from_y = from.y - point.y;
  const auto to_x = to.x - point.x;
  const auto to_y = to.y - point.y;
  const auto left = from_x * to_y;
  const auto right = from_y * to_x;
  const auto area = left - right;
  if (std::abs(area) > kSideError * (std::abs(left) + std::abs(right)))
    [[likely]] {
    return area > 0 ? 1 : -1;
  }
  const bool is_flat = (from_x == 0 || to_y == 0) && (from_y == 0 || to_x == 0);
  return is_flat ? 0 : ExactSide(from, to, point);
}

inline bool EdgesMeet(const Point& from, const Point& to,
                      const Point& other_from, const Point& other_to) noexcept {
  return Box::Of(from, to).Meets(Box::Of(other_from, other_to)) &&
         Side(from, to, other_from) * Side(from, to, other_to) <= 0 &&
         Side(other_from, other_to, from) * Side(other_from, other_to, to) <= 0;
}

constexpr int QuadrantOf(const Point& origin, const Point& point) noexcept {
  if (point.x >= origin.x) {
    return point.y >= origin.y ? 0 : 3;
  }
  return point.y >= origin.y ? 1 : 2;
}

inline int CompareAngles(const Point& origin, const Point& left,
                         const Point& right) noexcept {
  const auto left_quadrant = QuadrantOf(origin, left);
  const auto right_quadrant = QuadrantOf(origin, right);
  if (left_quadrant != right_quadrant) {
    return left_quadrant > right_quadrant ? 1 : -1;
  }
  return Side(origin, right, left);
}

bool CrossAt(const Point& node, Point from, Point to, const Point& other_from,
             const Point& other_to) noexcept;

bool IsOnRight(const Point& node, Point before, Point after,
               const Point& toward) noexcept;

}  // namespace irs::geo
