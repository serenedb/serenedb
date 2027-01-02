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
#include <array>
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

  static constexpr std::array<double Point::*, 2> kAxes{&Point::x, &Point::y};
};

inline constexpr double kMostSquared = kLargestCoordinate * kLargestCoordinate;
inline constexpr double kLeastSquared = 1 / kMostSquared;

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

template<typename P, typename F>
IRS_FORCE_INLINE constexpr P EachAxis(F&& of_axis) noexcept {
  return [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
    return P{of_axis(P::kAxes[I])...};
  }(std::make_index_sequence<P::kAxes.size()>{});
}

template<typename P, typename F>
IRS_FORCE_INLINE constexpr double SumOfAxes(F&& of_axis) noexcept {
  return [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
    return (of_axis(P::kAxes[I]) + ...);
  }(std::make_index_sequence<P::kAxes.size()>{});
}

template<typename P, typename F>
IRS_FORCE_INLINE constexpr bool AllAxes(F&& of_axis) noexcept {
  return [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
    return (of_axis(P::kAxes[I]) && ...);
  }(std::make_index_sequence<P::kAxes.size()>{});
}

template<typename P>
IRS_FORCE_INLINE constexpr double SquaredLength(const P& way) noexcept {
  return SumOfAxes<P>([&](auto axis) { return way.*axis * way.*axis; });
}

inline double SquaredGap(const Point& left, const Point& right) noexcept {
  const auto dx = left.x - right.x;
  const auto dy = left.y - right.y;
  return dx * dx + dy * dy;
}

inline double LengthOf(const Point& way) noexcept {
  const auto squared = SquaredLength(way);
  return squared > kLeastSquared && squared < kMostSquared
           ? std::sqrt(squared)
           : std::hypot(way.x, way.y);
}

inline double GapBetween(const Point& left, const Point& right) noexcept {
  return LengthOf({left.x - right.x, left.y - right.y});
}

class EdgeFoot {
 public:
  IRS_FORCE_INLINE EdgeFoot(const Point& point, const Point& from,
                            const Point& to) noexcept
    : _point{point}, _from{from}, _to{to} {
    _dx = to.x - from.x;
    _dy = to.y - from.y;
    _length = _dx * _dx + _dy * _dy;
    double size = 1;
    if (!(_length > kLeastSquared && _length < kMostSquared)) [[unlikely]] {
      size = std::max(std::abs(_dx), std::abs(_dy));
      if (!(size > 0)) {
        return;
      }
      _dx /= size;
      _dy /= size;
      _length = _dx * _dx + _dy * _dy;
    }
    _place =
      ((point.x - from.x) * _dx + (point.y - from.y) * _dy) / (_length * size);
  }

  double Place() const noexcept { return _place; }
  double Part() const noexcept { return std::clamp(_place, 0.0, 1.0); }
  bool IsInside() const noexcept { return _place > 0 && _place < 1; }

  Point At() const noexcept {
    return IsInside() ? Point{_from.x + _place * (_to.x - _from.x),
                              _from.y + _place * (_to.y - _from.y)}
                      : End();
  }

  double Gap() const noexcept {
    if (!IsInside()) {
      return GapBetween(_point, End());
    }
    const auto size = std::sqrt(_length);
    return std::abs((_from.y - _point.y) * (_dx / size) -
                    (_from.x - _point.x) * (_dy / size));
  }

 private:
  const Point& End() const noexcept { return _place >= 1 ? _to : _from; }

  Point _point;
  Point _from;
  Point _to;
  double _dx;
  double _dy;
  double _length;
  double _place = 0;
};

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

inline EdgeFoot FootFromNearerEnd(const Point& point, const Point& from,
                                  const Point& to) noexcept {
  return GapBetween(point, to) < GapBetween(point, from)
           ? EdgeFoot{point, to, from}
           : EdgeFoot{point, from, to};
}

template<bool AnySize>
IRS_FORCE_INLINE double MeasureOf(const Point& way) noexcept {
  return AnySize ? LengthOf(way) : SquaredLength(way);
}

template<bool AnySize>
IRS_FORCE_INLINE double MeasureOf(const Point& point, const Point& from,
                                  const Point& to) noexcept {
  return AnySize ? FootFromNearerEnd(point, from, to).Gap()
                 : SquaredGap(point, from, to);
}

template<typename P>
struct AxisBox {
  friend bool operator==(const AxisBox&, const AxisBox&) noexcept = default;

  static constexpr AxisBox Nothing() noexcept {
    using Limits = std::numeric_limits<double>;
    return {EachAxis<P>([](auto) { return Limits::infinity(); }),
            EachAxis<P>([](auto) { return -Limits::infinity(); })};
  }

  static constexpr AxisBox Of(const P& left, const P& right) noexcept {
    return {
      EachAxis<P>([&](auto axis) { return std::min(left.*axis, right.*axis); }),
      EachAxis<P>(
        [&](auto axis) { return std::max(left.*axis, right.*axis); })};
  }

  constexpr bool IsEmpty() const noexcept { return low.x > high.x; }

  bool IsFinite() const noexcept {
    return AllAxes<P>([&](auto axis) {
      return std::isfinite(low.*axis) && std::isfinite(high.*axis);
    });
  }

  constexpr double Magnitude() const noexcept {
    double most = 0;
    for (const auto axis : P::kAxes) {
      most = std::max({most, std::abs(low.*axis), std::abs(high.*axis)});
    }
    return most;
  }

  constexpr void Add(const P& point) noexcept { Add(AxisBox{point, point}); }

  constexpr void Add(const AxisBox& box) noexcept {
    low = EachAxis<P>(
      [&](auto axis) { return std::min(low.*axis, box.low.*axis); });
    high = EachAxis<P>(
      [&](auto axis) { return std::max(high.*axis, box.high.*axis); });
  }

  constexpr bool Covers(const P& point) const noexcept {
    return Covers(AxisBox{point, point});
  }

  constexpr bool Covers(const AxisBox& box) const noexcept {
    return AllAxes<P>([&](auto axis) {
      return box.low.*axis >= low.*axis && box.high.*axis <= high.*axis;
    });
  }

  constexpr bool Meets(const AxisBox& box) const noexcept {
    return AllAxes<P>([&](auto axis) {
      return low.*axis <= box.high.*axis && box.low.*axis <= high.*axis;
    });
  }

  constexpr AxisBox Grown(double margin) const noexcept {
    return {EachAxis<P>([&](auto axis) { return low.*axis - margin; }),
            EachAxis<P>([&](auto axis) { return high.*axis + margin; })};
  }

  constexpr AxisBox Widened(double distance) const noexcept {
    constexpr auto kRounding = 4 * std::numeric_limits<double>::epsilon();
    return distance == 0
             ? *this
             : Grown(distance + kRounding * (distance + Magnitude()));
  }

  constexpr double Reach() const noexcept {
    return SumOfAxes<P>([&](auto axis) { return high.*axis - low.*axis; });
  }

  constexpr P GapsTo(const AxisBox& box) const noexcept {
    return EachAxis<P>([&](auto axis) {
      return std::max(
        {0.0, box.low.*axis - high.*axis, low.*axis - box.high.*axis});
    });
  }

  constexpr P ReachTo(const AxisBox& box) const noexcept {
    return EachAxis<P>([&](auto axis) {
      return std::max(high.*axis - box.low.*axis, box.high.*axis - low.*axis);
    });
  }

  constexpr double SquaredDistance(const AxisBox& box) const noexcept {
    return SquaredLength(GapsTo(box));
  }

  constexpr double SquaredReach(const AxisBox& box) const noexcept {
    return SquaredLength(ReachTo(box));
  }

  P low;
  P high;
};

using Box = AxisBox<Point>;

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
