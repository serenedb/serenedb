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

#include "iresearch/utils/geo/plane.hpp"

#include <absl/numeric/int128.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <utility>

#include "iresearch/utils/geo/expansion.hpp"
#include "iresearch/utils/geo/precise.hpp"

namespace irs::geo {
namespace {

class WideSum {
 public:
  void Add(double left, double right) noexcept {
    int left_exponent = 0;
    int right_exponent = 0;
    const auto left_part = std::frexp(left, &left_exponent);
    const auto right_part = std::frexp(right, &right_exponent);
    const auto product =
      static_cast<absl::int128>(std::ldexp(left_part, kPrecision)) *
      static_cast<absl::int128>(std::ldexp(right_part, kPrecision));
    const bool is_negative = product < 0;
    auto rest = static_cast<absl::uint128>(is_negative ? -product : product);
    const auto lowest = left_exponent + right_exponent - kLeastExponent;
    const auto shift = lowest % kDigitBits;
    for (auto digit = static_cast<size_t>(lowest / kDigitBits); rest != 0;
         ++digit) {
      const auto placed =
        static_cast<int64_t>(absl::Uint128Low64(rest) & kDigitMask) << shift;
      const auto low = placed & kDigitMask;
      const auto high = placed >> kDigitBits;
      _digits[digit] += is_negative ? -low : low;
      _digits[digit + 1] += is_negative ? -high : high;
      rest >>= kDigitBits;
    }
  }

  int Sign() const noexcept {
    int64_t carry = 0;
    bool is_zero = true;
    for (const auto digit : _digits) {
      const auto sum = digit + carry;
      carry = sum >> kDigitBits;
      is_zero = is_zero && (sum & kDigitMask) == 0;
    }
    return carry < 0 ? -1 : is_zero ? 0 : 1;
  }

 private:
  static constexpr int kPrecision = std::numeric_limits<double>::digits;
  static constexpr int kDigitBits = 32;
  static constexpr int64_t kDigitMask = (int64_t{1} << kDigitBits) - 1;
  static constexpr int kLeastExponent =
    2 * (std::numeric_limits<double>::min_exponent - kPrecision);
  static constexpr int kMostExponent =
    2 * std::numeric_limits<double>::max_exponent;
  static constexpr size_t kDigits =
    (kMostExponent - kLeastExponent) / kDigitBits + 6;

  std::array<int64_t, kDigits> _digits{};
};

struct Extent {
  explicit Extent(std::span<const Point> points) noexcept {
    for (const auto& point : points) {
      for (const auto value : {std::abs(point.x), std::abs(point.y)}) {
        most = std::max(most, value);
        least = value == 0 ? least : std::min(least, value);
        is_finite &= std::isfinite(value);
      }
    }
  }

  double most = 0;
  double least = std::numeric_limits<double>::infinity();
  bool is_finite = true;
};

int CompareWithArc(const Point& node, const Point& toward, const Point& from,
                   const Point& to) noexcept {
  const auto after_from = CompareAngles(node, toward, from);
  if (after_from == 0) {
    return 0;
  }
  const auto after_to = CompareAngles(node, toward, to);
  if (after_to == 0) {
    return 0;
  }
  return after_from > 0 && after_to < 0 ? 1 : -1;
}

}  // namespace

int ExactSide(const Point& from, const Point& to, const Point& point) noexcept {
  constexpr double kMost = 0x1p500;
  constexpr double kLeast = 0x1p-400;
  const Extent extent{std::array{from, to, point}};
  if (extent.is_finite && (extent.most > kMost || extent.least < kLeast)) {
    WideSum area;
    area.Add(to.x, point.y);
    area.Add(-to.x, from.y);
    area.Add(-from.x, point.y);
    area.Add(-to.y, point.x);
    area.Add(to.y, from.x);
    area.Add(from.y, point.x);
    return area.Sign();
  }
  const auto difference = [](double left, double right) {
    return Expansion<2>{Precise::Difference(left, right)};
  };
  return (difference(to.x, from.x) * difference(point.y, from.y) -
          difference(to.y, from.y) * difference(point.x, from.x))
    .Sign();
}

Point LinesCrossing(const Point& from, const Point& to, const Point& other_from,
                    const Point& other_to) noexcept {
  constexpr double kMost = 0x1p300;
  constexpr double kLeast = 0x1p-300;
  const Extent extent{std::array{from, to, other_from, other_to}};
  if (extent.is_finite &&
      (extent.most > kMost || (extent.most < kLeast && extent.most > 0))) {
    const auto exponent = std::ilogb(extent.most);
    const auto scaled = [](const Point& point, int by) {
      return Point{std::scalbn(point.x, by), std::scalbn(point.y, by)};
    };
    return scaled(
      LinesCrossing(scaled(from, -exponent), scaled(to, -exponent),
                    scaled(other_from, -exponent), scaled(other_to, -exponent)),
      exponent);
  }
  const auto dx = Precise::Difference(to.x, from.x);
  const auto dy = Precise::Difference(to.y, from.y);
  const auto other_dx = Precise::Difference(other_to.x, other_from.x);
  const auto other_dy = Precise::Difference(other_to.y, other_from.y);
  const auto along = (Precise::Difference(other_from.x, from.x) * other_dy -
                      Precise::Difference(other_from.y, from.y) * other_dx) /
                     (dx * other_dy - dy * other_dx);
  return {(along * dx + Precise{from.x, 0}).high,
          (along * dy + Precise{from.y, 0}).high};
}

Point CrossingOf(const Point& from, const Point& to, const Point& other_from,
                 const Point& other_to) noexcept {
  const auto [x, y] = LinesCrossing(from, to, other_from, other_to);
  const auto box = Box::Of(from, to);
  const auto other = Box::Of(other_from, other_to);
  const auto within = [](double value, double low, double high) {
    return value > low ? std::min(value, high) : low;
  };
  return {within(x, std::max(box.low.x, other.low.x),
                 std::min(box.high.x, other.high.x)),
          within(y, std::max(box.low.y, other.low.y),
                 std::min(box.high.y, other.high.y))};
}

Meeting MeetingOf(const Point& from, const Point& to, const Point& other_from,
                  const Point& other_to) noexcept {
  const auto box = Box::Of(from, to);
  const auto other = Box::Of(other_from, other_to);
  if (!box.Meets(other)) {
    return {};
  }
  const auto side_from = Side(from, to, other_from);
  const auto side_to = Side(from, to, other_to);
  if (side_from * side_to > 0) {
    return {};
  }
  const auto other_side_from = Side(other_from, other_to, from);
  const auto other_side_to = Side(other_from, other_to, to);
  if (other_side_from * other_side_to > 0) {
    return {};
  }
  Meeting meeting;
  const auto add = [&](const Point& point) {
    if (meeting.count == 0 ||
        (meeting.count == 1 && meeting.points[0] != point)) {
      meeting.points[meeting.count++] = point;
    }
  };
  if (side_from == 0 && side_to == 0) {
    for (const auto& point : {other_from, other_to}) {
      if (box.Covers(point)) {
        add(point);
      }
    }
    for (const auto& point : {from, to}) {
      if (other.Covers(point)) {
        add(point);
      }
    }
    return meeting;
  }
  if (from == other_from || from == other_to) {
    add(from);
  } else if (to == other_from || to == other_to) {
    add(to);
  } else if (side_from == 0) {
    add(other_from);
  } else if (side_to == 0) {
    add(other_to);
  } else if (other_side_from == 0) {
    add(from);
  } else if (other_side_to == 0) {
    add(to);
  } else {
    meeting.proper = true;
    add(CrossingOf(from, to, other_from, other_to));
  }
  return meeting;
}

bool CrossAt(const Point& node, Point from, Point to, const Point& other_from,
             const Point& other_to) noexcept {
  if (CompareAngles(node, from, to) > 0) {
    std::swap(from, to);
  }
  const auto left = CompareWithArc(node, other_from, from, to);
  const auto right = CompareWithArc(node, other_to, from, to);
  return left != 0 && right != 0 && left != right;
}

bool IsOnRight(const Point& node, Point before, Point after,
               const Point& toward) noexcept {
  const bool turned = CompareAngles(node, before, after) > 0;
  if (turned) {
    std::swap(before, after);
  }
  const bool between = CompareAngles(node, toward, before) > 0 &&
                       CompareAngles(node, toward, after) <= 0;
  return between != turned;
}

}  // namespace irs::geo
