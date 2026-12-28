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

#include <array>
#include <cstddef>

#pragma clang fp contract(off)

namespace irs::geo {
namespace {

class ExactSum {
 public:
  void AddProduct(double left, double right) noexcept {
    const auto product = left * right;
    Add(std::fma(left, right, -product));
    Add(product);
  }

  int Sign() const noexcept {
    return _size == 0 ? 0 : (_terms[_size - 1] > 0 ? 1 : -1);
  }

 private:
  void Add(double term) noexcept {
    size_t kept = 0;
    for (size_t at = 0; at != _size; ++at) {
      const auto sum = term + _terms[at];
      const auto part = sum - term;
      const auto rest = (term - (sum - part)) + (_terms[at] - part);
      if (rest != 0) {
        _terms[kept++] = rest;
      }
      term = sum;
    }
    if (term != 0) {
      _terms[kept++] = term;
    }
    _size = kept;
  }

  std::array<double, 12> _terms;
  size_t _size = 0;
};

struct Precise {
  static Precise Sum(double left, double right) noexcept {
    const auto sum = left + right;
    const auto part = sum - left;
    return {sum, (left - (sum - part)) + (right - part)};
  }

  static Precise Difference(double left, double right) noexcept {
    return Sum(left, -right);
  }

  static Precise Ordered(double high, double low) noexcept {
    const auto sum = high + low;
    return {sum, low - (sum - high)};
  }

  friend Precise operator+(const Precise& left, const Precise& right) noexcept {
    const auto high = Sum(left.high, right.high);
    const auto low = Sum(left.low, right.low);
    const auto rough = Ordered(high.high, high.low + low.high);
    return Ordered(rough.high, rough.low + low.low);
  }

  friend Precise operator-(const Precise& left, const Precise& right) noexcept {
    return left + Precise{-right.high, -right.low};
  }

  friend Precise operator*(const Precise& left, const Precise& right) noexcept {
    const auto product = left.high * right.high;
    const auto rest = std::fma(left.high, right.high, -product);
    return Ordered(product,
                   rest + (left.high * right.low + left.low * right.high));
  }

  friend Precise operator/(const Precise& left, const Precise& right) noexcept {
    const auto first = left.high / right.high;
    const auto rest = left - right * Precise{first, 0};
    const auto second = rest.high / right.high;
    const auto last = rest - right * Precise{second, 0};
    return Ordered(first, second) + Precise{last.high / right.high, 0};
  }

  double high;
  double low;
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
  ExactSum area;
  area.AddProduct(from.x, to.y);
  area.AddProduct(-from.x, point.y);
  area.AddProduct(-point.x, to.y);
  area.AddProduct(-from.y, to.x);
  area.AddProduct(from.y, point.x);
  area.AddProduct(point.y, to.x);
  return area.Sign();
}

Point LinesCrossing(const Point& from, const Point& to, const Point& other_from,
                    const Point& other_to) noexcept {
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
  return {std::clamp(x, std::max(box.low.x, other.low.x),
                     std::min(box.high.x, other.high.x)),
          std::clamp(y, std::max(box.low.y, other.low.y),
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
