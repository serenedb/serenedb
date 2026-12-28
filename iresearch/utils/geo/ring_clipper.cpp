////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2019 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/ring_clipper.hpp"

#include <limits>

namespace irs::geo {

std::span<const RingClipper::Vertex> RingClipper::Clip(const PlaneShape& shape,
                                                       const Run& ring,
                                                       const Box& box) {
  const auto& [low, high] = box;
  _ring.clear();
  for (auto at = ring.first; at != ring.first + ring.size; ++at) {
    _ring.push_back({shape.At(at), shape.ZAt(at)});
  }
  const auto clip = [&](auto&& is_inside, auto&& cut) {
    if (_ring.empty()) {
      return;
    }
    _next.clear();
    const auto add = [&](const Vertex& vertex) {
      if (_next.empty() || _next.back().at != vertex.at) {
        _next.push_back(vertex);
      }
    };
    auto from = _ring.back();
    for (const auto& to : _ring) {
      if (is_inside(to.at)) {
        if (!is_inside(from.at)) {
          add({cut(from.at, to.at), std::numeric_limits<double>::quiet_NaN()});
        }
        add(to);
      } else if (is_inside(from.at)) {
        add({cut(from.at, to.at), std::numeric_limits<double>::quiet_NaN()});
      }
      from = to;
    }
    _ring.swap(_next);
  };
  const auto cut_y = [](const Point& a, const Point& b, double y) {
    return Point{a.x + (y - a.y) * ((b.x - a.x) / (b.y - a.y)), y};
  };
  const auto cut_x = [](const Point& a, const Point& b, double x) {
    return Point{x, a.y + (x - a.x) * ((b.y - a.y) / (b.x - a.x))};
  };
  clip([&](const Point& at) { return at.y > low.y; },
       [&](const Point& a, const Point& b) { return cut_y(a, b, low.y); });
  clip([&](const Point& at) { return at.x < high.x; },
       [&](const Point& a, const Point& b) { return cut_x(a, b, high.x); });
  clip([&](const Point& at) { return at.y < high.y; },
       [&](const Point& a, const Point& b) { return cut_y(a, b, high.y); });
  clip([&](const Point& at) { return at.x > low.x; },
       [&](const Point& a, const Point& b) { return cut_x(a, b, low.x); });
  if (!_ring.empty() && _ring.front().at != _ring.back().at) {
    _ring.push_back(_ring.front());
  }
  return _ring;
}

}  // namespace irs::geo
