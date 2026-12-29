////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2020 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/snapping.hpp"

#include <absl/algorithm/container.h>

#include <limits>

#include "iresearch/utils/geo/hilbert.hpp"

namespace irs::geo {

void SnapIndex::Clear(double tolerance) {
  _cells.clear();
  _entries.clear();
  _tolerance = tolerance;
}

const Point* SnapIndex::Nearest(const Point& point) const {
  const auto own = CellOf(point);
  const Point* nearest = nullptr;
  auto squared = _tolerance * _tolerance;
  const double reach = _tolerance > 0 ? 1 : 0;
  for (auto dx = -reach; dx <= reach; ++dx) {
    for (auto dy = -reach; dy <= reach; ++dy) {
      const auto found = _cells.find(Cell{own.x + dx, own.y + dy});
      if (found == _cells.end()) {
        continue;
      }
      for (auto at = found->second; at != kLast; at = _entries[at].next) {
        const auto& known = _entries[at].point;
        const auto x = known.x - point.x;
        const auto y = known.y - point.y;
        const auto distance = x * x + y * y;
        if (distance < squared ||
            (distance == squared && (!nearest || known < *nearest))) {
          squared = distance;
          nearest = &known;
        }
      }
    }
  }
  return nearest;
}

void SnapIndex::Add(const Point& point) {
  const auto at = static_cast<uint32_t>(_entries.size());
  const auto [cell, added] = _cells.try_emplace(CellOf(point), at);
  _entries.push_back({point, added ? kLast : cell->second});
  cell->second = at;
}

Point SnapIndex::Snap(const Point& point) {
  if (const auto* nearest = Nearest(point)) {
    return *nearest;
  }
  Add(point);
  return point;
}

void HotPixels::Clear(const Grid& grid) {
  _grid = grid;
  _pixels.clear();
  _by_place.clear();
}

void HotPixels::Add(const Point& point, double z, bool is_node) {
  const auto at = _grid.Round(point);
  const auto [known, added] = _by_place.try_emplace(
    Key{at.x, at.y}, static_cast<uint32_t>(_pixels.size()));
  if (added) {
    _pixels.push_back({at, z, is_node});
  } else {
    _pixels[known->second].is_node = true;
  }
}

void HotPixels::Finish() {
  auto bounds = Box::Nothing();
  for (const auto& pixel : _pixels) {
    bounds.Add(pixel.at);
  }
  const auto x_scale = HilbertScale(bounds.low.x, bounds.high.x);
  const auto y_scale = HilbertScale(bounds.low.y, bounds.high.y);
  const auto code = [&](const Pixel& pixel) {
    return HilbertCode(
      static_cast<uint16_t>((pixel.at.x - bounds.low.x) * x_scale),
      static_cast<uint16_t>((pixel.at.y - bounds.low.y) * y_scale));
  };
  absl::c_sort(_pixels, [&](const Pixel& left, const Pixel& right) {
    const auto left_code = code(left);
    const auto right_code = code(right);
    return left_code != right_code ? left_code < right_code
                                   : left.at < right.at;
  });
  _xs.resize(_pixels.size());
  _ys.resize(_pixels.size());
  for (uint32_t at = 0; at != _pixels.size(); ++at) {
    const auto& place = _pixels[at].at;
    _xs[at] = place.x;
    _ys[at] = place.y;
    _by_place[Key{place.x, place.y}] = at;
  }
  _tree.Clear();
  _tree.Add(0, 0, static_cast<uint32_t>(_pixels.size()), /*connected=*/false,
            _xs.data(), _ys.data());
  _tree.Finish();
}

bool HotPixels::IsNode(const Point& rounded) const {
  const auto found = _by_place.find(Key{rounded.x, rounded.y});
  return found != _by_place.end() && _pixels[found->second].is_node;
}

bool HotPixels::Holds(const Point& pixel, const Point& point) const noexcept {
  const auto dx = point.x * _grid.scale - std::round(pixel.x * _grid.scale);
  const auto dy = point.y * _grid.scale - std::round(pixel.y * _grid.scale);
  return dx >= -0.5 && dx < 0.5 && dy >= -0.5 && dy < 0.5;
}

bool HotPixels::Crosses(const Point& pixel, const Point& from,
                        const Point& to) const noexcept {
  const auto scaled = [&](const Point& point) {
    return Point{point.x * _grid.scale, point.y * _grid.scale};
  };
  auto start = scaled(from);
  auto end = scaled(to);
  if (start.x > end.x) {
    std::swap(start, end);
  }
  const Point centre{std::round(pixel.x * _grid.scale),
                     std::round(pixel.y * _grid.scale)};
  const Point low{centre.x - 0.5, centre.y - 0.5};
  const Point high{centre.x + 0.5, centre.y + 0.5};
  const auto [bottom, top] = std::minmax(start.y, end.y);
  if (start.x >= high.x || end.x < low.x || bottom >= high.y || top < low.y) {
    return false;
  }
  if (start.x == end.x || start.y == end.y) {
    return true;
  }
  const bool rises = start.y < end.y;
  const auto upper_left = Side(start, end, {low.x, high.y});
  if (upper_left == 0) {
    return !rises;
  }
  const auto upper_right = Side(start, end, high);
  if (upper_right == 0) {
    return rises;
  }
  if (upper_left != upper_right) {
    return true;
  }
  const auto lower_left = Side(start, end, low);
  if (lower_left == 0 || lower_left != upper_left) {
    return true;
  }
  const auto lower_right = Side(start, end, {high.x, low.y});
  if (lower_right == 0) {
    return !rises;
  }
  return lower_left != lower_right || lower_right != upper_right;
}

}  // namespace irs::geo
