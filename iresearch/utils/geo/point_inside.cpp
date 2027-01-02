////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2016 Vivid Solutions
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/point_inside.hpp"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <span>

#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

double ScanHeight(const PlaneShape& shape, std::span<const Run> rings) {
  const auto& box = rings[0].box;
  auto low = box.low.y;
  auto high = box.high.y;
  const auto center = (low + high) / 2;
  for (const auto& ring : rings) {
    if (ring.box.high.y <= center) {
      low = std::max(low, ring.box.high.y);
      continue;
    }
    if (ring.box.low.y > center) {
      high = std::min(high, ring.box.low.y);
      continue;
    }
    const auto* const ys = shape.Ys() + ring.first;
    for (uint32_t at = 0; at != ring.size; ++at) {
      const auto y = ys[at];
      low = y <= center ? std::max(low, y) : low;
      high = y <= center ? high : std::min(high, y);
    }
  }
  return (high + low) / 2;
}

struct Widest {
  Point at;
  double width = -1;
};

Widest WidestAt(const PlaneShape& shape, std::span<const Run> rings) {
  const auto y = ScanHeight(shape, rings);
  containers::SmallVector<double, 32> crossings;
  for (const auto& ring : rings) {
    if (ring.box.high.y <= y || ring.box.low.y > y) {
      continue;
    }
    for (auto at = ring.first; at != ring.first + ring.size - 1; ++at) {
      const auto from = shape.At(at);
      const auto to = shape.At(at + 1);
      if ((from.y > y) == (to.y > y)) {
        continue;
      }
      crossings.push_back(from.x == to.x
                            ? from.x
                            : from.x + (y - from.y) /
                                         ((to.y - from.y) / (to.x - from.x)));
    }
  }
  ordering::UnstableSort(std::span{crossings});
  Widest widest{.at = shape.At(rings[0].first), .width = 0};
  for (size_t at = 0; at + 1 < crossings.size(); at += 2) {
    const auto width = crossings[at + 1] - crossings[at];
    if (width > widest.width) {
      widest = {.at = {(crossings[at] + crossings[at + 1]) / 2, y},
                .width = width};
    }
  }
  return widest;
}

class Nearest {
 public:
  explicit Nearest(const Point& center) noexcept : _center{center} {}

  void Add(const PlaneShape& shape, uint32_t vertex) noexcept {
    const auto at = shape.At(vertex);
    const auto gap = SquaredGap(at, _center);
    if (gap < _least) {
      _least = gap;
      _found = {.at = at, .vertex = vertex};
    }
  }

  const std::optional<PlaceInside>& Found() const noexcept { return _found; }

 private:
  Point _center;
  double _least = std::numeric_limits<double>::infinity();
  std::optional<PlaceInside> _found;
};

}  // namespace

std::optional<PlaceInside> PointInside(const PlaneShape& shape) {
  if (shape.IsEmpty()) {
    return std::nullopt;
  }
  if (shape.HasAreas()) {
    Widest widest;
    ForEachPolygon(shape.Runs(), [&](std::span<const Run> rings) {
      const auto own = WidestAt(shape, rings);
      if (own.width > widest.width) {
        widest = own;
      }
      return true;
    });
    return PlaceInside{.at = widest.at, .vertex = std::nullopt};
  }
  Nearest nearest{*CentroidOnPlane(shape)};
  if (!shape.HasLines()) {
    for (uint32_t at = 0; at != shape.VertexCount(); ++at) {
      nearest.Add(shape, at);
    }
    return nearest.Found();
  }
  for (const bool ends : {false, true}) {
    for (const auto& run : shape.Runs()) {
      if (run.role != Role::Line) {
        continue;
      }
      const auto last = run.first + run.size - 1;
      if (ends) {
        nearest.Add(shape, run.first);
        nearest.Add(shape, last);
        continue;
      }
      for (auto at = run.first + 1; at < last; ++at) {
        nearest.Add(shape, at);
      }
    }
    if (nearest.Found()) {
      break;
    }
  }
  return nearest.Found();
}

}  // namespace irs::geo
