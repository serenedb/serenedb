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

#include "iresearch/utils/geo/area_locator.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <span>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/float_box.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

template<size_t Stride>
Crossings CrossVertices(const duckdb::const_data_ptr_t xs,
                        const duckdb::const_data_ptr_t ys, size_t count,
                        bool closes, const Point& point) noexcept {
  const auto at = [=](size_t vertex) {
    return Point{duckdb::Load<double>(xs + vertex * Stride),
                 duckdb::Load<double>(ys + vertex * Stride)};
  };
  auto before = closes ? count - 1 : 0;
  if (at(before) == point) {
    return {.on_edge = true};
  }
  bool was_above = at(before).y > point.y;
  bool odd = false;
  for (size_t vertex = closes ? 0 : 1; vertex != count; ++vertex) {
    const auto y = duckdb::Load<double>(ys + vertex * Stride);
    if (y == point.y) [[unlikely]] {
      const auto from = at(before);
      const auto to = at(vertex);
      const auto [left, right] = std::minmax(from.x, to.x);
      if (to.x == point.x ||
          (from.y == y && left <= point.x && point.x <= right)) {
        return {.on_edge = true};
      }
    }
    if (const bool above = y > point.y; above != was_above) {
      const auto side = Side(at(before), at(vertex), point);
      if (side == 0) {
        return {.on_edge = true};
      }
      odd ^= (side > 0) == above;
      was_above = above;
    }
    before = vertex;
  }
  return {.odd = odd};
}

Crossings Cross(const Vertices& vertices, bool closes,
                const Point& point) noexcept {
  constexpr auto kNumber = sizeof(double);
  const auto xs = vertices.DataAt(0, 0);
  const auto ys = vertices.DataAt(1, 0);
  const auto count = vertices.size();
  switch (vertices.Stride()) {
    case kNumber:
      return CrossVertices<kNumber>(xs, ys, count, closes, point);
    case 2 * kNumber:
      return CrossVertices<2 * kNumber>(xs, ys, count, closes, point);
    case 3 * kNumber:
      return CrossVertices<3 * kNumber>(xs, ys, count, closes, point);
    default:
      SDB_ASSERT(vertices.Stride() == 4 * kNumber);
      return CrossVertices<4 * kNumber>(xs, ys, count, closes, point);
  }
}

bool AreFinite(const Vertices& vertices) noexcept {
  constexpr auto kExponent =
    std::bit_cast<uint64_t>(std::numeric_limits<double>::infinity());
  bool finite = true;
  for (size_t axis = 0; axis != 2; ++axis) {
    for (size_t at = 0; at != vertices.size(); ++at) {
      const auto bits = duckdb::Load<uint64_t>(vertices.DataAt(axis, at));
      finite &= (bits & kExponent) != kExponent;
    }
  }
  return finite;
}

struct BoundaryCount {
  void Add(uint32_t polygonal) noexcept {
    count += count == 0 || last != polygonal;
    last = polygonal;
  }

  uint32_t count = 0;
  uint32_t last = 0;
};

}  // namespace

Crossings CrossPath(const Vertices& path, const Point& point) noexcept {
  return Cross(path, /*closes=*/false, point);
}

Crossings CrossRing(const Vertices& ring, const Point& point) noexcept {
  return Cross(ring, /*closes=*/true, point);
}

void PointInArea::Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
  using enum duckdb::GeometryType;
  EndPolygon();
  _is_area &= shape.type == POLYGON || shape.type == MULTIPOLYGON;
  _is_shell = true;
}

void PointInArea::Part(const Vertices& ring) noexcept {
  const bool empty = ring.size() == 0;
  if (std::exchange(_is_shell, false)) {
    _has_shell = !empty;
  }
  if (empty || !_has_shell || !_is_area) {
    return;
  }
  _is_area = _all_finite || AreFinite(ring);
  if (!_is_area || _is_on_edge) {
    return;
  }
  const auto found = CrossRing(ring, _point);
  _has_vertices = true;
  _is_inside ^= found.odd;
  _is_on_edge = found.on_edge;
}

void PointInArea::EndPolygon() noexcept {
  _touches |= _is_on_edge;
  _is_found |= _is_inside && !_is_on_edge;
  _is_inside = false;
  _is_on_edge = false;
}

std::optional<Location> PointInArea::Found() noexcept {
  EndPolygon();
  if (!_is_area || !_has_vertices) {
    return std::nullopt;
  }
  if (_is_found) {
    return Location::Interior;
  }
  return _touches ? Location::Boundary : Location::Exterior;
}

Stripes::Stripes(std::span<const Run> runs, const double* xs, const double* ys,
                 const Box& bounds)
  : _low{bounds.low.y} {
  constexpr double kEdgesPerStripe = 8;
  constexpr double kMostRepeated = 4;
  double edges = 0;
  double climbs = 0;
  ForEachPolygon(runs, [&](std::span<const Run> rings) {
    for (const auto& ring : rings) {
      edges += ring.size - 1;
      for (uint32_t at = 1; at != ring.size; ++at) {
        climbs += std::abs(ys[ring.first + at] - ys[ring.first + at - 1]);
      }
    }
    return true;
  });
  const auto height = bounds.high.y - bounds.low.y;
  const auto wanted =
    std::min(edges / kEdgesPerStripe,
             climbs > 0 ? kMostRepeated * edges * (height / climbs) : 0);
  const auto count = wanted > 1 ? static_cast<uint32_t>(wanted) : 1;
  _last = count - 1;
  _per_unit = height > 0 ? count / height : 0;
  Divide(runs, ys);
  if (_per_unit > 0 && bounds.IsFinite()) {
    FindGaps(xs, ys, bounds);
  }
}

void Stripes::Divide(std::span<const Run> runs, const double* ys) {
  const auto origin = runs.front().first;
  const auto size = runs.back().first + runs.back().size - origin;
  ScratchVector<uint32_t> stripe_of(size);
  for (uint32_t at = 0; at != size; ++at) {
    stripe_of[at] = StripeOf(ys[origin + at]);
  }

  struct Found {
    Chain chain;
    uint32_t stripe;
  };
  constexpr auto kNone = std::numeric_limits<uint32_t>::max();
  std::vector<Found> found;
  std::vector<uint32_t> latest(size_t{_last} + 1, kNone);
  _stripes.resize(size_t{_last} + 2);
  const auto add = [&](uint32_t stripe, Chain added) {
    auto& at = latest[stripe];
    if (at != kNone) {
      auto& chain = found[at].chain;
      if (chain.first + chain.edges == added.first) {
        chain.edges += added.edges;
        return;
      }
    }
    at = static_cast<uint32_t>(found.size());
    found.push_back({added, stripe});
    ++_stripes[size_t{stripe} + 1].first_chain;
  };
  uint32_t polygon = 0;
  ForEachPolygon(runs, [&](std::span<const Run> rings) {
    for (const auto& ring : rings) {
      const auto last = ring.first + ring.size - 1;
      for (auto at = ring.first; at != last;) {
        const auto [low, high] =
          std::minmax(stripe_of[at - origin], stripe_of[at - origin + 1]);
        auto end = at + 1;
        while (low == high && end != last &&
               stripe_of[end - origin + 1] == low) {
          ++end;
        }
        for (auto stripe = low; stripe <= high; ++stripe) {
          add(stripe, {.first = at,
                       .edges = end - at,
                       .polygon = polygon,
                       .polygonal = ring.polygonal});
        }
        at = end;
      }
    }
    ++polygon;
    return true;
  });

  uint32_t first = 0;
  for (uint32_t stripe = 0; stripe <= _last; ++stripe) {
    latest[stripe] = first;
    first += _stripes[size_t{stripe} + 1].first_chain;
    _stripes[size_t{stripe} + 1].first_chain = first;
  }
  _chains.resize(found.size());
  for (const auto& [chain, stripe] : found) {
    _chains[latest[stripe]++] = chain;
  }
}

void Stripes::FindGaps(const double* xs, const double* ys, const Box& bounds) {
  constexpr double kPartOfStripe = 1. / 16;
  constexpr double kRounding = 16 * std::numeric_limits<double>::epsilon();
  constexpr double kLongEdge = 4;
  const auto height = 1 / _per_unit;
  const auto reach =
    (0.5 + kPartOfStripe) * height +
    kRounding * std::max(std::abs(bounds.low.y), std::abs(bounds.high.y));
  const auto slack =
    kRounding * std::max(std::abs(bounds.low.x), std::abs(bounds.high.x));
  std::vector<Piece> pieces;
  std::vector<Span> spans;
  for (uint32_t stripe = 0; stripe <= _last; ++stripe) {
    const auto middle = _low + (stripe + 0.5) * height;
    if (StripeOf(middle) != stripe) {
      continue;
    }
    bool finite = true;
    pieces.clear();
    for (const auto& chain : ChainsOf(stripe)) {
      const auto last = chain.first + chain.edges;
      auto low = xs[chain.first];
      auto high = low;
      for (auto at = chain.first; at != last; ++at) {
        const Point from{xs[at], ys[at]};
        const Point to{xs[at + 1], ys[at + 1]};
        auto [left, right] = std::minmax({from.x, to.x});
        if (std::abs(to.y - from.y) > kLongEdge * height) {
          const auto x_at = [&](double y) {
            const auto [bottom, top] = std::minmax(from.y, to.y);
            return from.x + (std::clamp(y, bottom, top) - from.y) /
                              (to.y - from.y) * (to.x - from.x);
          };
          const auto [first, second] =
            std::minmax({x_at(middle - reach), x_at(middle + reach)});
          left = std::max(left, first - slack);
          right = std::min(right, second + slack);
          low = at == chain.first ? left : low;
          high = at == chain.first ? right : high;
        }
        low = std::min(low, left);
        high = std::max(high, right);
      }
      finite &= low <= high;
      pieces.push_back(
        {.span = {RoundedDown(low), RoundedUp(high)},
         .polygon = chain.polygon,
         .crosses = (ys[chain.first] > middle) != (ys[last] > middle)});
    }
    if (finite) {
      SetGaps(_stripes[stripe], pieces, spans);
    }
  }
}

void Stripes::SetGaps(Stripe& stripe, std::span<const Piece> pieces,
                      std::vector<Span>& spans) const {
  spans.clear();
  for (const auto& piece : pieces) {
    spans.push_back(piece.span);
  }
  ordering::UnstableSort(
    std::span{spans},
    [](const Span& left, const Span& right) { return left.low < right.low; });
  auto& [widest, second] = stripe.gaps;
  stripe.edges = {};
  for (const auto& span : spans) {
    const Span gap{stripe.edges.high, span.low};
    if (stripe.edges.high == -kInfinity) {
      stripe.edges = span;
      continue;
    }
    if (gap.Width() > widest.Width()) {
      second = std::exchange(widest, gap);
    } else if (gap.Width() > second.Width()) {
      second = gap;
    }
    stripe.edges.Add(span);
  }
  for (size_t gap = 0; gap != stripe.gaps.size(); ++gap) {
    const auto left = stripe.gaps[gap].low;
    bool inside = false;
    bool odd = false;
    for (size_t at = 0; at != pieces.size(); ++at) {
      const auto& piece = pieces[at];
      if (at != 0 && piece.polygon != pieces[at - 1].polygon) {
        inside |= std::exchange(odd, false);
      }
      odd ^= piece.crosses && piece.span.high <= left;
    }
    stripe.insides |= uint32_t{inside || odd} << gap;
  }
}

InAreas Stripes::Locate(const double* xs, const double* ys, const Point& point,
                        std::optional<uint32_t> skipped) const noexcept {
  const auto stripe = StripeOf(point.y);
  if (!skipped) {
    if (const auto inside = _stripes[stripe].IsInside(point.x)) {
      return {.inside = *inside};
    }
  }
  const auto chains = ChainsOf(stripe);
  BoundaryCount boundaries;
  for (size_t at = 0; at != chains.size();) {
    const auto [polygon, polygonal] =
      std::pair{chains[at].polygon, chains[at].polygonal};
    Crossings found;
    for (; at != chains.size() && chains[at].polygon == polygon; ++at) {
      if (polygonal != skipped && !found.on_edge) {
        const auto& chain = chains[at];
        const auto crossings = CrossPath(
          {xs + chain.first, ys + chain.first, chain.edges + 1}, point);
        found.odd ^= crossings.odd;
        found.on_edge = crossings.on_edge;
      }
    }
    if (found.on_edge) {
      boundaries.Add(polygonal);
    } else if (found.odd) {
      return {.inside = true};
    }
  }
  return {.boundaries = boundaries.count};
}

namespace {

bool HasManyVertices(std::span<const Run> rings) noexcept {
  constexpr uint32_t kFew = 32;
  return rings.back().first + rings.back().size - rings.front().first > kFew;
}

}  // namespace

void AreaLocator::Prepare(std::span<const Run> rings, const double* xs,
                          const double* ys, const Box& bounds) {
  if (!_stripes && !rings.empty() && HasManyVertices(rings)) {
    _stripes.emplace(rings, xs, ys, bounds);
  }
}

InAreas AreaLocator::Locate(std::span<const Run> rings, const double* xs,
                            const double* ys, const Box& bounds,
                            const Point& point,
                            std::optional<uint32_t> skipped) {
  if (rings.empty() || !bounds.Covers(point)) {
    return {};
  }
  if (!_stripes && HasManyVertices(rings)) {
    constexpr uint32_t kLocatedDirectly = 16;
    if (++_located > kLocatedDirectly) {
      Prepare(rings, xs, ys, bounds);
    }
  }
  if (_stripes) {
    return _stripes->Locate(xs, ys, point, skipped);
  }
  BoundaryCount boundaries;
  bool found = false;
  ForEachPolygon(rings, [&](std::span<const Run> polygon) {
    if (polygon[0].polygonal == skipped) {
      return true;
    }
    bool inside = false;
    for (const auto& ring : polygon) {
      const auto crossings =
        CrossPath({xs + ring.first, ys + ring.first, ring.size}, point);
      if (crossings.on_edge) {
        boundaries.Add(ring.polygonal);
        return true;
      }
      inside ^= crossings.odd;
    }
    found = inside;
    return !inside;
  });
  return {.inside = found, .boundaries = boundaries.count};
}

}  // namespace irs::geo
