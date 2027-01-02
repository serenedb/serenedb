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

#include "iresearch/utils/geo/globe_distance.hpp"

#include <absl/algorithm/container.h>
#include <s2/s2edge_crosser.h>
#include <s2/s2edge_crossings.h>
#include <s2/s2edge_distances.h>
#include <s2/s2latlng_rect.h>
#include <s2/s2latlng_rect_bounder.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <numbers>
#include <span>

#include "iresearch/utils/geo/elementary.hpp"
#include "iresearch/utils/geo/globe_covers.hpp"

namespace irs::geo {
namespace {

constexpr double kReachSlack = 1e-9;
constexpr double kDrawingSlack = 1e-13;

constexpr double kInfinity = std::numeric_limits<double>::infinity();
constexpr uint32_t kMostEdges = 2 * EdgeTreeParts::kFanout;
constexpr size_t kMostCorners = kMostEdges + 1;

double GapOf(double sine) noexcept {
  return 2 * sine / (1 + std::sqrt(std::max(1 - sine, 0.0)));
}

struct SlopeTable {
  static constexpr double kFarthest = 3.9;
  static constexpr size_t kSteps = 512;
  static constexpr double kStepsPerGap = kSteps / kFarthest;

  static const SlopeTable& Get() {
    static const SlopeTable kTable;
    return kTable;
  }

  static SpheroidGap::Slopes SlopesAt(double gap) noexcept {
    constexpr double kLeast = 1e-10;
    const auto sine = std::sqrt(std::min(gap / 4, 1.0));
    const auto cos = std::max(std::sqrt(1 - sine * sine), kLeast);
    const auto angle_by_sine = sine > kLeast ? std::asin(sine) / sine : 1;
    return {
      .across = cos * (3 * cos + angle_by_sine),
      .along = (3 - angle_by_sine / cos) / 4,
    };
  }

  SlopeTable() noexcept {
    constexpr double kRounding = 1e-3;
    double steepest = 0;
    for (size_t at = 0; at != steps.size(); ++at) {
      const auto gap = static_cast<double>(at) / kStepsPerGap;
      steps[at].slopes = SlopesAt(gap);
      if (at != 0) {
        const auto before =
          (gap - 1 / kStepsPerGap) * steps[at - 1].slopes.along;
        const auto along = gap * steps[at].slopes.along;
        steepest = std::max(steepest, (before - along) * kStepsPerGap);
      }
      steps[at].steepest = steepest + kRounding;
    }
  }

  std::array<SpheroidGap::Step, kSteps + 2> steps;
};

struct Foot {
  Foot(const S2Point& point, const S2Point& from, const S2Point& to) noexcept {
    const auto across = (from + to).CrossProd(to - from);
    const auto height = (point - from).DotProd(across);
    const auto squared = across.Norm2();
    sine = height * height / squared;
    z = (point.z() - height / squared * across.z()) /
        std::sqrt(std::max(1 - sine, std::numeric_limits<double>::min()));
  }

  double sine;
  double z;
};

class LeastOnSphere {
 public:
  explicit LeastOnSphere(double limit) noexcept : _limit{limit} {}

  static double Bound(const SpaceBox& left, const SpaceBox& right) noexcept {
    return left.SquaredDistance(right);
  }
  double Limit() const noexcept { return _limit; }
  double WidestGap() const noexcept { return _limit; }

  bool Take(GlobePair pair, double, double,
            std::vector<GlobePair>& kept) noexcept {
    _limit = pair.gap;
    kept.assign(1, pair);
    return _limit == 0;
  }

  bool TakeCorners(GlobePair pair, std::span<const double> gaps, double least,
                   double, const double*,
                   std::vector<GlobePair>& kept) noexcept {
    pair.gap = least;
    pair.edge +=
      static_cast<uint32_t>(absl::c_find(gaps, least) - gaps.begin());
    return Take(pair, 0, 0, kept);
  }

 private:
  double _limit;
};

class LeastOnSpheroid {
 public:
  explicit LeastOnSpheroid(const SpheroidGap& gap) noexcept : _gap{gap} {}

  double Bound(const SpaceBox& left, const SpaceBox& right) const noexcept {
    return _gap.Bound(left, right);
  }
  double Limit() const noexcept { return _limit; }
  double WidestGap() const noexcept { return _widest; }

  bool Take(GlobePair pair, double from_z, double to_z,
            std::vector<GlobePair>& kept) {
    return Keep(pair, _gap.Of(pair.gap, _gap.SlopesAt(pair.gap), from_z, to_z),
                kept);
  }

  bool TakeCorners(GlobePair pair, std::span<const double> gaps, double least,
                   double from_z, const double* zs,
                   std::vector<GlobePair>& kept) {
    const auto first = pair.edge;
    const auto slopes = _gap.SlopesAt(least);
    const auto take = [&](uint32_t at, const SpheroidGap::Slopes& own) {
      pair.gap = gaps[at];
      pair.edge = first + at;
      return Keep(pair, _gap.Of(pair.gap, own, from_z, zs[at]), kept);
    };
    const auto corners_where = [&](auto&& holds) {
      uint32_t found = 0;
      for (size_t at = 0; at != gaps.size(); ++at) {
        const bool is_one = holds(at);
        found |= uint32_t{is_one} << at;
      }
      return found;
    };
    const auto nearest = static_cast<uint32_t>(std::countr_zero(
      corners_where([&](size_t at) { return gaps[at] == least; })));
    if (take(nearest, slopes)) {
      return true;
    }
    const auto steepest = _gap.SteepestUpTo(_widest);
    auto rest = corners_where([&](size_t at) {
      const SpheroidGap::Slopes own{
        .across = slopes.across,
        .along = slopes.along - steepest * (gaps[at] - least),
      };
      const auto [gap, doubt] = _gap.Of(gaps[at], own, from_z, zs[at]);
      return (gaps[at] < _widest) & (gap - doubt <= _limit);
    });
    for (rest &= ~(uint32_t{1} << nearest); rest != 0; rest &= rest - 1) {
      const auto at = static_cast<uint32_t>(std::countr_zero(rest));
      if (take(at, _gap.SlopesAt(gaps[at]))) {
        return true;
      }
    }
    return false;
  }

 private:
  bool Keep(GlobePair pair, const SpheroidGap::Estimate& estimate,
            std::vector<GlobePair>& kept) {
    const auto [gap, doubt] = estimate;
    pair.least = gap - doubt;
    if (pair.least > _limit) {
      return false;
    }
    if (const auto most = gap + doubt; most < _limit) {
      _limit = most;
      _widest = _gap.WidestOf(most);
      if (kept.size() >= _most_kept) {
        constexpr size_t kFew = 32;
        std::erase_if(
          kept, [&](const GlobePair& other) { return other.least > _limit; });
        _most_kept = std::max(kFew, 2 * kept.size());
      }
    }
    kept.push_back(pair);
    return pair.gap == 0;
  }

  SpheroidGap _gap;
  double _limit = kInfinity;
  double _widest = kInfinity;
  size_t _most_kept = 0;
};

class AnyWithin {
 public:
  explicit AnyWithin(const GlobeReach& reach) noexcept
    : _reach{reach}, _limit{std::nextafter(reach.possible_gap, kInfinity)} {}

  static double Bound(const SpaceBox& left, const SpaceBox& right) noexcept {
    return left.SquaredDistance(right);
  }
  double Limit() const noexcept { return _limit; }
  double WidestGap() const noexcept { return _limit; }

  bool Take(const GlobePair& pair, double from_z, double to_z,
            std::vector<GlobePair>& kept) {
    const auto holds = _reach.Holds(pair.gap, from_z, to_z);
    if (!holds) {
      kept.push_back(pair);
    }
    return holds.value_or(false);
  }

  bool TakeCorners(GlobePair pair, std::span<const double> gaps, double,
                   double from_z, const double* zs,
                   std::vector<GlobePair>& kept) {
    for (size_t at = 0; at != gaps.size(); ++at) {
      pair.gap = gaps[at];
      if (pair.gap < _limit && Take(pair, from_z, zs[at], kept)) {
        return true;
      }
      ++pair.edge;
    }
    return false;
  }

 private:
  const GlobeReach& _reach;
  double _limit;
};

template<typename Wanted>
class Closest {
 public:
  using Leaf = EdgeTreeParts::Leaf;

  static constexpr uint32_t kEdgesAtOnce = kMostEdges;

  Closest(const GlobeShape& left, const GlobeShape& right, Wanted wanted,
          std::vector<GlobePair>& kept) noexcept
    : _left{left}, _right{right}, _wanted{wanted}, _kept{kept} {
    _kept.clear();
  }

  double Bound(const SpaceBox& left, const SpaceBox& right) const noexcept {
    return _wanted.Bound(left, right);
  }
  double Limit() const noexcept { return _wanted.Limit(); }

  bool MayCross() const noexcept {
    return !_left.IsPoint() && !_right.IsPoint() &&
           BoundsOf(_left).SquaredDistance(BoundsOf(_right)) == 0;
  }

  bool Look(const Leaf& left, const Leaf& right, bool may_cross) {
    auto least = kInfinity;
    _is_enough =
      (may_cross && left.connected && right.connected &&
       FindCrossing(left, right)) ||
      LookFrom</*WithCorners=*/true>(_left, left, _right, right,
                                     /*corner_is_left=*/true, least) ||
      (left.connected &&
       FootReach::MayHoldAny(_wanted.WidestGap(), least,
                             LongestEdge(_left, left)) &&
       LookFrom</*WithCorners=*/false>(_right, right, _left, left,
                                       /*corner_is_left=*/false, least));
    return _is_enough;
  }

  bool IsEnough() const noexcept { return _is_enough; }
  const std::optional<GlobeCrossing>& Crossing() const noexcept {
    return _crossing;
  }

 private:
  static SpaceBox BoundsOf(const GlobeShape& shape) noexcept {
    auto bounds = SpaceBox::Nothing();
    for (const auto& run : shape.Runs()) {
      bounds.Add(
        shape.BoxOf(run.first, run.first + run.size, run.role != Role::Point));
    }
    return bounds;
  }

  struct FootReach {
    static constexpr double kSlack = 1 + 1e-6;
    static constexpr double kBulge = 0.25;

    static bool MayHoldAny(double gap, double least, double longest) noexcept {
      const auto bulge = kBulge * longest;
      const auto farthest = gap + bulge * (1 + gap + bulge);
      return least - longest / 4 <= farthest * kSlack;
    }

    explicit FootReach(double gap) noexcept
      : gap{gap}, chord{2 * std::sqrt(gap)} {}

    bool MayHold(double from, double to, double length) const noexcept {
      const auto along = from + length - to;
      const auto ahead = 2 * along - from * length;
      const auto back = 2 * (to + length - from) - to * length;
      const auto bulge = kBulge * length;
      const auto farthest = gap + bulge * (chord + bulge);
      return (std::min(ahead, back) > 0) & (4 * length * from - along * along <=
                                            4 * length * farthest * kSlack);
    }

    double gap;
    double chord;
  };

  static double LongestEdge(const GlobeShape& edges, const Leaf& leaf) {
    const auto* const end = edges.Points().data() + leaf.first;
    double longest = 0;
    for (uint32_t edge = 0; edge != leaf.edges; ++edge) {
      longest = std::max(longest, (end[edge + 1] - end[edge]).Norm2());
    }
    return longest;
  }

  template<bool WithCorners>
  bool LookFrom(const GlobeShape& corners, const Leaf& corner_leaf,
                const GlobeShape& edges, const Leaf& edge_leaf,
                bool corner_is_left, double& least_of_all) {
    const auto count = edge_leaf.edges;
    const auto ends = count + (edge_leaf.connected ? 1 : 0);
    const auto& run = edges.Runs()[edge_leaf.run];
    const bool is_last =
      run.role == Role::Line && edge_leaf.first + ends == run.first + run.size;
    const auto own = is_last ? ends : count;
    const auto* const end = edges.Points().data() + edge_leaf.first;
    std::array<double, kMostEdges> lengths;
    double longest = 0;
    for (uint32_t edge = 0; edge + 1 < ends; ++edge) {
      lengths[edge] = (end[edge + 1] - end[edge]).Norm2();
      longest = std::max(longest, lengths[edge]);
    }
    std::array<double, kMostCorners> zs;
    for (uint32_t at = 0; at != own; ++at) {
      zs[at] = end[at].z();
    }
    const auto last =
      corner_leaf.first + corner_leaf.edges + (corner_leaf.connected ? 1 : 0);
    for (auto corner = corner_leaf.first; corner != last; ++corner) {
      const auto& point = corners.At(corner);
      GlobePair pair{.corner = corner, .corner_is_left = corner_is_left};
      std::array<double, kMostCorners> gaps;
      for (uint32_t at = 0; at != ends; ++at) {
        gaps[at] = (point - end[at]).Norm2();
      }
      auto least = gaps[0];
      for (uint32_t at = 1; at != own; ++at) {
        least = std::min(least, gaps[at]);
      }
      if constexpr (WithCorners) {
        pair.edge = edge_leaf.first;
        if (least < _wanted.WidestGap() &&
            _wanted.TakeCorners(pair, {gaps.data(), own}, least, point.z(),
                                zs.data(), _kept)) {
          return true;
        }
      }
      least = std::min(least, gaps[ends - 1]);
      least_of_all = std::min(least_of_all, least);
      if (!edge_leaf.connected ||
          !FootReach::MayHoldAny(_wanted.WidestGap(), least, longest)) {
        continue;
      }
      uint32_t inside = 0;
      const FootReach reach{_wanted.WidestGap()};
      for (uint32_t edge = 0; edge != count; ++edge) {
        inside |=
          uint32_t{reach.MayHold(gaps[edge], gaps[edge + 1], lengths[edge])}
          << edge;
      }
      pair.in_edge = true;
      for (; inside != 0; inside &= inside - 1) {
        const auto edge = static_cast<uint32_t>(std::countr_zero(inside));
        const Foot foot{point, end[edge], end[edge + 1]};
        pair.gap = GapOf(foot.sine);
        pair.edge = edge_leaf.first + edge;
        if (pair.gap < _wanted.WidestGap() &&
            _wanted.Take(pair, point.z(), foot.z, _kept)) {
          return true;
        }
      }
    }
    return false;
  }

  bool FindCrossing(const Leaf& left, const Leaf& right) {
    for (auto edge = left.first; edge != left.first + left.edges; ++edge) {
      S2EdgeCrosser crosser{&_left.At(edge), &_left.At(edge + 1),
                            &_right.At(right.first)};
      for (auto other = right.first; other != right.first + right.edges;
           ++other) {
        if (crosser.CrossingSign(&_right.At(other + 1)) > 0) {
          _crossing = {.left = edge, .right = other};
          return true;
        }
      }
    }
    return false;
  }

  const GlobeShape& _left;
  const GlobeShape& _right;
  Wanted _wanted;
  std::vector<GlobePair>& _kept;
  std::optional<GlobeCrossing> _crossing;
  bool _is_enough = false;
};

std::optional<Point> FindInside(const GlobeShape& areas,
                                const GlobeShape& other) {
  if (areas.IsEverywhere()) {
    return other.DegreesAt(0);
  }
  if (!areas.HasAreas()) {
    return std::nullopt;
  }
  const auto inside = FindCorner(
    other, [&](const S2Point& corner) { return areas.Contains(corner); });
  return inside ? std::optional{other.DegreesAt(*inside)} : std::nullopt;
}

}  // namespace

SpheroidGap::SpheroidGap(double flattening) noexcept
  : _steps{SlopeTable::Get().steps.data()}, _flattening{flattening} {
  constexpr double kOfTable = 6e-5;
  constexpr double kRounding = 1e-9;
  const auto second = Square(flattening);
  const auto polar2 = Square(1 - flattening);
  _excess = 2.2 * second;
  _doubt =
    second * (4.4 + 2.6 * second / polar2) + kOfTable * flattening + kRounding;
  _widest = 1 / Square(polar2);
}

SpheroidGap::Slopes SpheroidGap::SlopesAt(double gap) const noexcept {
  const auto slopes = [&] {
    if (gap > SlopeTable::kFarthest) [[unlikely]] {
      return SlopeTable::SlopesAt(gap);
    }
    const auto place = gap * SlopeTable::kStepsPerGap;
    const auto step = static_cast<uint32_t>(place);
    const auto part = place - step;
    const auto& from = _steps[step].slopes;
    const auto& to = _steps[step + 1].slopes;
    return Slopes{
      .across = from.across + part * (to.across - from.across),
      .along = from.along + part * (to.along - from.along),
    };
  }();
  return {
    .across = _flattening * slopes.across,
    .along = _flattening * gap * slopes.along,
  };
}

double SpheroidGap::SteepestUpTo(double gap) const noexcept {
  const auto step = static_cast<uint32_t>(std::min(gap, SlopeTable::kFarthest) *
                                          SlopeTable::kStepsPerGap);
  constexpr double kAnywhere = 1e9;
  return _flattening *
         (gap > SlopeTable::kFarthest ? kAnywhere : _steps[step + 1].steepest);
}

double SpheroidGap::Bound(const SpaceBox& left,
                          const SpaceBox& right) const noexcept {
  const auto gap = left.SquaredDistance(right);
  if (gap > SlopeTable::kFarthest) {
    return gap / _widest;
  }
  const auto apart =
    std::max(left.high.z - right.low.z, right.high.z - left.low.z);
  const auto both =
    std::max({left.low.z + right.low.z, -(left.high.z + right.high.z), 0.0});
  const auto [across, along] = SlopesAt(gap);
  return std::max(gap + gap * _excess - gap * _doubt -
                    (across * apart * apart - along * both * both),
                  0.0);
}

double Globe::Distance(const Point& from, const Point& to,
                       bool use_spheroid) const noexcept {
  return GlobeMeter{*this}.Distance(from, to, use_spheroid);
}

double Globe::ShortestPerRadian(bool use_spheroid,
                                const R1Interval& latitudes) const noexcept {
  if (!use_spheroid) {
    return _sphere.Radius();
  }
  const auto least = latitudes.Contains(0) ? 0
                                           : std::min(std::abs(latitudes.lo()),
                                                      std::abs(latitudes.hi()));
  const auto polar = 1 - _spheroid.Flattening();
  const auto sine = std::sin(least);
  const auto rest = 1 - (1 - polar * polar) * sine * sine;
  return _spheroid.EquatorialRadius() * polar * polar /
         (rest * std::sqrt(rest));
}

double Globe::LongestPerRadian(bool use_spheroid,
                               const R1Interval& latitudes) const noexcept {
  if (!use_spheroid) {
    return _sphere.Radius();
  }
  const auto polar = 1 - _spheroid.Flattening();
  const auto sine =
    std::sin(std::max(std::abs(latitudes.lo()), std::abs(latitudes.hi())));
  return _spheroid.EquatorialRadius() /
         std::sqrt(1 - (1 - polar * polar) * sine * sine);
}

double Globe::TurnOf(double distance, bool use_spheroid,
                     const R1Interval& latitudes) const noexcept {
  return distance / ShortestPerRadian(use_spheroid, latitudes) + kReachSlack;
}

S1ChordAngle Globe::ReachOf(double distance, bool use_spheroid,
                            const R1Interval& latitudes) const {
  const auto farthest = TurnOf(distance, use_spheroid, latitudes);
  return farthest < std::numbers::pi
           ? S1ChordAngle(S1Angle::Radians(farthest)).Successor()
           : S1ChordAngle::Infinity();
}

double Globe::WidestGap(double gap, bool use_spheroid) const noexcept {
  const auto stretch =
    LongestPerRadian(use_spheroid) / ShortestPerRadian(use_spheroid);
  const auto angle =
    2 * std::asin(std::min(1.0, std::sqrt(gap) / 2)) * stretch + kReachSlack;
  const auto chord = 2 * std::sin(std::min(angle, std::numbers::pi) / 2);
  return angle < std::numbers::pi ? chord * chord : kInfinity;
}

S2LatLngRect BoundsOnGlobe(const GlobeShape& shape) {
  if (shape.IsEverywhere()) {
    return S2LatLngRect::Full();
  }
  auto bounds = S2LatLngRect::Empty();
  for (const auto& run : shape.Runs()) {
    S2LatLngRectBounder edges;
    for (auto at = run.first; at != run.first + run.size; ++at) {
      if (run.role == Role::Point) {
        bounds.AddPoint(S2LatLng{shape.At(at)});
      } else {
        edges.AddPoint(shape.At(at));
      }
    }
    bounds = bounds.Union(edges.GetBound());
  }
  const S2Point north_pole{0, 0, 1};
  const bool has_north = shape.HasAreas() && shape.Contains(north_pole);
  const bool has_south = shape.HasAreas() && shape.Contains(-north_pole);
  if (has_north || has_south) {
    const auto full = S2LatLngRect::FullLat();
    bounds = {R1Interval{has_south ? full.lo() : bounds.lat().lo(),
                         has_north ? full.hi() : bounds.lat().hi()},
              S1Interval::Full()};
  }
  return bounds;
}

R1Interval LatitudesWithin(const R1Interval& latitudes, S1ChordAngle reach) {
  constexpr double kSlack = 1e-9;
  const auto full = S2LatLngRect::FullLat();
  return reach.length2() < 4
           ? latitudes.Expanded(reach.radians() + kSlack).Intersection(full)
           : full;
}

GlobeSurroundings::GlobeSurroundings(const GlobeShape& shape,
                                     S1ChordAngle reach) {
  if (shape.IsEmpty() || shape.IsEverywhere() || !(reach.length2() < 4)) {
    return;
  }
  const auto own = BoundsOnGlobe(shape);
  _latitudes = LatitudesWithin(own.lat(), reach);
  const auto bounds = own.ExpandedByDistance(reach.ToAngle());
  constexpr double kSlack = 1e-9;
  _south = bounds.lat_lo().degrees() - kSlack;
  _north = bounds.lat_hi().degrees() + kSlack;
  const auto west = bounds.lng_lo().degrees() - kSlack;
  const auto east = bounds.lng_hi().degrees() + kSlack;
  if (!bounds.lng().is_full() && west > -180 && east < 180) {
    _west = west;
    _east = east;
  }
}

double GlobeDistance::GapBetween(const GlobeShape& left,
                                 const GlobeShape& right, double limit) {
  if (left.IsEmpty() || right.IsEmpty()) {
    return kInfinity;
  }
  if (FindInside(left, right) || FindInside(right, left)) {
    return 0;
  }
  Closest closest{left, right, LeastOnSphere{std::nextafter(limit, kInfinity)},
                  _near};
  VisitLeafPairs(left, right, _pairs, closest);
  if (closest.Crossing()) {
    return 0;
  }
  return _near.empty() ? kInfinity : _near.front().gap;
}

GlobeNearest GlobePlaces::Nearest(const Globe& globe,
                                  bool use_spheroid) const noexcept {
  constexpr size_t kAtOnce = 64;
  std::array<double, kAtOnce> meters;
  GlobeNearest nearest{.left = {}, .right = {}, .meters = kInfinity};
  for (size_t begin = 0; begin < Count(); begin += kAtOnce) {
    const auto count = std::min(Count() - begin, kAtOnce);
    globe.Distances(std::span{left}.subspan(begin, count),
                    std::span{right}.subspan(begin, count), use_spheroid,
                    meters.data());
    for (size_t at = 0; at != count; ++at) {
      if (meters[at] < nearest.meters) {
        nearest = {left[begin + at], right[begin + at], meters[at]};
      }
    }
  }
  return nearest;
}

void GlobeDistance::AddKept(const GlobeShape& left, const GlobeShape& right,
                            GlobePlaces& places) const {
  for (const auto& pair : _near) {
    const auto& corners = pair.corner_is_left ? left : right;
    const auto& edges = pair.corner_is_left ? right : left;
    const auto corner = corners.DegreesAt(pair.corner);
    const auto foot =
      pair.in_edge
        ? DegreesOf(S2::Project(corners.At(pair.corner), edges.At(pair.edge),
                                edges.At(pair.edge + 1)))
        : edges.DegreesAt(pair.edge);
    places.Add(pair.corner_is_left ? corner : foot,
               pair.corner_is_left ? foot : corner);
  }
}

bool GlobeDistance::AddNearest(const Globe& globe, const GlobeShape& left,
                               const GlobeShape& right, bool use_spheroid,
                               GlobePlaces& places) {
  if (left.IsEmpty() || right.IsEmpty()) {
    return false;
  }
  const auto touch = [&](const Point& degrees) {
    places.Add(degrees, degrees);
    return true;
  };
  if (const auto inside = FindInside(left, right)) {
    return touch(*inside);
  }
  if (const auto inside = FindInside(right, left)) {
    return touch(*inside);
  }
  const auto find = [&](auto wanted) {
    Closest closest{left, right, wanted, _near};
    VisitLeafPairs(left, right, _pairs, closest);
    if (const auto& crossing = closest.Crossing()) {
      return touch(DegreesOf(S2::GetIntersection(
        left.At(crossing->left), left.At(crossing->left + 1),
        right.At(crossing->right), right.At(crossing->right + 1))));
    }
    std::erase_if(_near, [&](const GlobePair& pair) {
      return pair.least > closest.Limit();
    });
    AddKept(left, right, places);
    return true;
  };
  const auto flattening = globe.OfSpheroid().Flattening();
  return use_spheroid && flattening != 0
           ? find(LeastOnSpheroid{SpheroidGap{flattening}})
           : find(LeastOnSphere{kInfinity});
}

std::optional<GlobeNearest> GlobeDistance::Between(const Globe& globe,
                                                   const GlobeShape& left,
                                                   const GlobeShape& right,
                                                   bool use_spheroid) {
  _places.Clear();
  return AddNearest(globe, left, right, use_spheroid, _places)
           ? std::optional{_places.Nearest(globe, use_spheroid)}
           : std::nullopt;
}

GlobeReach::GlobeReach(const Globe& globe, double distance, bool use_spheroid,
                       const R1Interval& latitudes) noexcept
  : distance{distance},
    certain{
      std::max(0.0, distance / globe.LongestPerRadian(use_spheroid, latitudes) -
                      kDrawingSlack)},
    possible{distance / globe.ShortestPerRadian(use_spheroid, latitudes) +
             kDrawingSlack},
    on_spheroid{use_spheroid ? globe.OfSpheroid().Flattening() : 0},
    use_spheroid{use_spheroid} {
  constexpr double kRounding = 1e-15;
  const auto gap = [](double angle, double rounding) {
    if (angle >= std::numbers::pi) {
      return kInfinity;
    }
    const auto chord = std::max(0.0, 2 * std::sin(angle / 2) + rounding);
    return chord * chord;
  };
  certain_gap = gap(certain, -kRounding);
  possible_gap = gap(possible, kRounding);
  constexpr double kNearest = 1e-8;
  constexpr double kFarthest = 2.5;
  const auto& spheroid = globe.OfSpheroid();
  const auto angle = distance / (use_spheroid ? spheroid.EquatorialRadius()
                                              : globe.OfSphere().Radius());
  if (!(kNearest < angle && angle < kFarthest)) {
    return;
  }
  own_gap = Square(2 * std::sin(angle / 2));
  slopes = on_spheroid.SlopesAt(own_gap);
  slack = 0;
}

std::optional<bool> GlobeDistance::IsNear(const SeenPoint& seen,
                                          const GlobeReach& reach) {
  const auto certain = reach.certain - seen.around;
  const auto find = [&](double farthest, double enough) {
    return _nearest_edge.Find(seen.shape, seen.point, farthest, enough).measure;
  };
  if (seen.shape.HasAreas() &&
      seen.shape.Locate(seen.point) != Location::Exterior) {
    const auto to_edge = Square(certain * seen.stretch);
    return certain >= 0 || find(to_edge, std::nextafter(to_edge, 0)) >= to_edge
             ? std::optional{true}
             : std::nullopt;
  }
  const auto possible = Square((reach.possible + seen.around) * seen.stretch);
  const auto enough = Square(std::max(certain, 0.0));
  const auto gap = find(possible, enough);
  if (gap >= possible) {
    return false;
  }
  return certain >= 0 && gap <= enough ? std::optional{true} : std::nullopt;
}

std::optional<bool> GlobeDistance::IsNear(const GlobeShape& shape,
                                          const S2Point& point,
                                          const GlobeReach& reach,
                                          double around) {
  if (shape.IsPoint()) {
    SDB_ASSERT(around == 0);
    return reach.Holds(shape.At(0), point);
  }
  const auto* const portrait = shape.Drawn();
  if (!portrait) {
    return std::nullopt;
  }
  const auto& [frame, drawing] = *portrait;
  if (!GlobeDrawing::Shows(frame, point)) {
    const auto radius = std::acos(1 / std::sqrt(drawing.LargestStretch()));
    const auto away = frame.Center().Angle(point);
    return away - radius - around > reach.possible ? std::optional{false}
                                                   : std::nullopt;
  }
  const auto place = frame.PlaceOf(point);
  return IsNear(
    {
      .shape = drawing.Shape().Shape(),
      .point = place,
      .stretch = std::max(drawing.LargestStretch(),
                          1 + place.x * place.x + place.y * place.y),
      .around = around,
    },
    reach);
}

std::optional<GlobeDistance::SeenTogether> GlobeDistance::See(
  const GlobeShape& left, const GlobeShape& right) {
  const bool on_left = [&] {
    if (left.IsDrawn() != right.IsDrawn()) {
      return left.IsDrawn();
    }
    const auto left_uses = left.CountUse();
    const auto right_uses = right.CountUse();
    return left_uses != right_uses ? left_uses > right_uses
                                   : left.VertexCount() >= right.VertexCount();
  }();
  const auto* const portrait = (on_left ? left : right).Drawn();
  if (!portrait || !_drawing.Draw(on_left ? right : left, portrait->frame)) {
    return std::nullopt;
  }
  const auto& own = portrait->drawing;
  return SeenTogether{
    .left = (on_left ? own : _drawing).Shape(),
    .right = (on_left ? _drawing : own).Shape(),
    .stretch = std::max(own.LargestStretch(), _drawing.LargestStretch()),
  };
}

std::optional<bool> GlobeDistance::AreNear(const GlobeShape& left,
                                           const GlobeShape& right,
                                           const GlobeReach& reach) {
  if (right.IsPoint()) {
    return IsNear(left, right.At(0), reach);
  }
  if (left.IsPoint()) {
    return IsNear(right, left.At(0), reach);
  }
  const auto seen = See(left, right);
  if (!seen) {
    return std::nullopt;
  }
  const auto gap = _in_plane
                     .Between(seen->left.Shape(), seen->right.Shape(),
                              reach.certain, reach.possible * seen->stretch)
                     .distance;
  if (gap <= reach.certain) {
    return true;
  }
  return std::isinf(gap) ? std::optional{false} : std::nullopt;
}

std::optional<bool> GlobeDistance::IsCovered(const GlobeShape& cover,
                                             const GlobeShape& covered,
                                             const GlobeReach& reach) {
  if (covered.IsPoint()) {
    return IsNear(cover, covered.At(0), reach);
  }
  const auto seen = See(cover, covered);
  if (!seen) {
    return std::nullopt;
  }
  const auto& shape = seen->right.Shape();
  for (uint32_t at = 0; at != shape.VertexCount(); ++at) {
    const auto near = IsNear({.shape = seen->left.Shape(),
                              .point = shape.At(at),
                              .stretch = seen->stretch},
                             reach);
    if (near == std::optional{false}) {
      return false;
    }
  }
  return _relate.Holds(Relation::Covers, seen->left, seen->right)
           ? std::optional{true}
           : std::nullopt;
}

bool GlobeDistance::Covers(const Globe& globe, const GlobeShape& cover,
                           const GlobeShape& covered) {
  if (cover.IsEmpty() || covered.IsEmpty()) {
    return false;
  }
  const auto decided =
    IsCovered(cover, covered, {globe, Globe::kTouching, false});
  return decided ? *decided
                 : geo::Covers(cover, covered,
                               Globe::kTouching / globe.OfSphere().Radius());
}

bool GlobeDistance::Within(const Globe& globe, const GlobeShape& left,
                           const GlobeShape& right, const GlobeReach& reach) {
  if (!(reach.distance >= 0) || left.IsEmpty() || right.IsEmpty()) {
    return false;
  }
  if (const auto decided = AreNear(left, right, reach)) {
    return *decided;
  }
  if (FindInside(left, right) || FindInside(right, left)) {
    return true;
  }
  Closest closest{left, right, AnyWithin{reach}, _near};
  VisitLeafPairs(left, right, _pairs, closest);
  if (closest.IsEnough() || _near.empty()) {
    return closest.IsEnough();
  }
  _places.Clear();
  AddKept(left, right, _places);
  return Globe::Rounded(_places.Nearest(globe, reach.use_spheroid).meters) <=
         reach.distance;
}

}  // namespace irs::geo
