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

#include "iresearch/utils/geo/clusters.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numbers>
#include <numeric>
#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs::geo {
namespace {

constexpr double kInfinity = std::numeric_limits<double>::infinity();
constexpr uint32_t kRowsPerCheck = 1024;

}  // namespace

void Clusters::Reset(uint32_t count) {
  _parents.resize(count);
  absl::c_iota(_parents, 0U);
}

uint32_t Clusters::Find(uint32_t member) noexcept {
  while (_parents[member] != member) {
    _parents[member] = _parents[_parents[member]];
    member = _parents[member];
  }
  return member;
}

void Clusters::Unite(uint32_t left, uint32_t right) noexcept {
  left = Find(left);
  right = Find(right);
  _parents[std::max(left, right)] = std::min(left, right);
}

void NearShapes::Clear() {
  _boxes.clear();
  _is_shape.clear();
  _blobs.clear();
  _heap.Destroy();
  _only_points = true;
}

void NearShapes::AddNowhere(bool is_shape) {
  _boxes.push_back(Box::Nothing());
  _is_shape.push_back(is_shape);
  _blobs.emplace_back();
}

void NearShapes::Add(const GeometryRow& row) {
  _shape.Read(row);
  const auto& bounds = _shape.Bounds();
  if (_shape.IsEmpty() || _shape.HasNaN() || !bounds.IsFinite()) {
    AddNowhere(/*is_shape=*/true);
    return;
  }
  _boxes.push_back(bounds);
  _is_shape.push_back(1);
  if (row.IsPoint()) {
    _blobs.emplace_back();
    return;
  }
  _only_points = false;
  row.Read(_writer);
  _blobs.push_back(_writer.Finish());
}

void NearShapes::Load(uint32_t row, PlaneShape& shape) const {
  shape.Clear();
  const auto& blob = _blobs[row];
  if (blob.GetSize() != 0) {
    BlobStream{blob, shape}.Read();
    return;
  }
  shape.Begin({duckdb::GeometryType::POINT, duckdb::VertexType::XY}, 1);
  shape.Part(VerticesOf({&_boxes[row].low, 1}));
  shape.End();
}

bool NearShapes::AreNear(uint32_t row, uint32_t other) {
  if (_blobs[row].GetSize() == 0 && _blobs[other].GetSize() == 0) {
    return SquaredGap(_boxes[row].low, _boxes[other].low) <=
           _distance * _distance;
  }
  if (_loaded != row) {
    Load(row, _shape);
    _loaded = row;
  }
  Load(other, _other);
  return _distances.Within(_shape, _other, _distance);
}

template<typename OnNear>
void NearShapes::ForEachCandidate(uint32_t row, OnNear&& on_near) {
  const auto& own = _boxes[row];
  const auto squared = _distance * _distance;
  bool goes_on = true;
  _tree.ForEachLeaf(
    _open,
    [&](const Box& box) {
      return goes_on && own.SquaredDistance(box) <= squared;
    },
    [&](const EdgeTree::Leaf& leaf) {
      if (goes_on) {
        goes_on = on_near(leaf.run);
      }
    });
}

void NearShapes::ClusterShapes(duckdb::ClientContext& context) {
  const auto count = static_cast<uint32_t>(_boxes.size());
  const auto check = [&](uint32_t row) {
    if (row % kRowsPerCheck == 0) {
      context.InterruptCheck();
    }
  };
  _loaded = kNone;
  _tree.Clear();
  for (uint32_t row = 0; row != count; ++row) {
    if (HasPlace(row)) {
      _tree.Add(row, _boxes[row]);
    }
  }
  _tree.Finish();
  for (uint32_t row = 0; row != count; ++row) {
    check(row);
    if (!HasPlace(row)) {
      continue;
    }
    int64_t near = 1;
    if (near < _fewest) {
      ForEachCandidate(row, [&](uint32_t other) {
        near += other != row && AreNear(row, other);
        return near < _fewest;
      });
    }
    _is_dense[row] = near >= _fewest;
  }
  for (uint32_t row = 0; row != count; ++row) {
    check(row);
    if (_is_dense[row] == 0) {
      continue;
    }
    ForEachCandidate(row, [&](uint32_t other) {
      if (other > row && _is_dense[other] != 0 &&
          _clusters.Find(row) != _clusters.Find(other) && AreNear(row, other)) {
        _clusters.Unite(row, other);
      }
      return true;
    });
  }
  for (uint32_t row = 0; row != count; ++row) {
    check(row);
    if (_is_dense[row] != 0) {
      _owner[row] = _clusters.Find(row);
    } else if (HasPlace(row)) {
      auto best = kNone;
      ForEachCandidate(row, [&](uint32_t other) {
        if (_is_dense[other] != 0 && _clusters.Find(other) < best &&
            AreNear(row, other)) {
          best = _clusters.Find(other);
        }
        return true;
      });
      _owner[row] = best;
    }
  }
}

class PointGrid {
 public:
  PointGrid(std::span<const Box> places, double distance)
    : _places{places}, _squared{distance * distance} {
    constexpr double kSlack = 1 - 1e-6;
    auto bounds = Box::Nothing();
    for (const auto& place : places) {
      bounds.Add(place);
    }
    _origin = bounds.low;
    _per_unit = 1 / (distance * kSlack / std::numbers::sqrt2);
    _cell_of.assign(places.size(), kNone);
    for (uint32_t row = 0; row != places.size(); ++row) {
      if (places[row].IsEmpty()) {
        continue;
      }
      const auto [found, added] = _cells.try_emplace(
        KeyOf(places[row].low), static_cast<uint32_t>(_firsts.size()));
      if (added) {
        _firsts.push_back(0);
      }
      _cell_of[row] = found->second;
      ++_firsts[found->second];
    }
    uint32_t first = 0;
    for (auto& size : _firsts) {
      first += std::exchange(size, first);
    }
    _firsts.push_back(first);
    _members.resize(first);
    auto next = _firsts;
    for (uint32_t row = 0; row != places.size(); ++row) {
      if (_cell_of[row] != kNone) {
        _members[next[_cell_of[row]]++] = row;
      }
    }
  }

  std::span<const uint32_t> CellOf(uint32_t row) const noexcept {
    return Members(_cell_of[row]);
  }

  template<typename OnMember>
  void ForEachCell(uint32_t row, OnMember&& on_cell) const {
    const auto [column, line] = KeyOf(_places[row].low);
    for (int64_t dx = -2; dx <= 2; ++dx) {
      for (int64_t dy = -2; dy <= 2; ++dy) {
        if (std::abs(dx) + std::abs(dy) == 4) {
          continue;
        }
        const auto found = _cells.find({column + dx, line + dy});
        if (found != _cells.end() && !on_cell(Members(found->second))) {
          return;
        }
      }
    }
  }

  bool AreNear(uint32_t row, uint32_t other) const noexcept {
    return SquaredGap(_places[row].low, _places[other].low) <= _squared;
  }

 private:
  using Key = std::pair<int64_t, int64_t>;

  static constexpr uint32_t kNone = static_cast<uint32_t>(-1);

  Key KeyOf(const Point& point) const noexcept {
    constexpr double kMost = 1e18;
    return {
      static_cast<int64_t>(std::min((point.x - _origin.x) * _per_unit, kMost)),
      static_cast<int64_t>(std::min((point.y - _origin.y) * _per_unit, kMost))};
  }

  std::span<const uint32_t> Members(uint32_t cell) const noexcept {
    return std::span{_members}.subspan(_firsts[cell],
                                       _firsts[cell + 1] - _firsts[cell]);
  }

  std::span<const Box> _places;
  double _squared;
  double _per_unit = 0;
  Point _origin{};
  containers::FlatHashMap<Key, uint32_t> _cells;
  std::vector<uint32_t> _cell_of;
  std::vector<uint32_t> _firsts;
  std::vector<uint32_t> _members;
};

void NearShapes::ClusterPoints(duckdb::ClientContext& context) {
  const auto count = static_cast<uint32_t>(_boxes.size());
  const PointGrid grid{_boxes, _distance};
  for (uint32_t row = 0; row != count; ++row) {
    if (row % kRowsPerCheck == 0) {
      context.InterruptCheck();
    }
    if (!HasPlace(row)) {
      continue;
    }
    auto near = static_cast<int64_t>(grid.CellOf(row).size());
    if (near < _fewest) {
      near = 0;
      grid.ForEachCell(row, [&](std::span<const uint32_t> cell) {
        for (const auto other : cell) {
          near += grid.AreNear(row, other);
        }
        return near < _fewest;
      });
    }
    _is_dense[row] = near >= _fewest;
  }
  UniteDensePoints();
  for (uint32_t row = 0; row != count; ++row) {
    if (_is_dense[row] != 0) {
      _owner[row] = _clusters.Find(row);
    } else if (HasPlace(row)) {
      auto best = kNone;
      grid.ForEachCell(row, [&](std::span<const uint32_t> cell) {
        for (const auto other : cell) {
          if (_is_dense[other] != 0 && grid.AreNear(row, other)) {
            best = std::min(best, _clusters.Find(other));
            break;
          }
        }
        return true;
      });
      _owner[row] = best;
    }
  }
}

void NearShapes::UniteDensePoints() {
  std::vector<uint32_t> rows;
  std::vector<Point> points;
  for (uint32_t row = 0; row != _boxes.size(); ++row) {
    if (_is_dense[row] != 0) {
      rows.push_back(row);
      points.push_back(_boxes[row].low);
    }
  }
  _mesh.Build(points);
  const auto squared = _distance * _distance;
  const auto unite = [&](uint32_t from, uint32_t to) {
    if (SquaredGap(points[from], points[to]) <= squared) {
      _clusters.Unite(rows[from], rows[to]);
    }
  };
  for (uint32_t at = 0; at != rows.size(); ++at) {
    if (const auto same = _mesh.Same(at); same != at) {
      _clusters.Unite(rows[at], rows[same]);
    }
  }
  if (_mesh.IsFlat()) {
    const auto chain = _mesh.Chain();
    for (size_t at = 1; at < chain.size(); ++at) {
      unite(chain[at - 1], chain[at]);
    }
    return;
  }
  for (uint32_t half = 0; half != _mesh.Halves(); ++half) {
    const auto from = _mesh.From(half);
    const auto to = _mesh.To(half);
    if (from < to && !Triangulation::IsGhostCorner(from) &&
        !Triangulation::IsGhostCorner(to)) {
      unite(from, to);
    }
  }
}

std::span<const int32_t> NearShapes::Cluster(duckdb::ClientContext& context,
                                             double distance, int64_t fewest) {
  const auto count = static_cast<uint32_t>(_boxes.size());
  _distance = distance;
  _fewest = fewest;
  _clusters.Reset(count);
  _is_dense.assign(count, 0);
  _owner.assign(count, kNone);
  if (_only_points && fewest <= 1) {
    for (uint32_t row = 0; row != count; ++row) {
      _is_dense[row] = HasPlace(row);
    }
    UniteDensePoints();
    for (uint32_t row = 0; row != count; ++row) {
      _owner[row] = HasPlace(row) ? _clusters.Find(row) : kNone;
    }
  } else if (_only_points && distance > 0) {
    ClusterPoints(context);
  } else {
    ClusterShapes(context);
  }
  for (uint32_t row = 0; fewest <= 1 && row != count; ++row) {
    if (_is_shape[row] != 0 && !HasPlace(row)) {
      _owner[row] = row;
    }
  }
  Number();
  return _numbers;
}

void NearShapes::Number() {
  std::vector<int32_t> number_of(_owner.size(), Clusters::kNone);
  _numbers.assign(_owner.size(), Clusters::kNone);
  int32_t next = 0;
  for (size_t row = 0; row != _owner.size(); ++row) {
    if (_owner[row] == kNone) {
      continue;
    }
    auto& number = number_of[_owner[row]];
    if (number == Clusters::kNone) {
      number = next++;
    }
    _numbers[row] = number;
  }
}

void CenterClusters::Clear() {
  _rows.clear();
  _places.clear();
  _weights.clear();
}

void CenterClusters::Add(const Place& at, double weight) {
  _rows.push_back(static_cast<uint32_t>(_places.size()));
  _places.push_back(at);
  _weights.push_back(weight);
}

double CenterClusters::Gap(const Place& left, const Place& right) noexcept {
  const auto x = left[0] - right[0];
  const auto y = left[1] - right[1];
  const auto z = left[2] - right[2];
  return std::sqrt(x * x + y * y + z * z);
}

void CenterClusters::Seed(uint32_t count) {
  Place mean{};
  double total = 0;
  for (size_t at = 0; at != _places.size(); ++at) {
    total += _weights[at];
    for (size_t axis = 0; axis != mean.size(); ++axis) {
      mean[axis] += (_places[at][axis] - mean[axis]) * _weights[at] / total;
    }
  }
  _centers.assign(1, mean);
  _center_of.assign(_places.size(), 0);
  _upper.resize(_places.size());
  absl::c_transform(_places, _upper.begin(),
                    [&](const Place& place) { return Gap(place, mean); });
  if (count == 1) {
    return;
  }
  const auto farthest = [&] {
    return static_cast<size_t>(absl::c_max_element(_upper) - _upper.begin());
  };
  _centers.assign(1, _places[farthest()]);
  absl::c_fill(_upper, kInfinity);
  while (true) {
    const auto& center = _centers.back();
    for (size_t at = 0; at != _places.size(); ++at) {
      _upper[at] = std::min(_upper[at], Gap(_places[at], center));
    }
    const auto next = farthest();
    if (_centers.size() == count || _upper[next] == 0) {
      return;
    }
    _centers.push_back(_places[next]);
  }
}

void CenterClusters::Assign(uint32_t member) noexcept {
  auto best = kInfinity;
  auto second = kInfinity;
  uint32_t center = 0;
  for (uint32_t at = 0; at != _centers.size(); ++at) {
    const auto gap = Gap(_places[member], _centers[at]);
    if (gap < best) {
      second = best;
      best = gap;
      center = at;
    } else {
      second = std::min(second, gap);
    }
  }
  _center_of[member] = center;
  _upper[member] = best;
  _lower[member] = second;
}

bool CenterClusters::MoveCenters() {
  std::vector<Place> sums(_centers.size(), Place{});
  std::vector<double> totals(_centers.size(), 0);
  for (size_t at = 0; at != _places.size(); ++at) {
    const auto center = _center_of[at];
    totals[center] += _weights[at];
    for (size_t axis = 0; axis != 3; ++axis) {
      sums[center][axis] += _weights[at] * _places[at][axis];
    }
  }
  std::vector<double> moved(_centers.size());
  double most = 0;
  for (size_t at = 0; at != _centers.size(); ++at) {
    if (totals[at] == 0) {
      moved[at] = 0;
      continue;
    }
    auto next = sums[at];
    for (auto& value : next) {
      value /= totals[at];
    }
    moved[at] = Gap(next, _centers[at]);
    most = std::max(most, moved[at]);
    _centers[at] = next;
  }
  for (size_t at = 0; at != _places.size(); ++at) {
    _upper[at] += moved[_center_of[at]];
    _lower[at] -= most;
  }
  return most > 0;
}

void CenterClusters::Settle(duckdb::ClientContext& context) {
  constexpr int kMostRounds = 1000;
  const auto count = static_cast<uint32_t>(_places.size());
  _center_of.resize(count);
  _upper.resize(count);
  _lower.resize(count);
  for (uint32_t member = 0; member != count; ++member) {
    Assign(member);
  }
  _half_gaps.resize(_centers.size());
  for (int round = 0; round != kMostRounds && MoveCenters(); ++round) {
    context.InterruptCheck();
    for (size_t at = 0; at != _centers.size(); ++at) {
      auto least = kInfinity;
      for (size_t other = 0; other != _centers.size(); ++other) {
        if (other != at) {
          least = std::min(least, Gap(_centers[at], _centers[other]));
        }
      }
      _half_gaps[at] = least / 2;
    }
    bool changed = false;
    for (uint32_t member = 0; member != count; ++member) {
      const auto center = _center_of[member];
      const auto safe = std::max(_half_gaps[center], _lower[member]);
      if (_upper[member] <= safe) {
        continue;
      }
      _upper[member] = Gap(_places[member], _centers[center]);
      if (_upper[member] > safe) {
        Assign(member);
        changed = changed || _center_of[member] != center;
      }
    }
    if (!changed) {
      break;
    }
  }
}

bool CenterClusters::SplitWide(double max_radius) {
  std::vector<uint32_t> farthest(_centers.size(), kNowhere);
  std::vector<double> most(_centers.size(), max_radius);
  for (uint32_t member = 0; member != _places.size(); ++member) {
    const auto center = _center_of[member];
    const auto gap = Gap(_places[member], _centers[center]);
    if (gap > most[center]) {
      most[center] = gap;
      farthest[center] = member;
    }
  }
  const auto before = _centers.size();
  for (const auto member : farthest) {
    if (member != kNowhere) {
      _centers.push_back(_places[member]);
    }
  }
  return _centers.size() != before;
}

std::span<const int32_t> CenterClusters::Cluster(duckdb::ClientContext& context,
                                                 uint32_t count,
                                                 double max_radius) {
  _numbers.assign(_rows.size(), Clusters::kNone);
  if (_places.empty()) {
    return _numbers;
  }
  Seed(std::min<uint32_t>(count, _places.size()));
  Settle(context);
  while (max_radius > 0 && _centers.size() < _places.size() &&
         SplitWide(max_radius)) {
    Settle(context);
  }
  std::vector<int32_t> number_of(_centers.size(), Clusters::kNone);
  int32_t next = 0;
  for (size_t row = 0; row != _rows.size(); ++row) {
    if (_rows[row] == kNowhere) {
      continue;
    }
    auto& number = number_of[_center_of[_rows[row]]];
    if (number == Clusters::kNone) {
      number = next++;
    }
    _numbers[row] = number;
  }
  return _numbers;
}

}  // namespace irs::geo
