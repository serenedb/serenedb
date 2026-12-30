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
#include <absl/functional/function_ref.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numeric>
#include <utility>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"

namespace irs::geo {
namespace {

constexpr double kInfinity = std::numeric_limits<double>::infinity();

}  // namespace

void NearShapes::Clear() {
  _boxes.clear();
  _is_shape.clear();
  _blobs.clear();
  _heap.Destroy();
  _bounds = Box::Nothing();
  _only_points = true;
}

void NearShapes::AddNowhere(bool is_shape) {
  _boxes.push_back(Box::Nothing());
  _is_shape.push_back(is_shape);
  _blobs.emplace_back();
}

void NearShapes::Add(const GeometryRow& row) {
  const bool is_point = row.IsPoint();
  const auto box = [&] {
    if (is_point) {
      const auto vertex = PointOf(row);
      const Point at{vertex.at[0], vertex.at[1]};
      return Box{at, at};
    }
    _shape.Read(row);
    return _shape.HasNaN() ? Box::Nothing() : _shape.Bounds();
  }();
  if (!box.IsFinite()) {
    AddNowhere(/*is_shape=*/true);
    return;
  }
  _boxes.push_back(box);
  _bounds.Add(box);
  _is_shape.push_back(1);
  if (is_point) {
    _blobs.emplace_back();
    return;
  }
  _only_points = false;
  row.Read(_writer);
  _blobs.push_back(_writer.Finish());
}

class NearShapes::Probe {
 public:
  explicit Probe(const NearShapes& shapes) noexcept : _shapes{shapes} {}

  bool AreNear(uint32_t row, uint32_t other) {
    if (_shapes._blobs[row].GetSize() == 0 &&
        _shapes._blobs[other].GetSize() == 0) {
      return SquaredGap(_shapes._boxes[row].low, _shapes._boxes[other].low) <=
             _shapes._distance * _shapes._distance;
    }
    if (_loaded != row) {
      Load(row, _shape);
      _loaded = row;
    }
    Load(other, _other);
    return _distances.Within(_shape, _other, _shapes._distance);
  }

  template<typename OnNear>
  void ForEachCandidate(uint32_t row, OnNear&& on_near) {
    const auto& own = _shapes._boxes[row];
    const auto squared = _shapes._distance * _shapes._distance;
    bool goes_on = true;
    _shapes._tree.ForEachLeaf(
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

 private:
  void Load(uint32_t row, PlaneShape& shape) const {
    shape.Clear();
    const auto& blob = _shapes._blobs[row];
    if (blob.GetSize() != 0) {
      BlobStream{blob, shape}.Read();
      return;
    }
    shape.Begin({duckdb::GeometryType::POINT, duckdb::VertexType::XY}, 1);
    shape.Part(VerticesOf({&_shapes._boxes[row].low, 1}));
    shape.End();
  }

  const NearShapes& _shapes;
  std::vector<EdgeTree::Node> _open;
  PlaneShape _shape;
  PlaneShape _other;
  uint32_t _loaded = kNoOwner;
  PlaneDistance _distances;
};

void NearShapes::ClusterShapes(size_t fewest, Parallel parallel) {
  constexpr size_t kRowsPerTask = 256;
  const auto count = _boxes.size();
  _clusters.Reset(static_cast<uint32_t>(count));
  _is_dense.resize(count);
  _tree.Clear();
  for (uint32_t row = 0; row != count; ++row) {
    if (HasPlace(row)) {
      _tree.Add(row, _boxes[row]);
    }
  }
  _tree.Finish();
  const auto for_each_row = [&](auto&& on_row) {
    ForEachRange(parallel, count, kRowsPerTask, [&](size_t begin, size_t end) {
      Probe probe{*this};
      for (auto row = static_cast<uint32_t>(begin); row != end; ++row) {
        on_row(probe, row);
      }
    });
  };
  for_each_row([&](Probe& probe, uint32_t row) {
    size_t near = HasPlace(row);
    if (near != 0 && near < fewest) {
      probe.ForEachCandidate(row, [&](uint32_t other) {
        near += other != row && probe.AreNear(row, other);
        return near < fewest;
      });
    }
    _is_dense[row] = near != 0 && near >= fewest;
  });
  for_each_row([&](Probe& probe, uint32_t row) {
    if (_is_dense[row] == 0) {
      return;
    }
    probe.ForEachCandidate(row, [&](uint32_t other) {
      if (other > row && _is_dense[other] != 0 &&
          _clusters.Find(row) != _clusters.Find(other) &&
          probe.AreNear(row, other)) {
        _clusters.UniteShared(row, other);
      }
      return true;
    });
  });
  for_each_row([&](Probe& probe, uint32_t row) {
    if (_is_dense[row] != 0) {
      _owner[row] = _clusters.Find(row);
      return;
    }
    auto best = kNoOwner;
    if (HasPlace(row)) {
      probe.ForEachCandidate(row, [&](uint32_t other) {
        if (_is_dense[other] != 0) {
          const auto owner = _clusters.Find(other);
          if (owner < best && probe.AreNear(row, other)) {
            best = owner;
          }
        }
        return true;
      });
    }
    _owner[row] = best;
  });
}

std::span<const int32_t> NearShapes::Cluster(duckdb::ClientContext& context,
                                             double distance, int64_t fewest) {
  const auto count = _boxes.size();
  const auto parallel = [&](size_t tasks, absl::FunctionRef<void(size_t)> run) {
    ParallelFor(context, tasks, [&](size_t task) {
      context.InterruptCheck();
      run(task);
    });
  };
  const auto needed = static_cast<size_t>(std::max<int64_t>(fewest, 1));
  _distance = distance;
  _owner.resize(count);
  if (!_only_points || !_points.Find(_boxes, _bounds, distance, needed,
                                     parallel, _owner.data())) {
    ClusterShapes(needed, parallel);
  }
  for (uint32_t row = 0; row != count; ++row) {
    if (!HasPlace(row)) {
      _owner[row] = fewest <= 1 && _is_shape[row] != 0 ? row : kNoOwner;
    }
  }
  Number();
  return _numbers;
}

void NearShapes::Number() {
  std::vector<int32_t> number_of(_owner.size(), kNoCluster);
  _numbers.resize(_owner.size());
  int32_t next = 0;
  for (size_t row = 0; row != _owner.size(); ++row) {
    if (_owner[row] == kNoOwner) {
      _numbers[row] = kNoCluster;
      continue;
    }
    auto& number = number_of[_owner[row]];
    if (number == kNoCluster) {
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

void CenterClusters::AssignAll() noexcept {
  for (uint32_t member = 0; member != _places.size(); ++member) {
    Assign(member);
  }
}

void CenterClusters::FillEmpty() {
  std::vector<uint8_t> is_used;
  while (true) {
    is_used.assign(_centers.size(), 0);
    for (const auto center : _center_of) {
      is_used[center] = 1;
    }
    const auto empty = absl::c_find(is_used, 0);
    if (empty == is_used.end()) {
      return;
    }
    size_t farthest = 0;
    double most = 0;
    for (size_t member = 0; member != _places.size(); ++member) {
      const auto gap = Gap(_places[member], _centers[_center_of[member]]);
      if (gap > most) {
        most = gap;
        farthest = member;
      }
    }
    SDB_ASSERT(most > 0);
    _centers[static_cast<size_t>(empty - is_used.begin())] = _places[farthest];
    AssignAll();
  }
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
  AssignAll();
  _half_gaps.resize(_centers.size());
  for (int round = 0; round != kMostRounds; ++round) {
    context.InterruptCheck();
    FillEmpty();
    if (!MoveCenters()) {
      break;
    }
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
  _numbers.assign(_rows.size(), kNoCluster);
  if (_places.empty()) {
    return _numbers;
  }
  Seed(std::min<uint32_t>(count, _places.size()));
  Settle(context);
  while (max_radius > 0 && _centers.size() < _places.size() &&
         SplitWide(max_radius)) {
    Settle(context);
  }
  std::vector<int32_t> number_of(_centers.size(), kNoCluster);
  int32_t next = 0;
  for (size_t row = 0; row != _rows.size(); ++row) {
    if (_rows[row] == kNowhere) {
      continue;
    }
    auto& number = number_of[_center_of[_rows[row]]];
    if (number == kNoCluster) {
      number = next++;
    }
    _numbers[row] = number;
  }
  return _numbers;
}

}  // namespace irs::geo
