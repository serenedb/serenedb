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
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <limits>
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"

namespace irs::geo {
namespace {

constexpr double kInfinity = std::numeric_limits<double>::infinity();

using Lanes = simd::Vec<double, 4>;

template<typename Number>
using Numbers = std::array<double, sizeof(Number) / sizeof(double)>;

template<typename Number>
inline constexpr size_t kLanesOf = std::tuple_size_v<Numbers<Number>>;

template<typename OnFew>
IRS_FORCE_INLINE void ForEachFew(size_t begin, size_t end, OnFew&& on_few) {
  for (; begin + kLanesOf<Lanes> <= end; begin += kLanesOf<Lanes>) {
    on_few(begin, Lanes{});
  }
  for (; begin != end; ++begin) {
    on_few(begin, double{});
  }
}

template<typename Number>
IRS_FORCE_INLINE bool AnyBelow(const Number& numbers, double limit) noexcept {
  if constexpr (std::is_same_v<Number, double>) {
    return numbers < limit;
  } else {
    return simd::AnyLane(numbers < limit);
  }
}

template<typename Places>
struct SquaredGapsTo {
  template<typename Number>
  IRS_FORCE_INLINE Number At(size_t at) const noexcept {
    const auto dx = simd::Load<Number>(places.xs.data() + at) - from[0];
    const auto dy = simd::Load<Number>(places.ys.data() + at) - from[1];
    const auto dz = simd::Load<Number>(places.zs.data() + at) - from[2];
    return dx * dx + dy * dy + dz * dz;
  }

  std::array<double, 3> from;
  const Places& places;
};

double GapOf(const std::array<double, 3>& left,
             const std::array<double, 3>& right) noexcept {
  const auto x = left[0] - right[0];
  const auto y = left[1] - right[1];
  const auto z = left[2] - right[2];
  return std::sqrt(x * x + y * y + z * z);
}

auto Interruptible(duckdb::ClientContext& context) {
  return [&context](size_t tasks, absl::FunctionRef<void(size_t)> run) {
    ParallelFor(context, tasks, [&](size_t task) {
      context.InterruptCheck();
      run(task);
    });
  };
}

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
    return _shape.Bounds();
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
             _shapes._squared;
    }
    if (_loaded != row) {
      _own = &ShapeOf(row, _shape);
      _loaded = row;
    }
    return _distances.Within(*_own, ShapeOf(other, _other), _shapes._distance);
  }

  template<typename OnNear>
  void ForEachCandidate(uint32_t row, OnNear&& on_near) {
    const auto& own = _shapes._boxes[row];
    const auto squared = _shapes._squared;
    _shapes._tree.AnyLeaf(
      _open,
      [&](const Box& box) { return own.SquaredDistance(box) <= squared; },
      [&](const EdgeTree::Leaf& leaf) { return !on_near(leaf.run); });
  }

 private:
  const PlaneShape& ShapeOf(uint32_t row, PlaneShape& scratch) const {
    if (const auto* const large = _shapes._large[row].get()) {
      return *large;
    }
    _shapes.Load(row, scratch);
    return scratch;
  }

  const NearShapes& _shapes;
  std::vector<EdgeTree::Node> _open;
  PlaneShape _shape;
  PlaneShape _other;
  const PlaneShape* _own = nullptr;
  uint32_t _loaded = kNoOwner;
  PlaneDistance _distances;
};

void NearShapes::Load(uint32_t row, PlaneShape& shape) const {
  shape.Clear();
  if (const auto& blob = _blobs[row]; blob.GetSize() != 0) {
    BlobStream{blob, shape}.Read();
    return;
  }
  shape.Begin({duckdb::GeometryType::POINT, duckdb::VertexType::XY}, 1);
  shape.Part(VerticesOf({&_boxes[row].low, 1}));
  shape.End();
}

void NearShapes::PrepareLarge(Parallel parallel) {
  constexpr size_t kRowsPerTask = 256;
  constexpr size_t kLargeBlob = 1024;
  _large.clear();
  _large.resize(_blobs.size());
  ForEachRange(parallel, _blobs.size(), kRowsPerTask,
               [&](size_t begin, size_t end) {
                 for (auto row = begin; row != end; ++row) {
                   if (_blobs[row].GetSize() > kLargeBlob) {
                     auto shape = std::make_unique<PlaneShape>();
                     Load(static_cast<uint32_t>(row), *shape);
                     shape->PrepareToShare();
                     _large[row] = std::move(shape);
                   }
                 }
               });
}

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
  PrepareLarge(parallel);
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
  const auto parallel = Interruptible(context);
  const auto needed = static_cast<size_t>(std::max<int64_t>(fewest, 1));
  _distance = distance;
  _squared = SquareWithin(distance);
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

void CenterClusters::Places::Clear() {
  xs.clear();
  ys.clear();
  zs.clear();
}

void CenterClusters::Places::Add(const Place& at) {
  xs.push_back(at[0]);
  ys.push_back(at[1]);
  zs.push_back(at[2]);
}

void CenterClusters::Places::Set(size_t at, const Place& place) noexcept {
  xs[at] = place[0];
  ys[at] = place[1];
  zs[at] = place[2];
}

void CenterClusters::Clear() {
  _rows.clear();
  _places.Clear();
  _weights.clear();
}

void CenterClusters::Add(const Place& at, double weight) {
  _rows.push_back(static_cast<uint32_t>(_places.Size()));
  _places.Add(at);
  _weights.push_back(weight);
}

size_t CenterClusters::MembersPerTask() const noexcept {
  constexpr size_t kFewest = 16384;
  constexpr size_t kPerCenter = 8;
  return std::max(kFewest, kPerCenter * _centers.Size());
}

size_t CenterClusters::TakeNearer(const Place& center, Parallel parallel) {
  struct Farthest {
    size_t member = 0;
    double gap = -1;
  };
  const auto size = MembersPerTask();
  const auto count = _places.Size();
  std::vector<Farthest> farthest((count + size - 1) / size);
  ForEachRange(parallel, count, size, [&](size_t begin, size_t end) {
    const SquaredGapsTo<Places> gaps{center, _places};
    auto& own = farthest[begin / size];
    ForEachFew(begin, end, [&](size_t at, auto few) {
      using Number = decltype(few);
      const auto known = simd::Load<Number>(_upper.data() + at);
      const auto gap = gaps.template At<Number>(at);
      const Number least = gap < known ? gap : known;
      simd::Store(_upper.data() + at, least);
      if (!AnyBelow<Number>(-least, -own.gap)) {
        return;
      }
      for (size_t lane = 0; lane != kLanesOf<Number>; ++lane) {
        if (_upper[at + lane] > own.gap) {
          own = {.member = at + lane, .gap = _upper[at + lane]};
        }
      }
    });
  });
  const auto* most = &farthest.front();
  for (const auto& own : farthest) {
    most = own.gap > most->gap ? &own : most;
  }
  return most->member;
}

void CenterClusters::Seed(uint32_t count, Parallel parallel) {
  const auto members = _places.Size();
  Place mean{};
  double total = 0;
  for (size_t at = 0; at != members; ++at) {
    const auto place = _places.At(at);
    total += _weights[at];
    for (size_t axis = 0; axis != mean.size(); ++axis) {
      mean[axis] += (place[axis] - mean[axis]) * _weights[at] / total;
    }
  }
  _centers.Clear();
  _centers.Add(mean);
  if (count == 1) {
    return;
  }
  _upper.assign(members, kInfinity);
  const auto first = TakeNearer(mean, parallel);
  _centers.Set(0, _places.At(first));
  absl::c_fill(_upper, kInfinity);
  while (true) {
    const auto next =
      TakeNearer(_centers.At(_centers.Size() - 1), parallel);
    if (_centers.Size() == count || _upper[next] == 0) {
      return;
    }
    _centers.Add(_places.At(next));
  }
}

void CenterClusters::Assign(uint32_t member) noexcept {
  const SquaredGapsTo<Places> gaps{_places.At(member), _centers};
  auto best = kInfinity;
  auto second = kInfinity;
  size_t center = 0;
  ForEachFew(0, _centers.Size(), [&](size_t at, auto few) {
    using Number = decltype(few);
    const auto squared = gaps.template At<Number>(at);
    if (!AnyBelow(squared, second)) {
      return;
    }
    const auto own = std::bit_cast<Numbers<Number>>(squared);
    for (size_t lane = 0; lane != own.size(); ++lane) {
      const auto gap = own[lane];
      if (gap < best) {
        second = best;
        best = gap;
        center = at + lane;
      } else {
        second = std::min(second, gap);
      }
    }
  });
  _center_of[member] = static_cast<uint32_t>(center);
  _upper[member] = std::sqrt(best);
  _lower[member] = std::sqrt(second);
}

void CenterClusters::AssignAll(Parallel parallel) {
  constexpr size_t kGapsPerTask = 1 << 18;
  const auto members = std::max<size_t>(kGapsPerTask / _centers.Size(), 1);
  ForEachRange(parallel, _places.Size(), members,
               [&](size_t begin, size_t end) {
                 for (auto member = begin; member != end; ++member) {
                   Assign(static_cast<uint32_t>(member));
                 }
               });
}

void CenterClusters::Sum(Parallel parallel) {
  const auto size = MembersPerTask();
  const auto count = _places.Size();
  const auto centers = _centers.Size();
  _shares.assign((count + size - 1) / size * centers, Share{});
  ForEachRange(parallel, count, size, [&](size_t begin, size_t end) {
    auto* const own = _shares.data() + begin / size * centers;
    for (auto at = begin; at != end; ++at) {
      auto& share = own[_center_of[at]];
      const auto place = _places.At(at);
      for (size_t axis = 0; axis != place.size(); ++axis) {
        share.sum[axis] += _weights[at] * place[axis];
      }
      share.weight += _weights[at];
      ++share.members;
    }
  });
  for (auto at = centers; at != _shares.size(); ++at) {
    auto& total = _shares[at % centers];
    for (size_t axis = 0; axis != total.sum.size(); ++axis) {
      total.sum[axis] += _shares[at].sum[axis];
    }
    total.weight += _shares[at].weight;
    total.members += _shares[at].members;
  }
  _shares.resize(centers);
}

void CenterClusters::FillEmpty(Parallel parallel) {
  while (true) {
    Sum(parallel);
    const auto empty = absl::c_find_if(
      _shares, [](const Share& share) { return share.members == 0; });
    if (empty == _shares.end()) {
      return;
    }
    size_t farthest = 0;
    double most = 0;
    for (size_t member = 0; member != _places.Size(); ++member) {
      const auto gap =
        GapOf(_places.At(member), _centers.At(_center_of[member]));
      if (gap > most) {
        most = gap;
        farthest = member;
      }
    }
    SDB_ASSERT(most > 0);
    _centers.Set(static_cast<size_t>(empty - _shares.begin()),
                 _places.At(farthest));
    AssignAll(parallel);
  }
}

bool CenterClusters::MoveCenters(Parallel parallel) {
  _moved.resize(_centers.Size());
  double most = 0;
  for (size_t at = 0; at != _centers.Size(); ++at) {
    auto next = _shares[at].sum;
    for (auto& value : next) {
      value /= _shares[at].weight;
    }
    _moved[at] = GapOf(next, _centers.At(at));
    most = std::max(most, _moved[at]);
    _centers.Set(at, next);
  }
  ForEachRange(parallel, _places.Size(), MembersPerTask(),
               [&](size_t begin, size_t end) {
                 for (auto at = begin; at != end; ++at) {
                   _upper[at] += _moved[_center_of[at]];
                   _lower[at] -= most;
                 }
               });
  return most > 0;
}

void CenterClusters::MeasureHalfGaps(Parallel parallel) {
  constexpr size_t kGapsPerTask = 1 << 18;
  const auto centers = _centers.Size();
  _half_gaps.resize(centers);
  ForEachRange(
    parallel, centers, std::max<size_t>(kGapsPerTask / centers, 1),
    [&](size_t begin, size_t end) {
      for (auto own = begin; own != end; ++own) {
        const SquaredGapsTo<Places> gaps{_centers.At(own), _centers};
        auto least = kInfinity;
        ForEachFew(0, centers, [&](size_t at, auto few) {
          using Number = decltype(few);
          const auto squared = gaps.template At<Number>(at);
          if (!AnyBelow(squared, least)) {
            return;
          }
          const auto others = std::bit_cast<Numbers<Number>>(squared);
          for (size_t lane = 0; lane != others.size(); ++lane) {
            least =
              at + lane == own ? least : std::min(least, others[lane]);
          }
        });
        _half_gaps[own] = std::sqrt(least) / 2;
      }
    });
}

void CenterClusters::Settle(Parallel parallel) {
  constexpr int kMostRounds = 1000;
  const auto count = _places.Size();
  _center_of.resize(count);
  _upper.resize(count);
  _lower.resize(count);
  AssignAll(parallel);
  for (int round = 0; round != kMostRounds; ++round) {
    FillEmpty(parallel);
    if (!MoveCenters(parallel)) {
      break;
    }
    MeasureHalfGaps(parallel);
    std::atomic_bool changed = false;
    ForEachRange(
      parallel, count, MembersPerTask(), [&](size_t begin, size_t end) {
        bool has_changed = false;
        for (auto member = static_cast<uint32_t>(begin); member != end;
             ++member) {
          const auto center = _center_of[member];
          const auto safe = std::max(_half_gaps[center], _lower[member]);
          if (_upper[member] <= safe) {
            continue;
          }
          _upper[member] = GapOf(_places.At(member), _centers.At(center));
          if (_upper[member] > safe) {
            Assign(member);
            has_changed |= _center_of[member] != center;
          }
        }
        if (has_changed) {
          changed.store(true, std::memory_order_relaxed);
        }
      });
    if (!changed.load(std::memory_order_relaxed)) {
      break;
    }
  }
}

bool CenterClusters::SplitWide(double max_radius) {
  const auto before = _centers.Size();
  std::vector<uint32_t> farthest(before, kNowhere);
  std::vector<double> most(before, max_radius);
  for (uint32_t member = 0; member != _places.Size(); ++member) {
    const auto center = _center_of[member];
    const auto gap = GapOf(_places.At(member), _centers.At(center));
    if (gap > most[center]) {
      most[center] = gap;
      farthest[center] = member;
    }
  }
  for (const auto member : farthest) {
    if (member != kNowhere) {
      _centers.Add(_places.At(member));
    }
  }
  return _centers.Size() != before;
}

std::span<const int32_t> CenterClusters::Cluster(duckdb::ClientContext& context,
                                                 uint32_t count,
                                                 double max_radius) {
  _numbers.assign(_rows.size(), kNoCluster);
  const auto members = _places.Size();
  if (members == 0) {
    return _numbers;
  }
  const auto parallel = Interruptible(context);
  Seed(static_cast<uint32_t>(std::min<size_t>(count, members)), parallel);
  Settle(parallel);
  while (max_radius > 0 && _centers.Size() < members &&
         SplitWide(max_radius)) {
    Settle(parallel);
  }
  std::vector<int32_t> number_of(_centers.Size(), kNoCluster);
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
