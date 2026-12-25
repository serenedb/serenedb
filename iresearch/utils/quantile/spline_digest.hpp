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

#pragma once

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <numbers>
#include <span>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/quantile/key.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::quantile {

template<typename T>
class SplineDigest final {
 public:
  static constexpr size_t kBuckets = 128;
  static constexpr size_t kBatch = 512;

  uint64_t Count() const noexcept { return _count; }

  void Add(std::span<const T> values) {
    while (!values.empty()) {
      const auto batch = values.first(std::min(values.size(), kBatch));
      if (_size == 0) {
        Build(batch);
      } else {
        AddBatch(batch);
      }
      values = values.subspan(batch.size());
    }
  }

  void Merge(const SplineDigest& other) {
    if (other._size == 0) {
      return;
    }
    if (_size == 0) {
      *this = other;
      return;
    }
    Buckets buckets;
    Unite(*this, other, buckets);
    _count += other._count;
    Reduce(buckets, kBuckets, static_cast<double>(_count));
    Store(buckets);
    _rebalance = NextRebalance();
  }

  void Quantiles(std::span<const float> positions, T* out) const {
    SDB_ASSERT(_size != 0);
    Buckets buckets;
    Load(buckets);
    const Shape shape{buckets};
    for (const auto position : positions) {
      *out++ = Quantile(buckets, shape, position);
    }
  }

  template<typename Writer>
  void Write(Writer& writer) const {
    writer.Varint(_size);
    writer.Values(std::span{_upper}.first(_size));
    for (uint32_t i = 0; i != _size; ++i) {
      writer.Varint((_counts[i] << 1) | (_flags[i] & kSpread));
    }
  }

  template<typename Reader>
  void Read(Reader& reader) {
    const auto size = reader.Varint();
    if (size == 0 || size > kBuckets) {
      reader.Fail("unexpected number of buckets");
    }
    Buckets buckets;
    buckets.size = size;
    reader.Values(std::span{buckets.upper}.first(size));
    _count = 0;
    for (size_t i = 0; i != size; ++i) {
      if (i != 0 && !(buckets.upper[i - 1] < buckets.upper[i])) {
        reader.Fail("the buckets are not in ascending order");
      }
      const auto packed = reader.Varint();
      buckets.counts[i] = packed >> 1;
      buckets.flags[i] = i == 0 ? 0 : packed & kSpread;
      if (buckets.counts[i] > kMaxCount - _count) {
        reader.Fail("too many values");
      }
      _count += buckets.counts[i];
    }
    if (_count == 0) {
      reader.Fail("no values");
    }
    Store(buckets);
    _rebalance = NextRebalance();
  }

 private:
  static constexpr uint8_t kSpread = 1;
  static constexpr uint8_t kKept = 2;
  static constexpr uint64_t kMaxCount = uint64_t{1} << 62;
  static constexpr double kShare = std::numbers::pi / kBuckets;
  static constexpr double kHeavy = 3;
  static constexpr double kJoined = 0.75 * kHeavy;
  static constexpr double kExchangeGain = 24;
  static constexpr size_t kExchanges = kBuckets / 8;
  static constexpr size_t kMaxParts = 16;
  static constexpr size_t kCapacity = 2 * kBuckets + kMaxParts;

  struct Buckets {
    size_t size = 0;
    std::array<T, kCapacity> upper;
    std::array<uint64_t, kCapacity> counts;
    std::array<uint8_t, kCapacity> flags;

    void Append(T value, uint64_t count, uint8_t flag) noexcept {
      SDB_ASSERT(size != kCapacity);
      upper[size] = value;
      counts[size] = count;
      flags[size] = flag;
      ++size;
    }

    void Unlock() noexcept {
      for (size_t i = 0; i != size; ++i) {
        flags[i] &= kSpread;
      }
    }

    bool Spread(size_t i) const noexcept { return (flags[i] & kSpread) != 0; }

    bool Divisible(size_t i) const noexcept {
      return i != 0 && Spread(i) && upper[i - 1] < Before(upper[i]);
    }
  };

  struct Shape {
    std::array<double, kCapacity + 1> width;
    std::array<double, kCapacity + 1> mass;
    std::array<double, kCapacity + 1> density;
    std::array<double, kCapacity + 1> rank;
    std::array<bool, kCapacity + 1> spread;

    explicit Shape(const Buckets& buckets) noexcept {
      const auto size = buckets.size;
      width[0] = 1;
      for (size_t i = 1; i != size; ++i) {
        width[i] = Distance(buckets.upper[i - 1], buckets.upper[i]);
      }
      for (size_t i = 0; i != size; ++i) {
        mass[i] = static_cast<double>(buckets.counts[i]);
        density[i] = mass[i] / width[i];
        spread[i] = buckets.Spread(i);
      }
      double below = 0;
      for (size_t i = 0; i != size; ++i) {
        below += mass[i];
        rank[i] = below;
      }
      width[size] = 1;
      mass[size] = 0;
      density[size] = 0;
      rank[size] = below;
      spread[size] = false;
    }
  };

  struct Curve {
    double mass;
    double left;
    double right;

    double At(double t) const noexcept {
      const auto rest = 1 - t;
      return mass * t * t * (3 - 2 * t) + left * t * rest * rest -
             right * t * t * rest;
    }

    double SlopeAt(double t) const noexcept {
      const auto rest = 1 - t;
      return 6 * mass * t * rest + left * rest * (1 - 3 * t) -
             right * t * (2 - 3 * t);
    }

    double Find(double value) const noexcept {
      double low = 0;
      double high = 1;
      auto t = std::clamp(value / mass, low, high);
      for (int i = 0; i != 40; ++i) {
        const auto error = At(t) - value;
        if (error == 0) {
          return t;
        }
        (error < 0 ? low : high) = t;
        auto next = t - error / SlopeAt(t);
        if (!(next > low && next < high)) {
          next = (low + high) / 2;
        }
        if (std::abs(next - t) < 1e-12) {
          return next;
        }
        t = next;
      }
      return t;
    }
  };

  IRS_FORCE_INLINE static double Slope(double width, double density,
                                       double next_width,
                                       double next_density) noexcept {
    const auto weight = 2 * next_width + width;
    const auto next_weight = next_width + 2 * width;
    return (weight + next_weight) /
           (weight / density + next_weight / next_density);
  }

  static Curve CurveOf(const Shape& shape, size_t i) noexcept {
    SDB_ASSERT(i != 0);
    const auto width = shape.width[i];
    const auto density = shape.density[i];
    const auto left =
      shape.spread[i - 1]
        ? Slope(shape.width[i - 1], shape.density[i - 1], width, density)
        : density;
    const auto right =
      shape.spread[i + 1]
        ? Slope(width, density, shape.width[i + 1], shape.density[i + 1])
        : density;
    return {
      .mass = shape.mass[i], .left = left * width, .right = right * width};
  }

  static double Room(double rank, double total) noexcept {
    return std::max(rank * (total - rank), total);
  }

  static bool Heavy(double mass, double below, double total,
                    double factor) noexcept {
    const auto share = factor * kShare;
    return mass * mass > share * share * Room(below + mass / 2, total);
  }

  IRS_FORCE_INLINE static size_t Find(const T* upper, T value) noexcept {
    size_t at = 0;
    for (size_t step = kBuckets / 2; step != 0; step /= 2) {
      at += step * static_cast<size_t>(upper[at + step - 1] < value);
    }
    return at;
  }

  static std::pair<T, T> Bounds(std::span<const T> values) noexcept {
    constexpr size_t kLanes = 8;
    std::array<T, kLanes> low;
    std::array<T, kLanes> high;
    low.fill(values.front());
    high.fill(values.front());
    size_t i = 0;
    for (; values.size() - i >= kLanes; i += kLanes) {
      for (size_t lane = 0; lane != kLanes; ++lane) {
        const auto value = values[i + lane];
        low[lane] = value < low[lane] ? value : low[lane];
        high[lane] = high[lane] < value ? value : high[lane];
      }
    }
    for (; i != values.size(); ++i) {
      low[0] = std::min(low[0], values[i]);
      high[0] = std::max(high[0], values[i]);
    }
    return {*absl::c_min_element(low), *absl::c_max_element(high)};
  }

  static std::span<T> Sort(std::span<const T> values,
                           std::array<T, kBatch>& scratch) {
    absl::c_copy(values, scratch.begin());
    const auto sorted = std::span{scratch}.first(values.size());
    absl::c_sort(sorted);
    return sorted;
  }

  uint64_t NextRebalance() const noexcept { return _count + _count / 4; }

  void Load(Buckets& buckets) const noexcept {
    buckets.size = _size;
    std::copy_n(_upper.begin(), _size, buckets.upper.begin());
    std::copy_n(_counts.begin(), _size, buckets.counts.begin());
    std::copy_n(_flags.begin(), _size, buckets.flags.begin());
  }

  void Store(const Buckets& buckets) noexcept {
    SDB_ASSERT(buckets.size != 0 && buckets.size <= kBuckets);
    _size = static_cast<uint32_t>(buckets.size);
    std::copy_n(buckets.upper.begin(), _size, _upper.begin());
    std::copy_n(buckets.counts.begin(), _size, _counts.begin());
    std::copy_n(buckets.flags.begin(), _size, _flags.begin());
    std::fill(_upper.begin() + _size, _upper.end(), _upper[_size - 1]);
  }

  void Build(std::span<const T> values) {
    std::array<T, kBatch> scratch;
    const auto sorted = Sort(values, scratch);
    const auto total = static_cast<double>(sorted.size());
    size_t distinct = 1;
    for (size_t i = 1; i != sorted.size(); ++i) {
      distinct += sorted[i - 1] < sorted[i];
    }
    const bool exact = distinct <= kBuckets;
    Buckets buckets;
    uint64_t open = 0;
    size_t runs = 0;
    double below = 0;
    const auto close = [&](T value) {
      if (open != 0) {
        buckets.Append(value, open, runs > 1 ? kSpread : 0);
        below += static_cast<double>(open);
        open = 0;
        runs = 0;
      }
    };
    for (size_t first = 0; first != sorted.size();) {
      auto last = first + 1;
      while (last != sorted.size() && !(sorted[first] < sorted[last])) {
        ++last;
      }
      const auto run = last - first;
      const bool alone = exact || first == 0 ||
                         Heavy(2 * static_cast<double>(run), below, total, 1);
      if (alone || Heavy(static_cast<double>(open + run), below, total, 1)) {
        close(sorted[first == 0 ? 0 : first - 1]);
      }
      open += run;
      ++runs;
      if (alone || last == sorted.size()) {
        close(sorted[first]);
      }
      first = last;
    }
    _count = sorted.size();
    Reduce(buckets, kBuckets, total);
    Store(buckets);
    _rebalance = NextRebalance();
  }

  void AddBatch(std::span<const T> batch) {
    const auto [lowest, highest] = Bounds(batch);
    if (lowest < _upper[0] || _upper[_size - 1] < highest) {
      Extend(lowest, highest);
    }
    const auto before = _flags;
    const T* const IRS_RESTRICT upper = _upper.data();
    uint64_t* const IRS_RESTRICT counts = _counts.data();
    uint8_t* const IRS_RESTRICT flags = _flags.data();
    for (const auto value : batch) {
      const auto at = Find(upper, value);
      ++counts[at];
      flags[at] |= static_cast<uint8_t>(value < upper[at]);
    }
    _count += batch.size();
    if (_count >= _rebalance || AnyHeavy()) {
      Rebalance(batch, before);
    }
  }

  bool AnyHeavy() const noexcept {
    const auto total = static_cast<double>(_count);
    double below = 0;
    bool heavy = false;
    for (uint32_t i = 0; i != _size; ++i) {
      const auto mass = static_cast<double>(_counts[i]);
      heavy |= (_flags[i] & kSpread) != 0 && Heavy(mass, below, total, kHeavy);
      below += mass;
    }
    return heavy;
  }

  void Extend(T lowest, T highest) {
    const bool front = lowest < _upper[0];
    const bool back = _upper[_size - 1] < highest;
    Buckets kept;
    Load(kept);
    Reduce(kept, kBuckets - front - back, static_cast<double>(_count));
    Buckets buckets;
    if (front) {
      buckets.Append(lowest, 0, 0);
    }
    for (size_t i = 0; i != kept.size; ++i) {
      buckets.Append(kept.upper[i], kept.counts[i], kept.flags[i]);
    }
    if (back) {
      buckets.Append(highest, 0, 0);
    }
    Store(buckets);
  }

  void Rebalance(std::span<const T> batch,
                 const std::array<uint8_t, kBuckets>& before) {
    const auto total = static_cast<double>(_count);
    Buckets buckets;
    Load(buckets);
    const bool exchange = _count >= _rebalance;
    if (exchange) {
      buckets.Unlock();
      _rebalance = NextRebalance();
    }
    Buckets split;
    SplitHeavy(buckets, batch, before, total, split);
    if (exchange) {
      if (split.size > kBuckets) {
        Reduce(split, kBuckets, total);
      }
      Exchange(split, total);
    }
    Reduce(split, kBuckets, total);
    Store(split);
  }

  static void SplitHeavy(const Buckets& buckets, std::span<const T> batch,
                         const std::array<uint8_t, kBuckets>& before,
                         double total, Buckets& out) {
    std::array<T, kBatch> scratch;
    std::span<const T> sorted;
    const Shape shape{buckets};
    for (size_t i = 0; i != buckets.size; ++i) {
      const auto below = i == 0 ? 0 : shape.rank[i - 1];
      const auto left = buckets.size - i - 1;
      const auto room = kCapacity - out.size - left;
      if (room < 2 || !buckets.Divisible(i) ||
          !Heavy(shape.mass[i], below, total, kHeavy)) {
        out.Append(buckets.upper[i], buckets.counts[i], buckets.flags[i]);
        continue;
      }
      if (sorted.empty()) {
        sorted = Sort(batch, scratch);
      }
      const auto first =
        std::upper_bound(sorted.begin(), sorted.end(), buckets.upper[i - 1]);
      const auto last = std::upper_bound(first, sorted.end(), buckets.upper[i]);
      const auto wanted = std::ceil(
        2 * shape.mass[i] /
        (kHeavy * kShare * std::sqrt(Room(below + shape.mass[i] / 2, total))));
      const auto parts = static_cast<size_t>(
        std::min(wanted, static_cast<double>(std::min(room, kMaxParts))));
      SplitOne(buckets, shape, i, {first, last}, (before[i] & kSpread) != 0,
               std::max<size_t>(parts, 2), out);
    }
  }

  static void SplitOne(const Buckets& buckets, const Shape& shape, size_t i,
                       std::span<const T> fresh, bool old_spread, size_t parts,
                       Buckets& out) {
    const auto lower = buckets.upper[i - 1];
    const auto upper = buckets.upper[i];
    std::array<T, kMaxParts> cuts;
    size_t cut_count = 0;
    bool repeated = false;
    const auto cut = [&](T value) {
      if (cut_count + 1 == parts || !(lower < value) || !(value < upper) ||
          (cut_count != 0 && !(cuts[cut_count - 1] < value))) {
        return;
      }
      cuts[cut_count++] = value;
    };
    for (size_t part = 1; part != parts && !fresh.empty(); ++part) {
      const auto at = fresh.size() * part / parts;
      const auto value = fresh[at];
      const auto run = std::equal_range(fresh.begin(), fresh.end(), value);
      const auto length = static_cast<size_t>(run.second - run.first);
      if (length > 1 && length * parts >= fresh.size()) {
        repeated = true;
        if (run.first != fresh.begin()) {
          cut(run.first[-1]);
        } else if constexpr (kInterpolates<T>) {
          cut(Before(value));
        }
      }
      cut(value);
    }
    const auto curve = CurveOf(shape, i);
    if constexpr (kInterpolates<T>) {
      if (cut_count == 0) {
        cut(Between(lower, upper, curve.Find(curve.mass / 2)));
      }
      if (cut_count == 0) {
        cut(Before(upper));
      }
    }
    const auto old = buckets.counts[i] - fresh.size();
    const auto old_mass = static_cast<double>(old);
    if (cut_count != 0) {
      out.flags[out.size - 1] |= kKept;
    }
    uint64_t old_below = 0;
    size_t fresh_below = 0;
    auto start = lower;
    for (size_t part = 0; part <= cut_count; ++part) {
      const bool final_part = part == cut_count;
      const auto end = final_part ? upper : cuts[part];
      const auto fresh_end = static_cast<size_t>(
        std::upper_bound(fresh.begin(), fresh.end(), end) - fresh.begin());
      auto old_end = old;
      if (!final_part) {
        double share = 0;
        if (old_spread) {
          share = repeated ? static_cast<double>(fresh_end) /
                               static_cast<double>(fresh.size())
                           : curve.At(Distance(lower, end) / shape.width[i]) /
                               curve.mass;
        }
        old_end = std::clamp(
          static_cast<uint64_t>(std::llround(old_mass * std::max(share, 0.0))),
          old_below, old);
      }
      const bool fresh_spread =
        fresh_end != fresh_below && fresh[fresh_below] < end;
      const bool spread =
        start < Before(end) &&
        (fresh_spread || (old_spread && old_end != old_below));
      out.Append(end, old_end - old_below + (fresh_end - fresh_below),
                 static_cast<uint8_t>((spread ? kSpread : 0) |
                                      (cut_count != 0 ? kKept : 0)));
      start = end;
      old_below = old_end;
      fresh_below = fresh_end;
    }
  }

  static void Exchange(Buckets& buckets, double total) {
    if constexpr (!kInterpolates<T>) {
      return;
    }
    const Shape shape{buckets};
    std::array<double, kCapacity> costs;
    JoinCosts(buckets, shape, total, kJoined, costs);
    const auto exchanges = std::min(kExchanges, buckets.size);
    const auto cheapest = std::span{costs}.first(buckets.size);
    std::partial_sort(cheapest.begin(), cheapest.begin() + exchanges,
                      cheapest.end());

    struct Bend {
      double error;
      size_t bucket;
    };
    std::array<Bend, kCapacity> bends;
    size_t bend_count = 0;
    for (size_t i = 1; i != buckets.size; ++i) {
      if (buckets.counts[i] == 0 || !buckets.Divisible(i)) {
        continue;
      }
      const auto bend = [&](size_t other) {
        const auto part =
          shape.width[i] / (shape.width[i] + shape.width[other]);
        return shape.spread[other]
                 ? std::abs(shape.density[i] - shape.density[other]) * part
                 : 0;
      };
      const auto error = std::max(bend(i - 1), bend(i + 1)) * shape.width[i];
      bends[bend_count++] = {
        .error =
          error / std::sqrt(Room(shape.rank[i] - shape.mass[i] / 2, total)),
        .bucket = i};
    }
    const auto sharpest = std::span{bends}.first(bend_count);
    const auto candidates = std::min(exchanges, bend_count);
    std::partial_sort(
      sharpest.begin(), sharpest.begin() + candidates, sharpest.end(),
      [](const Bend& lhs, const Bend& rhs) { return lhs.error > rhs.error; });
    std::array<bool, kCapacity> chosen;
    std::fill_n(chosen.begin(), buckets.size, false);
    bool any = false;
    for (size_t i = 0; i != candidates; ++i) {
      if (sharpest[i].error > kExchangeGain * cheapest[i]) {
        chosen[sharpest[i].bucket] = true;
        any = true;
      }
    }
    if (!any) {
      return;
    }
    Buckets out;
    for (size_t i = 0; i != buckets.size; ++i) {
      if (chosen[i]) {
        const auto lower = buckets.upper[i - 1];
        const auto middle = Between(lower, buckets.upper[i], 0.5);
        if (lower < middle && middle < buckets.upper[i]) {
          const auto curve = CurveOf(shape, i);
          const auto count = std::min(
            static_cast<uint64_t>(std::llround(std::max(
              curve.At(Distance(lower, middle) / shape.width[i]), 0.0))),
            buckets.counts[i]);
          out.flags[out.size - 1] |= kKept;
          out.Append(middle, count, kSpread | kKept);
          out.Append(buckets.upper[i], buckets.counts[i] - count,
                     kSpread | kKept);
          continue;
        }
      }
      out.Append(buckets.upper[i], buckets.counts[i], buckets.flags[i]);
    }
    buckets = out;
  }

  static void JoinCosts(const Buckets& buckets, const Shape& shape,
                        double total, double factor,
                        std::array<double, kCapacity>& costs) noexcept {
    constexpr auto kNever = std::numeric_limits<double>::infinity();
    const auto size = buckets.size;
    const auto share = factor * kShare;
    const auto max_mass = share * share;
    costs[0] = kNever;
    costs[size - 1] = kNever;
    for (size_t i = 1; i + 1 < size; ++i) {
      const auto width = shape.width[i] + shape.width[i + 1];
      const auto mass = shape.mass[i] + shape.mass[i + 1];
      const auto density = mass / width;
      const auto left_slope =
        Slope(shape.width[i - 1], shape.density[i - 1], width, density);
      const auto right_slope =
        Slope(width, density, shape.width[i + 2], shape.density[i + 2]);
      const Curve joined{
        .mass = mass,
        .left = (shape.spread[i - 1] ? left_slope : density) * width,
        .right = (shape.spread[i + 2] ? right_slope : density) * width};
      const auto room = Room(shape.rank[i], total);
      const auto error =
        std::abs(joined.At(shape.width[i] / width) - shape.mass[i]) +
        (shape.spread[i] ? 0 : shape.mass[i] / 2) +
        (shape.spread[i + 1] ? 0 : shape.mass[i + 1] / 2);
      const bool allowed =
        (buckets.flags[i] & kKept) == 0 && mass * mass <= max_mass * room;
      costs[i] = allowed ? error / std::sqrt(room) : kNever;
    }
  }

  static void Reduce(Buckets& buckets, size_t target, double total) {
    constexpr auto kNever = std::numeric_limits<double>::infinity();
    auto factor = kJoined;
    while (buckets.size > target) {
      const Shape shape{buckets};
      std::array<double, kCapacity> costs;
      JoinCosts(buckets, shape, total, factor, costs);
      const auto excess = buckets.size - target;
      auto ordered = costs;
      const auto bar = ordered.begin() + static_cast<ptrdiff_t>(excess - 1);
      std::nth_element(ordered.begin(), bar, ordered.begin() + buckets.size);
      const auto limit = std::min(*bar, std::numeric_limits<double>::max());
      size_t removed = 0;
      size_t kept = 0;
      bool joined = false;
      for (size_t i = 0; i != buckets.size; ++i) {
        const bool join = !joined && removed != excess && costs[i] <= limit;
        auto flags = buckets.flags[i];
        auto count = buckets.counts[i];
        if (joined) {
          const auto below = buckets.counts[kept];
          flags |= (buckets.flags[kept] & kSpread) | (below != 0 ? kSpread : 0);
          count += below;
        }
        buckets.upper[kept] = buckets.upper[i];
        buckets.counts[kept] = count;
        buckets.flags[kept] = flags;
        kept += !join;
        removed += join;
        joined = join;
      }
      buckets.size = kept;
      if (removed == 0) {
        if (factor == kNever) {
          buckets.Unlock();
        }
        factor = factor < kBuckets ? factor * 2 : kNever;
      }
    }
  }

  class Cursor {
   public:
    explicit Cursor(const SplineDigest& digest) : _shape{Loaded(digest)} {}

    T Upper() const noexcept { return _buckets.upper[_at]; }

    bool AtEnd() const noexcept { return _at == _buckets.size; }

    double Advance(T end, bool& spread) noexcept {
      if (AtEnd()) {
        return _rank;
      }
      if (!(end < _buckets.upper[_at])) {
        SDB_ASSERT(!(_buckets.upper[_at] < end));
        spread |= _buckets.Spread(_at) && _shape.rank[_at] > _rank;
        _rank = _shape.rank[_at];
        ++_at;
        return _rank;
      }
      if (_at != 0 && _buckets.Spread(_at) && _buckets.upper[_at - 1] < end) {
        const auto below = _shape.rank[_at - 1];
        const auto curve = CurveOf(_shape, _at);
        const auto inside =
          curve.At(Distance(_buckets.upper[_at - 1], end) / _shape.width[_at]);
        const auto rank = std::clamp(below + inside, _rank, _shape.rank[_at]);
        spread |= rank > _rank;
        _rank = rank;
      }
      return _rank;
    }

   private:
    const Buckets& Loaded(const SplineDigest& digest) noexcept {
      digest.Load(_buckets);
      return _buckets;
    }

    Buckets _buckets;
    Shape _shape;
    size_t _at = 0;
    double _rank = 0;
  };

  static void Unite(const SplineDigest& lhs, const SplineDigest& rhs,
                    Buckets& out) {
    Cursor left{lhs};
    Cursor right{rhs};
    uint64_t below = 0;
    while (!left.AtEnd() || !right.AtEnd()) {
      const auto end = right.AtEnd()  ? left.Upper()
                       : left.AtEnd() ? right.Upper()
                                      : std::min(left.Upper(), right.Upper());
      bool spread = false;
      const auto rank = left.Advance(end, spread) + right.Advance(end, spread);
      const auto count =
        std::max(static_cast<uint64_t>(std::llround(rank)), below);
      out.Append(end, count - below,
                 out.size != 0 && spread ? kSpread : uint8_t{0});
      below = count;
    }
  }

  static T Quantile(const Buckets& buckets, const Shape& shape,
                    float position) noexcept {
    const auto total = shape.rank[buckets.size - 1];
    const auto rank = std::floor(static_cast<double>(position) * (total - 1));
    const auto ranks = std::span{shape.rank}.first(buckets.size);
    const auto at = std::min<size_t>(
      static_cast<size_t>(absl::c_upper_bound(ranks, rank) - ranks.begin()),
      buckets.size - 1);
    if (at == 0 || !shape.spread[at]) {
      return buckets.upper[at];
    }
    const auto lower = buckets.upper[at - 1];
    const auto share = CurveOf(shape, at).Find(rank + 1 - shape.rank[at - 1]);
    if constexpr (kInterpolates<T>) {
      return Between(lower, buckets.upper[at], share);
    } else {
      return share < 0.5 ? lower : buckets.upper[at];
    }
  }

  uint64_t _count = 0;
  uint64_t _rebalance = 0;
  uint32_t _size = 0;
  std::array<uint8_t, kBuckets> _flags;
  std::array<uint64_t, kBuckets> _counts;
  std::array<T, kBuckets> _upper;
};

}  // namespace irs::quantile
