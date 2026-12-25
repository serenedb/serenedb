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
#include <numbers>
#include <span>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/quantile/key.hpp"

namespace irs::quantile {

template<typename T>
class TDigest final {
  static_assert(kInterpolates<T>);

 public:
  static constexpr size_t kBatch = 512;

  uint64_t Count() const noexcept { return _count; }

  void Add(std::span<const T> values) {
    while (!values.empty()) {
      const auto batch = values.first(std::min(values.size(), kBatch));
      std::array<Centroid, kBatch> incoming;
      auto min = batch.front();
      auto max = batch.front();
      for (size_t i = 0; i != batch.size(); ++i) {
        const auto value = batch[i];
        min = value < min ? value : min;
        max = max < value ? value : max;
        incoming[i] = {.mean = ToDouble(value), .weight = 1};
      }
      Widen(min, max);
      const auto sorted = std::span{incoming}.first(batch.size());
      absl::c_sort(sorted, [](const Centroid& lhs, const Centroid& rhs) {
        return lhs.mean < rhs.mean;
      });
      _count += batch.size();
      Compress(sorted);
      values = values.subspan(batch.size());
    }
  }

  void Merge(const TDigest& other) {
    if (other._count == 0) {
      return;
    }
    Widen(other._min, other._max);
    _count += other._count;
    Compress(other.Centroids());
  }

  void Quantiles(std::span<const float> positions, T* out) const {
    SDB_ASSERT(_count != 0);
    for (const auto position : positions) {
      *out++ = FromDouble(At(position), _min, _max);
    }
  }

  template<typename Writer>
  void Write(Writer& writer) const {
    writer.Values(std::span{&_min, 1});
    writer.Values(std::span{&_max, 1});
    writer.Varint(_size);
    for (const auto& centroid : Centroids()) {
      writer.Values(std::span{&centroid.mean, 1});
      writer.Varint(static_cast<uint64_t>(centroid.weight));
    }
  }

  template<typename Reader>
  void Read(Reader& reader) {
    reader.Values(std::span{&_min, 1});
    reader.Values(std::span{&_max, 1});
    const auto size = reader.Varint();
    if (size == 0 || size > kCentroids) {
      reader.Fail("unexpected number of centroids");
    }
    _size = static_cast<uint32_t>(size);
    _count = 0;
    auto previous = ToDouble(_min);
    for (auto& centroid : std::span{_centroids}.first(_size)) {
      reader.Values(std::span{&centroid.mean, 1});
      if (centroid.mean < previous || ToDouble(_max) < centroid.mean) {
        reader.Fail("the centroids are not in ascending order");
      }
      previous = centroid.mean;
      const auto weight = reader.Varint();
      if (weight == 0 || weight > kMaxCount - _count) {
        reader.Fail("a weight is out of range");
      }
      centroid.weight = static_cast<double>(weight);
      _count += weight;
    }
  }

 private:
  static constexpr size_t kCentroids = 200;
  static constexpr uint64_t kMaxCount = uint64_t{1} << 53;
  static constexpr double kShare = std::numbers::pi / 100;

  struct Centroid {
    double mean;
    double weight;
  };

  std::span<const Centroid> Centroids() const noexcept {
    return std::span{_centroids}.first(_size);
  }

  void Widen(T min, T max) noexcept {
    const bool empty = _count == 0;
    _min = empty || min < _min ? min : _min;
    _max = empty || _max < max ? max : _max;
  }

  void Compress(std::span<const Centroid> incoming) {
    std::array<Centroid, kCentroids + kBatch> merged;
    const auto own = Centroids();
    const auto end =
      std::merge(own.begin(), own.end(), incoming.begin(), incoming.end(),
                 merged.begin(), [](const Centroid& lhs, const Centroid& rhs) {
                   return lhs.mean < rhs.mean;
                 });
    auto items =
      std::span{merged}.first(static_cast<size_t>(end - merged.begin()));
    auto share = kShare;
    do {
      items = items.first(Join(items, share));
      share *= 1.5;
    } while (items.size() > kCentroids);
    _size = static_cast<uint32_t>(items.size());
    absl::c_copy(items, _centroids.begin());
  }

  size_t Join(std::span<Centroid> items, double share) const noexcept {
    const auto total = static_cast<double>(_count);
    const auto factor = share * share;
    double below = 0;
    size_t kept = 0;
    for (size_t i = 1; i != items.size(); ++i) {
      auto& current = items[kept];
      const auto next = items[i];
      const auto weight = current.weight + next.weight;
      const auto middle = below + weight / 2;
      if (weight * weight <= factor * middle * (total - middle)) {
        current.mean += (next.mean - current.mean) * (next.weight / weight);
        current.weight = weight;
      } else {
        below += current.weight;
        items[++kept] = next;
      }
    }
    return kept + 1;
  }

  double At(float position) const noexcept {
    const auto rank =
      static_cast<double>(position) * static_cast<double>(_count - 1) + 0.5;
    auto previous = ToDouble(_min);
    double previous_center = 0.5;
    double below = 0;
    for (const auto& centroid : Centroids()) {
      const auto center = below + centroid.weight / 2;
      if (rank < center) {
        return std::lerp(
          previous, centroid.mean,
          std::clamp((rank - previous_center) / (center - previous_center), 0.0,
                     1.0));
      }
      previous = centroid.mean;
      previous_center = center;
      below += centroid.weight;
    }
    const auto last_center = static_cast<double>(_count) - 0.5;
    if (!(previous_center < last_center)) {
      return ToDouble(_max);
    }
    return std::lerp(
      previous, ToDouble(_max),
      std::clamp((rank - previous_center) / (last_center - previous_center),
                 0.0, 1.0));
  }

  uint64_t _count = 0;
  T _min;
  T _max;
  uint32_t _size = 0;
  std::array<Centroid, kCentroids> _centroids;
};

}  // namespace irs::quantile
