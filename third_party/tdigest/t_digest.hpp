/*
 * Licensed to Derrick R. Burns under one or more
 * contributor license agreements.  See the NOTICES file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace duckdb_tdigest {

struct Centroid {
  double mean;
  double weight;
};

class TDigest {
 public:
  explicit TDigest(duckdb::ArenaAllocator& arena) : _arena{&arena} {}

  TDigest(duckdb::ArenaAllocator& arena, const TDigest& other)
    : TDigest{arena, other.Centroids(), other._min, other._max} {
    AddValues(other);
  }

  TDigest(duckdb::ArenaAllocator& arena, std::span<const Centroid> centroids,
          double min, double max)
    : _arena{&arena}, _min{min}, _max{max} {
    ReserveCentroids(centroids.size());
    absl::c_copy(centroids, _centroids);
    _centroid_count = centroids.size();
    for (const Centroid& centroid : centroids) {
      _weight += centroid.weight;
    }
    if (!centroids.empty()) {
      _min = std::min(_min, centroids.front().mean);
      _max = std::max(_max, centroids.back().mean);
    }
  }

  duckdb::ArenaAllocator& Arena() const { return *_arena; }
  double Min() const { return _min; }
  double Max() const { return _max; }
  double Weight() const { return _weight; }
  std::span<const Centroid> Centroids() const {
    return {_centroids, _centroid_count};
  }

  void Add(double value) {
    if (_value_count == _room) [[unlikely]] {
      Reserve(_value_count + 1);
    }
    _values[_value_count++] = value;
    if (_value_count == kMostValues) {
      Compress();
    }
  }

  template<typename ValueOf>
  size_t AddFinite(size_t count, ValueOf value_of) {
    size_t added = 0;
    for (size_t at = 0; at < count;) {
      const size_t end = std::min(count, at + kMostValues - _value_count);
      if (_value_count + (end - at) > _room) {
        Reserve(_value_count + (end - at));
      }
      size_t filled = _value_count;
      for (; at < end; ++at) {
        const double value = value_of(at);
        _values[filled] = value;
        filled += std::isfinite(value);
      }
      added += filled - _value_count;
      _value_count = filled;
      if (_value_count == kMostValues) {
        Compress();
      }
    }
    return added;
  }

  void Merge(const TDigest& other, uint64_t copies) {
    SDB_ASSERT(copies == 1 || other._value_count == 0);
    if (other._centroid_count != 0) {
      AddCentroids(other, copies);
    }
    AddValues(other);
    if (_centroid_count > kMostCentroids || _value_count >= kMostValues) {
      Compress();
    }
  }

  void Compress() {
    if (_is_folded || _centroid_count + _value_count == 0) {
      return;
    }
    irs::containers::SmallVector<double, kMostValues> spare(
      _value_count, boost::container::default_init);
    const std::span values{SortValues(spare.data()), _value_count};
    if (!values.empty()) {
      _min = std::min(_min, values.front());
      _max = std::max(_max, values.back());
    }
    const irs::containers::SmallVector<Centroid, kMostCentroids> own(
      _centroids, _centroids + _centroid_count);
    _weight += static_cast<double>(_value_count);
    _value_count = 0;
    _centroid_count = 0;
    Fold fold{*this};
    auto value = values.begin();
    for (const Centroid& centroid : own) {
      for (; value != values.end() && !(centroid.mean < *value); ++value) {
        fold.Add({*value, 1.0});
      }
      fold.Add(centroid);
    }
    for (; value != values.end(); ++value) {
      fold.Add({*value, 1.0});
    }
    fold.Finish();
    _room = 0;
    _is_folded = true;
  }

  class QuantileReader {
   public:
    explicit QuantileReader(const TDigest& digest)
      : _digest{digest},
        _centroids{digest.Centroids()},
        _before{_centroids.front().weight} {}

    double operator()(double q) {
      if (q == 0) {
        return _digest._min;
      }
      if (q == 1) {
        return _digest._max;
      }
      const Centroid& first = _centroids.front();
      if (_centroids.size() == 1) {
        return first.mean;
      }
      const double wanted = q * _digest._weight;
      if (wanted <= first.weight / 2.0) {
        return _digest._min +
               2.0 * wanted / first.weight * (first.mean - _digest._min);
      }
      size_t at = _at;
      double before = _before;
      if (wanted <= before - _centroids[at - 1].weight / 2.0) {
        at = 1;
        before = first.weight;
      }
      while (at != _centroids.size() &&
             before + _centroids[at].weight / 2.0 < wanted) {
        before += _centroids[at++].weight;
      }
      _at = at;
      _before = before;
      const Centroid& previous = _centroids[at - 1];
      const double behind = wanted - (before - previous.weight / 2.0);
      if (at == _centroids.size()) {
        return Between(previous.mean, previous.weight / 2.0 - behind,
                       _digest._max, behind);
      }
      const Centroid& next = _centroids[at];
      return Between(previous.mean, before + next.weight / 2.0 - wanted,
                     next.mean, behind);
    }

   private:
    const TDigest& _digest;
    std::span<const Centroid> _centroids;
    size_t _at = 1;
    double _before;
  };

 private:
  static constexpr size_t kCompression = 100;
  static constexpr size_t kMostValues = 8 * kCompression + 1;
  static constexpr size_t kMostCentroids = 2 * kCompression;
  static constexpr size_t kLeastRoom = 8;
  static constexpr double kStepCos = 0.9995065603657316;
  static constexpr double kStepSin = 0.03141075907812829;

  static double Between(double lhs, double lhs_weight, double rhs,
                        double rhs_weight) {
    if (!(lhs <= rhs)) {
      std::swap(lhs, rhs);
      std::swap(lhs_weight, rhs_weight);
    }
    const double mean =
      (lhs * lhs_weight + rhs * rhs_weight) / (lhs_weight + rhs_weight);
    return std::max(lhs, std::min(mean, rhs));
  }

  template<typename T>
  void Grow(T*& items, size_t& capacity, size_t needed, size_t enough) {
    const size_t grown =
      std::max({needed, std::min(2 * capacity, enough), kLeastRoom});
    items = reinterpret_cast<T*>(
      _arena->ReallocateAligned(reinterpret_cast<duckdb::data_ptr_t>(items),
                                capacity * sizeof(T), grown * sizeof(T)));
    capacity = grown;
  }

  void ReserveCentroids(size_t needed) {
    if (needed > _centroid_capacity) {
      Grow(_centroids, _centroid_capacity, needed, kMostCentroids);
    }
  }

  void Reserve(size_t values) {
    if (values > _value_capacity) {
      Grow(_values, _value_capacity, values, kMostValues);
    }
    ReserveCentroids(
      std::min(_centroid_count + _value_capacity, kMostCentroids));
    _room = _value_capacity;
    _is_folded = false;
  }

  void AddValues(const TDigest& other) {
    Reserve(_value_count + other._value_count);
    std::copy_n(other._values, other._value_count, _values + _value_count);
    _value_count += other._value_count;
  }

  void AddRows(std::span<const Centroid> rows, uint64_t copies) {
    Reserve(_value_count + rows.size() * copies);
    double* out = _values + _value_count;
    for (uint64_t copy = 0; copy < copies; ++copy) {
      out = std::ranges::transform(rows, out, &Centroid::mean).out;
    }
    _value_count += rows.size() * copies;
  }

  void AddCentroids(const TDigest& other, uint64_t copies) {
    const std::span<const Centroid> centroids = other.Centroids();
    _min = std::min(_min, other._min);
    _max = std::max(_max, other._max);
    const uint64_t pieces =
      std::min(copies, uint64_t{kMostCentroids / centroids.size() + 1});
    if (pieces == copies &&
        absl::c_all_of(centroids, [](const Centroid& centroid) {
          return centroid.weight == 1;
        })) {
      AddRows(centroids, copies);
      return;
    }
    _weight += other._weight * static_cast<double>(copies);
    if (copies == 1) {
      MergeCentroids(centroids);
      return;
    }
    irs::containers::SmallVector<Centroid, 2 * kMostCentroids> repeated(
      pieces * centroids.size(), boost::container::default_init);
    Centroid* end = repeated.data();
    for (const Centroid& centroid : centroids) {
      const uint64_t split = centroid.weight > 1 ? 1 : pieces;
      const double times =
        static_cast<double>(copies) / static_cast<double>(split);
      end = std::fill_n(end, split,
                        Centroid{centroid.mean, centroid.weight * times});
    }
    MergeCentroids({repeated.data(), end});
  }

  void MergeCentroids(std::span<const Centroid> taken) {
    _is_folded = false;
    ReserveCentroids(_centroid_count + taken.size());
    const irs::containers::SmallVector<Centroid, kMostCentroids> own(
      _centroids, _centroids + _centroid_count);
    _centroid_count += taken.size();
    std::span<const Centroid> waiting = own;
    if (!waiting.empty() && taken[0].mean > waiting[0].mean) {
      std::swap(taken, waiting);
    }
    Centroid* out = _centroids;
    while (!waiting.empty()) {
      *out++ = taken.front();
      taken = taken.subspan(1);
      if (taken.empty() || !(taken[0].mean < waiting[0].mean)) {
        std::swap(taken, waiting);
      }
    }
    std::ranges::copy(taken, out);
  }

  double* SortValues(double* spare) {
    double least = _value_count == 0 ? 0 : _values[0];
    double most = least;
    for (size_t i = 1; i < _value_count; ++i) {
      least = std::min(least, _values[i]);
      most = std::max(most, _values[i]);
    }
    constexpr uint64_t kExponent = uint64_t{0x7FF} << 52;
    const double power =
      std::bit_cast<double>(std::bit_cast<uint64_t>(most - least) & kExponent);
    double* const sorted = irs::ordering::RadixSort(
      _values, std::span{spare, _value_count}, _value_count,
      irs::ordering::OneWord{[base = 2 * power - least](double value) {
        return std::bit_cast<uint64_t>(value + base);
      }});
    bool falls = false;
    for (size_t i = 1; i < _value_count; ++i) {
      falls |= sorted[i] < sorted[i - 1];
    }
    if (falls) [[unlikely]] {
      irs::ordering::UnstableSort(std::span{sorted, _value_count});
    }
    return sorted;
  }

  class Fold {
   public:
    explicit Fold(TDigest& digest)
      : _digest{digest},
        _first{digest._weight * ((1.0 - kStepCos) / 2.0)},
        _last{digest._weight * ((1.0 + kStepCos) / 2.0)} {}

    IRS_FORCE_INLINE void Add(const Centroid& next) {
      const double with = _before + next.weight;
      if (with <= _limit) {
        _open.weight += next.weight;
        _open.mean += next.weight * (next.mean - _open.mean) / _open.weight;
      } else {
        if (_limit != kNothingOpen) {
          _digest.Append(_open);
        }
        _open = next;
        _limit = Limit();
      }
      _before = with;
    }

    void Finish() { _digest.Append(_open); }

   private:
    static constexpr double kNothingOpen = -1;

    double Limit() const {
      const double all = _digest._weight;
      return _before < _last ? _first + kStepCos * _before +
                                 kStepSin * std::sqrt(_before * (all - _before))
                             : all;
    }

    TDigest& _digest;
    double _first;
    double _last;
    double _before = 0;
    double _limit = kNothingOpen;
    Centroid _open{};
  };

  void Append(const Centroid& centroid) {
    if (_centroid_count == _centroid_capacity) [[unlikely]] {
      ReserveCentroids(_centroid_count + 1);
    }
    _centroids[_centroid_count++] = centroid;
  }

  duckdb::ArenaAllocator* _arena;
  double _min = std::numeric_limits<double>::max();
  double _max = std::numeric_limits<double>::lowest();
  double _weight = 0;
  double* _values = nullptr;
  Centroid* _centroids = nullptr;
  size_t _value_count = 0;
  size_t _room = 0;
  size_t _value_capacity = 0;
  size_t _centroid_count = 0;
  size_t _centroid_capacity = 0;
  bool _is_folded = false;
};

}  // namespace duckdb_tdigest
