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

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/quantile/key.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::quantile {

template<typename T>
class DdDigest final {
  static_assert(kInterpolates<T>);

 public:
  static constexpr size_t kBatch = 512;

  uint64_t Count() const noexcept { return _count; }

  void Add(std::span<const T> values) {
    while (!values.empty()) {
      const auto batch = values.first(std::min(values.size(), kBatch));
      AddBatch(batch);
      values = values.subspan(batch.size());
    }
  }

  void Merge(const DdDigest& other) {
    if (other._count == 0) {
      return;
    }
    Widen(other._min, other._max);
    _count += other._count;
    _zeros += other._zeros;
    for (size_t sign = 0; sign != _stores.size(); ++sign) {
      _stores[sign].Merge(other._stores[sign]);
    }
  }

  void Quantiles(std::span<const float> positions, T* out) const {
    SDB_ASSERT(_count != 0);
    for (const auto position : positions) {
      const auto rank = static_cast<uint64_t>(static_cast<double>(position) *
                                              static_cast<double>(_count - 1));
      *out++ = FromDouble(AtRank(rank), _min, _max);
    }
  }

  template<typename Writer>
  void Write(Writer& writer) const {
    writer.Values(std::span{&_min, 1});
    writer.Values(std::span{&_max, 1});
    writer.Varint(_zeros);
    for (const auto& store : _stores) {
      const auto used = store.Used();
      writer.Varint(used);
      if (used != 0) {
        writer.Varint(static_cast<uint32_t>(store.first));
        for (size_t i = 0; i != used; ++i) {
          writer.Varint(store.counts[i]);
        }
      }
    }
  }

  template<typename Reader>
  void Read(Reader& reader) {
    reader.Values(std::span{&_min, 1});
    reader.Values(std::span{&_max, 1});
    if (_max < _min) {
      reader.Fail("the largest value is below the smallest one");
    }
    const auto add = [&](uint64_t count) {
      if (count > kMaxCount - _count) {
        reader.Fail("too many values");
      }
      _count += count;
      return count;
    };
    _count = 0;
    _zeros = add(reader.Varint());
    for (auto& store : _stores) {
      store = {};
      const auto used = reader.Varint();
      if (used > kBins) {
        reader.Fail("unexpected number of bins");
      }
      if (used == 0) {
        continue;
      }
      const auto first =
        static_cast<int32_t>(static_cast<uint32_t>(reader.Varint()));
      if (first < Index(std::numeric_limits<double>::min()) ||
          first > Index(std::numeric_limits<double>::max())) {
        reader.Fail("a bin is out of range");
      }
      store.first = first;
      store.last = first + static_cast<int32_t>(used) - 1;
      for (size_t i = 0; i != used; ++i) {
        store.counts[i] = add(reader.Varint());
      }
    }
    if (_count == 0) {
      reader.Fail("no values");
    }
  }

 private:
  static constexpr size_t kBins = 1024;
  static constexpr uint64_t kMaxCount = uint64_t{1} << 62;
  static constexpr double kLogGamma = 0.020000666706669435;
  static constexpr double kPerBin = 7 / (10 * kLogGamma);

  struct Store {
    int32_t first = 0;
    int32_t last = -1;
    std::array<uint64_t, kBins> counts{};

    size_t Used() const noexcept {
      return static_cast<size_t>(last - first + 1);
    }

    void Cover(int32_t low, int32_t high) noexcept {
      if (Used() == 0) {
        last = high;
        first = std::max(low, high - static_cast<int32_t>(kBins) + 1);
        return;
      }
      const auto new_last = std::max(last, high);
      const auto new_first = std::max(
        std::min(first, low), new_last - static_cast<int32_t>(kBins) + 1);
      if (new_first > first) {
        const auto dropped =
          std::min(static_cast<size_t>(new_first - first), Used());
        uint64_t below = 0;
        for (size_t i = 0; i != dropped; ++i) {
          below += counts[i];
        }
        const auto left = Used() - dropped;
        std::copy_n(counts.begin() + dropped, left, counts.begin());
        std::fill(counts.begin() + left, counts.begin() + Used(), 0);
        counts[0] += below;
      } else if (new_first < first) {
        const auto shift = static_cast<size_t>(first - new_first);
        std::copy_backward(counts.begin(), counts.begin() + Used(),
                           counts.begin() + Used() + shift);
        std::fill_n(counts.begin(), shift, 0);
      }
      first = new_first;
      last = new_last;
    }

    void Merge(const Store& other) noexcept {
      if (other.Used() == 0) {
        return;
      }
      Cover(other.first, other.last);
      for (size_t i = 0; i != other.Used(); ++i) {
        const auto at = other.first + static_cast<int32_t>(i) - first;
        counts[static_cast<size_t>(std::max(at, 0))] += other.counts[i];
      }
    }
  };

  IRS_FORCE_INLINE static double Log(double value) noexcept {
    constexpr uint64_t kMantissa = (uint64_t{1} << 52) - 1;
    constexpr uint64_t kOne = uint64_t{1023} << 52;
    const auto bits = std::bit_cast<uint64_t>(value);
    const auto exponent = static_cast<int32_t>(bits >> 52) - 1023;
    const auto x = std::bit_cast<double>((bits & kMantissa) | kOne) - 1;
    return static_cast<double>(exponent) + Fraction(x);
  }

  IRS_FORCE_INLINE static double Fraction(double x) noexcept {
    return ((6.0 / 35 * x - 3.0 / 5) * x + 10.0 / 7) * x;
  }

  static double Exp(double log) noexcept {
    const auto exponent = std::floor(log);
    const auto wanted = log - exponent;
    auto x = wanted;
    for (int i = 0; i != 8; ++i) {
      const auto slope = (18.0 / 35 * x - 6.0 / 5) * x + 10.0 / 7;
      x -= (Fraction(x) - wanted) / slope;
    }
    return std::ldexp(1 + x, static_cast<int>(exponent));
  }

  IRS_FORCE_INLINE static int32_t Index(double magnitude) noexcept {
    return static_cast<int32_t>(std::floor(Log(magnitude) * kPerBin));
  }

  static double Middle(int32_t index) noexcept {
    const auto low = Exp(index / kPerBin);
    const auto high = Exp((index + 1) / kPerBin);
    return 2 / (1 / low + 1 / high);
  }

  void Widen(T min, T max) noexcept {
    const bool empty = _count == 0;
    _min = empty || min < _min ? min : _min;
    _max = empty || _max < max ? max : _max;
  }

  void AddBatch(std::span<const T> batch) {
    std::array<double, kBatch> values;
    std::array<int32_t, kBatch> indexes;
    auto min = batch.front();
    auto max = batch.front();
    for (size_t i = 0; i != batch.size(); ++i) {
      const auto value = batch[i];
      min = value < min ? value : min;
      max = max < value ? value : max;
      values[i] = ToDouble(value);
    }
    Widen(min, max);
    _count += batch.size();
    for (size_t i = 0; i != batch.size(); ++i) {
      indexes[i] = Index(
        std::max(std::abs(values[i]), std::numeric_limits<double>::min()));
    }
    for (size_t sign = 0; sign != _stores.size(); ++sign) {
      const auto own = [&](double value) {
        return sign == 0 ? value <= -std::numeric_limits<double>::min()
                         : value >= std::numeric_limits<double>::min();
      };
      if (!own(ToDouble(sign == 0 ? min : max))) {
        continue;
      }
      auto low = std::numeric_limits<int32_t>::max();
      auto high = std::numeric_limits<int32_t>::min();
      for (size_t i = 0; i != batch.size(); ++i) {
        low = own(values[i]) ? std::min(low, indexes[i]) : low;
        high = own(values[i]) ? std::max(high, indexes[i]) : high;
      }
      auto& store = _stores[sign];
      store.Cover(low, high);
      const auto first = store.first;
      auto* const IRS_RESTRICT counts = store.counts.data();
      for (size_t i = 0; i != batch.size(); ++i) {
        const auto at = std::clamp<int32_t>(indexes[i] - first, 0, kBins - 1);
        counts[at] += own(values[i]);
      }
    }
    for (size_t i = 0; i != batch.size(); ++i) {
      _zeros += std::abs(values[i]) < std::numeric_limits<double>::min();
    }
  }

  double AtRank(uint64_t rank) const noexcept {
    const auto& negative = _stores[0];
    for (auto i = negative.Used(); i != 0; --i) {
      const auto count = negative.counts[i - 1];
      if (rank < count) {
        return -Middle(negative.first + static_cast<int32_t>(i - 1));
      }
      rank -= count;
    }
    if (rank < _zeros) {
      return 0;
    }
    rank -= _zeros;
    const auto& positive = _stores[1];
    for (size_t i = 0; i != positive.Used(); ++i) {
      const auto count = positive.counts[i];
      if (rank < count) {
        return Middle(positive.first + static_cast<int32_t>(i));
      }
      rank -= count;
    }
    return ToDouble(_max);
  }

  uint64_t _count = 0;
  uint64_t _zeros = 0;
  T _min;
  T _max;
  std::array<Store, 2> _stores;
};

}  // namespace irs::quantile
