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
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <random>
#include <span>
#include <type_traits>
#include <vector>

#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/ordering/select.hpp"
#include "iresearch/utils/ordering/unstable_sort.hpp"
#include "iresearch/utils/parallel_for.hpp"

namespace irs {

template<typename T>
inline constexpr bool kFewValues = std::is_integral_v<T> && sizeof(T) <= 2;

template<typename T>
class RankSelection {
 public:
  explicit RankSelection(duckdb::ClientContext& context) : _context{context} {}

  template<typename From, typename ValueOf = std::identity>
  std::vector<T> Select(std::span<const std::span<const From>> lists,
                        std::span<const size_t> ranks,
                        const ValueOf& value_of = {}) const {
    std::vector<size_t> ascending{ranks.begin(), ranks.end()};
    ordering::UnstableSort(std::span{ascending});
    ascending.erase(std::unique(ascending.begin(), ascending.end()),
                    ascending.end());
    const std::vector<T> values = SelectAscending(lists, ascending, value_of);
    std::vector<T> selected;
    selected.reserve(ranks.size());
    for (const size_t rank : ranks) {
      selected.push_back(
        values[absl::c_lower_bound(ascending, rank) - ascending.begin()]);
    }
    return selected;
  }

 private:
  static constexpr auto kLess = [](const T& lhs, const T& rhs) {
    return duckdb::LessThan::Operation(lhs, rhs);
  };
  static constexpr size_t kAlone = size_t{1} << 16;
  static constexpr size_t kSamples = size_t{1} << 12;
  static constexpr double kDeviations = 3;

  struct Place {
    size_t part;
    size_t rank;
  };

  struct Share {
    std::vector<size_t> sizes;
    std::vector<std::vector<T>> kept;
  };

  class EveryValue {
   public:
    static constexpr bool kKeeps = false;

    size_t Size() const { return size_t{1} << (8 * sizeof(T)); }
    size_t PartOf(T value) const { return value - kLeast; }
    bool IsValue(size_t) const { return true; }
    T ValueOf(size_t part) const { return static_cast<T>(part + kLeast); }

   private:
    static constexpr int kLeast = std::numeric_limits<T>::min();
  };

  class SampledParts {
   public:
    static constexpr bool kKeeps = true;

    SampledParts(const std::vector<T>& sample, size_t size,
                 std::span<const size_t> ranks) {
      struct Range {
        size_t begin;
        size_t end;
      };
      std::vector<Range> expected;
      for (const size_t rank : ranks) {
        const double share =
          static_cast<double>(rank) / static_cast<double>(size);
        const double middle = share * kSamples;
        const double spread = 1 + kDeviations * std::sqrt(middle * (1 - share));
        expected.push_back(
          {static_cast<size_t>(std::max(middle - spread, 0.0)),
           std::min(static_cast<size_t>(middle + spread), kSamples)});
      }
      for (const auto [begin, end] : expected) {
        if (begin != 0) {
          _cuts.push_back(sample[begin]);
        }
        if (end != kSamples) {
          _cuts.push_back(sample[end]);
        }
      }
      ordering::UnstableSort(std::span{_cuts}, kLess);
      _cuts.erase(std::unique(_cuts.begin(), _cuts.end(),
                              [](const T& lhs, const T& rhs) {
                                return !kLess(lhs, rhs);
                              }),
                  _cuts.end());
      _is_kept.resize(Size(), 0);
      for (const auto [begin, end] : expected) {
        const size_t first = begin != 0 ? PartOf(sample[begin]) : 0;
        const size_t last = end != kSamples ? PartOf(sample[end]) : Size() - 1;
        for (size_t part = first; part <= last; ++part) {
          _is_kept[part] = !IsValue(part);
        }
      }
    }

    size_t Size() const { return 2 * _cuts.size() + 1; }

    size_t PartOf(const T& value) const {
      const size_t cut = PartitionIndex(
        0, _cuts.size(), [&](size_t i) { return kLess(_cuts[i], value); });
      return 2 * cut + (cut != _cuts.size() && !kLess(value, _cuts[cut]));
    }

    bool IsValue(size_t part) const { return part % 2 != 0; }
    const T& ValueOf(size_t part) const { return _cuts[part / 2]; }

    bool IsKept(size_t part) const { return _is_kept[part]; }

    void KeepOnly(std::span<const Place> places) {
      absl::c_fill(_is_kept, 0);
      for (const Place& place : places) {
        _is_kept[place.part] = !IsValue(place.part);
      }
    }

   private:
    std::vector<T> _cuts;
    std::vector<uint8_t> _is_kept;
  };

  template<typename From, typename ValueOf>
  std::vector<T> SelectAscending(std::span<const std::span<const From>> lists,
                                 std::span<const size_t> ranks,
                                 const ValueOf& value_of) const {
    size_t size = 0;
    for (const auto list : lists) {
      size += list.size();
    }
    if constexpr (kFewValues<T>) {
      const EveryValue parts;
      const std::vector<Share> shares = Split(lists, size, parts, value_of);
      return SelectInParts(parts, shares, Locate(SizesOf(shares), ranks));
    } else {
      if (size <= kAlone) {
        return SelectAlone(lists, size, ranks, value_of);
      }
      SampledParts parts{Sample(lists, size, value_of), size, ranks};
      std::vector<Share> shares = Split(lists, size, parts, value_of);
      const std::vector<Place> places = Locate(SizesOf(shares), ranks);
      if (absl::c_any_of(places, [&](const Place& place) {
            return !parts.IsValue(place.part) && !parts.IsKept(place.part);
          })) {
        parts.KeepOnly(places);
        shares = Split(lists, size, parts, value_of);
      }
      return SelectInParts(parts, shares, places);
    }
  }

  template<typename From, typename ValueOf>
  std::vector<T> SelectAlone(std::span<const std::span<const From>> lists,
                             size_t size, std::span<const size_t> ranks,
                             const ValueOf& value_of) const {
    std::vector<T> values;
    values.reserve(size);
    for (const auto list : lists) {
      for (const From& from : list) {
        values.push_back(value_of(from));
      }
    }
    std::vector<T> selected;
    selected.reserve(ranks.size());
    size_t begin = 0;
    for (const size_t rank : ranks) {
      ordering::Select(values.data() + begin, size - begin, rank - begin,
                       kLess);
      selected.push_back(values[rank]);
      begin = rank;
    }
    return selected;
  }

  template<typename From, typename ValueOf>
  std::vector<T> Sample(std::span<const std::span<const From>> lists,
                        size_t size, const ValueOf& value_of) const {
    std::vector<T> sample;
    sample.reserve(kSamples);
    std::minstd_rand random;
    const size_t step = size / kSamples;
    size_t before = 0;
    for (size_t i = 0; i != kSamples; ++i) {
      const size_t at = i * step + random() % step;
      while (at - before >= lists.front().size()) {
        before += lists.front().size();
        lists = lists.subspan(1);
      }
      sample.push_back(value_of(lists.front()[at - before]));
    }
    ordering::UnstableSort(std::span{sample}, kLess);
    return sample;
  }

  template<typename From, typename Parts, typename ValueOf>
  std::vector<Share> Split(std::span<const std::span<const From>> lists,
                           size_t size, const Parts& parts,
                           const ValueOf& value_of) const {
    constexpr size_t kRowsPerPart = 8;
    const Workers workers = QueryWorkers(_context);
    const size_t share_rows = std::max(kAlone, kRowsPerPart * parts.Size());
    std::vector<Share> shares(
      std::clamp<size_t>(size / share_rows, 1, workers.width));
    ParallelFor(workers, shares.size(), [&](size_t i) {
      Share share{
        .sizes = std::vector<size_t>(parts.Size()),
        .kept = std::vector<std::vector<T>>(Parts::kKeeps ? parts.Size() : 0)};
      const size_t begin = i * lists.size() / shares.size();
      const size_t end = (i + 1) * lists.size() / shares.size();
      for (const auto list : lists.subspan(begin, end - begin)) {
        _context.InterruptCheck();
        for (const From& from : list) {
          const T value = value_of(from);
          const size_t part = parts.PartOf(value);
          ++share.sizes[part];
          if constexpr (Parts::kKeeps) {
            if (parts.IsKept(part)) {
              share.kept[part].push_back(value);
            }
          }
        }
      }
      shares[i] = std::move(share);
    });
    return shares;
  }

  std::vector<size_t> SizesOf(std::span<const Share> shares) const {
    constexpr size_t kPartsTogether = size_t{1} << 12;
    std::vector<size_t> sizes(shares.front().sizes.size());
    ParallelFor(QueryWorkers(_context),
                math::DivCeil64(sizes.size(), kPartsTogether), [&](size_t i) {
                  const size_t begin = i * kPartsTogether;
                  const size_t end =
                    std::min(begin + kPartsTogether, sizes.size());
                  for (const Share& share : shares) {
                    for (size_t part = begin; part < end; ++part) {
                      sizes[part] += share.sizes[part];
                    }
                  }
                });
    return sizes;
  }

  static std::vector<Place> Locate(std::span<const size_t> sizes,
                                   std::span<const size_t> ranks) {
    std::vector<Place> places;
    places.reserve(ranks.size());
    size_t part = 0;
    size_t begin = 0;
    size_t end = sizes[0];
    for (const size_t rank : ranks) {
      while (rank >= end) {
        begin = end;
        end += sizes[++part];
      }
      places.push_back({part, rank - begin});
    }
    return places;
  }

  template<typename Parts>
  std::vector<T> SelectInParts(const Parts& parts,
                               std::span<const Share> shares,
                               std::span<const Place> places) const {
    std::vector<T> selected(places.size());
    std::vector<size_t> begins;
    for (size_t i = 0; i != places.size(); ++i) {
      if (parts.IsValue(places[i].part)) {
        selected[i] = parts.ValueOf(places[i].part);
      } else if (i == 0 || places[i].part != places[i - 1].part) {
        begins.push_back(i);
      }
    }
    if constexpr (Parts::kKeeps) {
      ParallelFor(QueryWorkers(_context), begins.size(), [&](size_t i) {
        const size_t part = places[begins[i]].part;
        std::vector<std::span<const T>> lists;
        for (const Share& share : shares) {
          lists.push_back(share.kept[part]);
        }
        std::vector<size_t> ranks;
        for (const Place& place : places.subspan(begins[i])) {
          if (place.part != part) {
            break;
          }
          ranks.push_back(place.rank);
        }
        absl::c_copy(SelectAscending(std::span<const std::span<const T>>{lists},
                                     ranks, std::identity{}),
                     selected.begin() + begins[i]);
      });
    }
    return selected;
  }

  duckdb::ClientContext& _context;
};

}  // namespace irs
