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
#include <span>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs {

class KeyReturns {
 public:
  static constexpr size_t kSteps = 32;
  static constexpr double kKeysPerStep = 0.72;

  KeyReturns(const std::array<double, kSteps>& returned, double watched,
             double expected)
    : _watched{watched / expected}, _expected{expected} {
    double sum = 0;
    double distances = 0;
    for (size_t step = 0; step != kSteps; ++step) {
      const auto part = returned[step] / expected;
      sum += part;
      distances += part * kKeysPerStep * static_cast<double>(size_t{1} << step);
      _returned[step] = sum;
      _distances[step] = distances;
    }
  }

  double PartFound(double groups, double most_keys) const noexcept {
    constexpr size_t kRounds = 6;
    constexpr double kLeastNew = 0.001;
    double found = 0;
    for (size_t round = 0; round != kRounds; ++round) {
      const auto reach =
        std::min(groups / std::max(1 - found, kLeastNew), most_keys);
      const auto steps =
        std::bit_width(static_cast<uint64_t>(reach / kKeysPerStep));
      const auto last = std::min<size_t>(steps, kSteps) - 1;
      const auto returned = _returned[last] - _distances[last] / reach;
      const auto stored = std::max(0., _watched - returned);
      const auto error = std::sqrt(stored / _expected);
      found = std::clamp(std::clamp(returned / std::max(_watched, kLeastNew),
                                    1 - stored - error, 1 - stored + error),
                         0., 1.);
    }
    return found;
  }

 private:
  std::array<double, kSteps> _returned;
  std::array<double, kSteps> _distances;
  double _watched;
  double _expected;
};

class KeyDistances {
 public:
  void Note(std::span<const uint64_t> hashes, size_t stored) {
    constexpr size_t kKeysPerNew = 16;
    constexpr uint32_t kChunksPerLook = 4;
    const auto keys = static_cast<uint32_t>(hashes.size());
    const bool finds_most = kKeysPerNew * stored < keys;
    if (finds_most || (_dozes && ++_chunks % kChunksPerLook != 0)) {
      _keys += finds_most ? keys : 0;
      _row += keys;
      return;
    }
    Watch(hashes);
    _keys += keys;
    _row += keys;
  }

  uint32_t KeysSinceAsked() const noexcept { return _row - _asked_at; }

  KeyReturns Ask(double keys_per_table) {
    constexpr double kKeptPerTable = 0.8;
    constexpr double kFewReturns = 0.03;
    const KeyReturns returns{_returned, _watched,
                             std::max(_keys, 1.) / kKeysPerWatched};
    const auto kept =
      std::pow(kKeptPerTable, KeysSinceAsked() / keys_per_table);
    double returned = 0;
    for (auto& count : _returned) {
      returned += count;
      count *= kept;
    }
    _dozes = returned < kFewReturns * _watched;
    _watched *= kept;
    _keys *= kept;
    _asked_at = _row;
    return returns;
  }

 private:
  static constexpr double kKeysPerWatched = 256;
  static constexpr uint64_t kWatchedBits = uint64_t{255} << 24;

  struct Seen {
    uint32_t tag = 0;
    uint32_t row = 0;
  };

  void Watch(std::span<const uint64_t> hashes) {
    constexpr size_t kLanes = simd::kLanes<simd::U64x4>;
    constexpr size_t kParts = 4;
    const auto is_watched = [&](size_t at) IRS_FORCE_INLINE {
      return (simd::Load<simd::U64x4>(hashes.data() + at) & kWatchedBits) == 0;
    };
    size_t i = 0;
    for (; i + kParts * kLanes <= hashes.size(); i += kParts * kLanes) {
      if (simd::AnyLane(is_watched(i) | is_watched(i + kLanes) |
                        is_watched(i + 2 * kLanes) |
                        is_watched(i + 3 * kLanes))) [[unlikely]] {
        WatchEach(hashes, i, i + kParts * kLanes);
      }
    }
    WatchEach(hashes, i, hashes.size());
  }

  void WatchEach(std::span<const uint64_t> hashes, size_t from, size_t to) {
    for (auto i = from; i != to; ++i) {
      const auto hash = hashes[i];
      if ((hash & kWatchedBits) != 0) {
        continue;
      }
      _watched += 1;
      auto& seen = _seen[(hash >> 32) % _seen.size()];
      const auto tag = static_cast<uint32_t>(hash ^ hash >> 45) | 1;
      const auto row = _row + static_cast<uint32_t>(i);
      if (seen.tag == tag) {
        _returned[std::min<size_t>(std::bit_width(row - seen.row),
                                   KeyReturns::kSteps - 1)] += 1;
      }
      seen = {.tag = tag, .row = row};
    }
  }

  std::array<Seen, 8192> _seen{};
  std::array<double, KeyReturns::kSteps> _returned{};
  double _watched = 0;
  double _keys = 0;
  uint32_t _row = 0;
  uint32_t _asked_at = 0;
  uint32_t _chunks = 0;
  bool _dozes = false;
};

}  // namespace irs
