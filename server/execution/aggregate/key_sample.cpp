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

#include "server/execution/aggregate/key_sample.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <functional>
#include <vector>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/utils/math/distinct_estimate.hpp"
#include "iresearch/utils/sort/select.hpp"

namespace irs {
namespace {

struct Met {
  uint16_t last_place = 0;
  uint16_t places = 0;

  bool In(uint16_t place) {
    const bool is_new = last_place != place;
    last_place = place;
    places += is_new;
    return is_new;
  }
};

struct Load {
  uint32_t rows = 0;
  uint32_t runs = 0;
  Met met;
};

}  // namespace

double KeySample::Groups() const {
  const double unmet =
    (places - 1) / places * once * (once - 1) / (2 * (twice + 1));
  return DrawsForDistinct(std::min(keys + unmet, bins - 1), bins);
}

KeySample KeySample::Of(duckdb::ClientContext& context,
                        std::span<const HashRunWindow> windows,
                        size_t windows_per_place, size_t top) {
  static constexpr size_t kLoads = size_t{1} << 11;
  static constexpr size_t kBinsPerRun = 4;
  static constexpr double kFrequentKeys = 256;
  KeySample sample;
  size_t runs = 0;
  for (const auto& window : windows) {
    runs += window.runs;
  }
  if (runs == 0) {
    return sample;
  }
  std::vector<Met> keys(std::bit_ceil(kBinsPerRun * runs));
  std::array<Load, kLoads> loads{};
  PinnedHashRuns pinned{duckdb::BufferManager::GetBufferManager(context)};
  uint16_t place = 0;
  for (size_t first = 0; first < windows.size(); first += windows_per_place) {
    ++place;
    const auto of_place = windows.subspan(
      first, std::min(windows_per_place, windows.size() - first));
    size_t rows = 0;
    for (const auto& window : of_place) {
      if (window.runs == 0) {
        continue;
      }
      const HashRuns words{pinned.Of(*window.block) + window.begin,
                           window.runs};
      for (const uint64_t run : words) {
        const uint32_t length = HashRun::LengthOf(run);
        const size_t key = HashRun::PartOf(run);
        keys[key % keys.size()].In(place);
        auto& load = loads[HashRun::BinOf(run) % kLoads];
        load.rows += length;
        load.runs += 1;
        load.met.In(place);
        rows += length;
      }
    }
    sample.places += rows != 0;
    sample.rows += static_cast<double>(rows);
  }
  sample.runs = static_cast<double>(runs);
  sample.bins = static_cast<double>(keys.size());
  for (const auto& key : keys) {
    sample.keys += key.places != 0;
    sample.once += key.places == 1;
    sample.twice += key.places == 2;
  }
  const auto last =
    std::partition(loads.begin(), loads.end(), [&](const Load& load) {
      return static_cast<double>(load.runs) * kFrequentKeys >= sample.runs &&
             static_cast<double>(2 * load.met.places) > sample.places;
    });
  const size_t frequent = last - loads.begin();
  if (frequent > top) {
    std::nth_element(
      loads.begin(), loads.begin() + top - 1, last,
      [](const Load& l, const Load& r) { return l.rows > r.rows; });
  }
  for (const auto& load : std::span{loads}.first(std::min(frequent, top))) {
    sample.runs_of_top += load.runs;
    sample.rows_of_top += load.rows;
  }
  return sample;
}

}  // namespace irs
