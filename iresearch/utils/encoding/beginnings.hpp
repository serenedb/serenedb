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

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::encoding {

struct SharePrices {
  uint32_t byte = 16;
  uint32_t node = 320;
  uint32_t level = 32;
};

struct Beginning {
  uint32_t first;
  uint32_t bytes;
  uint32_t parent;
};

struct SharedRun {
  uint32_t end;
  uint32_t node;
};

struct Beginnings {
  uint32_t BytesOf(uint32_t node) const noexcept {
    return node == 0 ? 0 : nodes[node - 1].bytes;
  }

  std::vector<Beginning> nodes;
  std::vector<SharedRun> runs;
};

class BeginningFinder {
 public:
  void Find(std::span<const uint32_t> shared, const SharePrices& prices,
            Beginnings& to);

 private:
  static constexpr uint32_t kMostOpen = 64;
  static constexpr uint32_t kLanes = 8;

  struct Interval {
    uint32_t first;
    uint32_t end;
    uint32_t bytes;
    int32_t limit;
  };

  struct Start {
    uint32_t first;
    uint32_t bytes;
  };

  struct Open {
    uint32_t interval;
    uint32_t first;
    uint32_t inside;
  };

  struct Chosen {
    uint32_t first;
    uint32_t bytes;
    uint32_t node;
  };

  using Costs = std::array<float, kMostOpen + kLanes>;

  void FindIntervals(std::span<const uint32_t> shared,
                     const SharePrices& prices);
  void Price(const SharePrices& prices);
  void Close(uint32_t top, float node, float level);
  void Take(uint32_t texts, Beginnings& to);

  ScratchVector<Interval> _intervals;
  ScratchVector<Start> _starts;
  std::vector<Chosen> _chosen;
  std::array<Open, kMostOpen> _open;
  Costs _depths;
  std::array<Costs, kMostOpen> _costs;
};

}  // namespace irs::encoding
