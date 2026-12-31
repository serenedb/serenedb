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

#include "iresearch/utils/encoding/beginnings.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>

namespace irs::encoding {

void BeginningFinder::Find(std::span<const uint32_t> shared,
                           const SharePrices& prices, Beginnings& to) {
  FindIntervals(shared, prices);
  Price(prices);
  Take(static_cast<uint32_t>(shared.size()), to);
}

void BeginningFinder::FindIntervals(std::span<const uint32_t> shared,
                                    const SharePrices& prices) {
  const auto texts = static_cast<uint32_t>(shared.size());
  _starts.resize(texts + 2);
  _intervals.resize(texts + 1);
  auto* top = _starts.data();
  auto* out = _intervals.data();
  *top = {0, 0};
  for (uint32_t i = 1; i <= texts; ++i) {
    const uint32_t bytes = i == texts ? 0 : shared[i];
    uint32_t first = i - 1;
    while (top->bytes > bytes) {
      first = top->first;
      const uint64_t members = i - first;
      *out = {first, i, top->bytes, -1};
      out += (members - 1) * top->bytes * prices.byte >
                 prices.node + members * prices.level
               ? 1
               : 0;
      --top;
    }
    top[1] = {first, bytes};
    top += top->bytes < bytes ? 1 : 0;
  }
  _intervals.resize(static_cast<size_t>(out - _intervals.data()));
}

void BeginningFinder::Close(uint32_t top, float node, float level) {
  const auto& open = _open[top];
  auto& interval = _intervals[open.interval];
  const auto& costs = _costs[top];
  auto& into = _costs[top - 1];
  const uint32_t members = interval.end - interval.first;
  const auto texts = static_cast<float>(members - open.inside);
  const float together =
    node + static_cast<float>(members) * level + costs[top];
  const float bytes = _depths[top];
  interval.limit = -1;
  for (uint32_t at = 0; at < top; at += kLanes) {
    const auto above = bytes - simd::Load<simd::F32x8>(_depths.data() + at);
    const auto apart =
      texts * above + simd::Load<simd::F32x8>(costs.data() + at);
    const auto whole = above + together;
    const auto better = whole < apart;
    simd::Store(into.data() + at, simd::Load<simd::F32x8>(into.data() + at) +
                                    (better ? whole : apart));
    uint32_t chosen = simd::MoveMask(better);
    chosen &= (uint32_t{2} << (std::min(top - at, kLanes) - 1)) - 1;
    if (chosen != 0) {
      interval.limit =
        static_cast<int32_t>(_depths[at + std::bit_width(chosen) - 1]);
    }
  }
  _open[top - 1].inside += members;
}

void BeginningFinder::Price(const SharePrices& prices) {
  const float unit = 1 / static_cast<float>(prices.byte);
  const float node = static_cast<float>(prices.node) * unit;
  const float level = static_cast<float>(prices.level) * unit;
  uint32_t top = 0;
  _open[0] = {};
  _depths.fill(0);
  _costs[0].fill(0);
  for (size_t i = _intervals.size(); i-- != 0;) {
    const auto& interval = _intervals[i];
    while (top != 0 && _open[top].first >= interval.end) {
      Close(top--, node, level);
    }
    if (top + 1 == kMostOpen) {
      continue;
    }
    ++top;
    _open[top] = {static_cast<uint32_t>(i), interval.first, 0};
    _depths[top] = static_cast<float>(interval.bytes);
    std::fill_n(_costs[top].begin(), top / kLanes * kLanes + kLanes, 0.0F);
  }
  while (top != 0) {
    Close(top--, node, level);
  }
}

void BeginningFinder::Take(uint32_t texts, Beginnings& to) {
  to.nodes.clear();
  to.runs.clear();
  _chosen.clear();
  uint32_t next = texts;
  const auto cut_at = [&](uint32_t end) {
    while (next > end) {
      const auto node = _chosen.empty() ? Chosen{} : _chosen.back();
      const uint32_t stop = std::max(end, node.first);
      to.runs.push_back({next, node.node});
      next = stop;
      while (!_chosen.empty() && _chosen.back().first >= next) {
        _chosen.pop_back();
      }
    }
  };
  for (size_t i = _intervals.size(); i-- != 0;) {
    const auto& interval = _intervals[i];
    if (interval.limit < 0) {
      continue;
    }
    cut_at(interval.end);
    const auto above = _chosen.empty() ? Chosen{} : _chosen.back();
    if (interval.limit < static_cast<int32_t>(above.bytes)) {
      continue;
    }
    to.nodes.push_back({interval.first, interval.bytes, above.node});
    _chosen.push_back({interval.first, interval.bytes,
                       static_cast<uint32_t>(to.nodes.size())});
  }
  cut_at(0);
  absl::c_reverse(to.runs);
}

}  // namespace irs::encoding
