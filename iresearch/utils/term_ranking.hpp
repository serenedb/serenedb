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
#include <bit>
#include <cstdint>
#include <iresearch/common/types/string_type.hpp>
#include <limits>
#include <vector>

#include "iresearch/utils/string.hpp"

namespace irs {

template<uint32_t kBits, uint32_t kPasses, typename T, typename Key>
void RadixSort(std::vector<T>& items, std::vector<T>& spare,
               std::vector<uint32_t>& counts, Key key) {
  constexpr size_t kBuckets = size_t{1} << kBits;
  constexpr uint64_t kMask = kBuckets - 1;
  const size_t n = items.size();
  spare.reserve(n);
  spare.resize(n);
  counts.assign(kPasses * kBuckets, 0);
  for (const auto& item : items) {
    const uint64_t k = key(item);
    for (uint32_t pass = 0; pass < kPasses; ++pass) {
      ++counts[pass * kBuckets + ((k >> (kBits * pass)) & kMask)];
    }
  }
  const uint64_t probe = key(items[0]);
  for (uint32_t pass = 0; pass < kPasses; ++pass) {
    const uint32_t shift = kBits * pass;
    auto* const c = counts.data() + pass * kBuckets;
    if (c[(probe >> shift) & kMask] == n) {
      continue;
    }
    uint32_t sum = 0;
    for (size_t b = 0; b < kBuckets; ++b) {
      const auto count = c[b];
      c[b] = sum;
      sum += count;
    }
    for (const auto& item : items) {
      spare[c[(static_cast<uint64_t>(key(item)) >> shift) & kMask]++] = item;
    }
    items.swap(spare);
  }
}

struct RankedTerm {
  uint64_t key;
  uint32_t id;
};

template<typename TermAt>
void RankTerms(std::vector<RankedTerm>& ranked, std::vector<RankedTerm>& spare,
               std::vector<uint32_t>& counts, uint64_t min_key,
               uint64_t max_key, TermAt term_at) {
  constexpr size_t kRadixThreshold = 256;
  constexpr size_t kWideDigitsThreshold = size_t{1} << 16;
  constexpr uint32_t kRekeyMinShared = 4;
  constexpr uint32_t kRekeyMaxSkip = 64;
  uint32_t skip = 0;
  while (skip < kRekeyMaxSkip && max_key != 0) {
    const uint64_t diff = min_key ^ max_key;
    const auto shared =
      diff ? static_cast<uint32_t>(std::countl_zero(diff)) / 8 : 8;
    if (shared < kRekeyMinShared) {
      break;
    }
    skip += shared;
    min_key = std::numeric_limits<uint64_t>::max();
    max_key = 0;
    for (auto& term : ranked) {
      const auto key = HeadAt(term_at(term.id).AsBytesView(), skip);
      term.key = key;
      min_key = std::min(min_key, key);
      max_key = std::max(max_key, key);
    }
  }
  const auto by_term = [&](const RankedTerm& lhs, const RankedTerm& rhs) {
    const duckdb::string_t& lt = term_at(lhs.id);
    const duckdb::string_t& rt = term_at(rhs.id);
    return lt != rt ? lt < rt : lhs.id < rhs.id;
  };
  const auto less = [&](const RankedTerm& lhs, const RankedTerm& rhs) {
    return lhs.key != rhs.key ? lhs.key < rhs.key : by_term(lhs, rhs);
  };
  if (absl::c_is_sorted(ranked, less)) {
    return;
  }
  if (ranked.size() < kRadixThreshold) {
    absl::c_sort(ranked, less);
    return;
  }
  const auto by_key = [](const RankedTerm& term) noexcept { return term.key; };
  if (ranked.size() < kWideDigitsThreshold) {
    RadixSort<8, sizeof(uint64_t)>(ranked, spare, counts, by_key);
  } else {
    RadixSort<16, sizeof(uint64_t) / 2>(ranked, spare, counts, by_key);
  }
  for (size_t lo = 0, n = ranked.size(); lo < n;) {
    size_t hi = lo + 1;
    while (hi < n && ranked[hi].key == ranked[lo].key) {
      ++hi;
    }
    if (hi - lo > 1 &&
        !std::is_sorted(ranked.begin() + lo, ranked.begin() + hi, by_term)) {
      std::sort(ranked.begin() + lo, ranked.begin() + hi, by_term);
    }
    lo = hi;
  }
}

}  // namespace irs
