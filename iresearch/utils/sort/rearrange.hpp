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

namespace irs::ordering {

template<typename Items>
void RearrangeInPlace(std::span<uint64_t> sources, Items items) {
  constexpr size_t kChains = 16;
  constexpr size_t kIndexBits = 32;
  constexpr uint64_t kMoved = 1;
  constexpr uint64_t kFirstKept = 2;
  struct Chain {
    size_t to;
    size_t from;
  };
  std::array<typename Items::Item, kChains> kept;
  std::array<Chain, kChains> chains;

  for (auto& source : sources) {
    source = static_cast<uint32_t>(source);
  }
  const auto expect = [&](size_t from) {
    __builtin_prefetch(&sources[from], 1);
    items.Prefetch(from);
    return from;
  };
  size_t next = 0;
  const auto start = [&](size_t slot, Chain& chain) {
    while (next < sources.size() && sources[next] >> kIndexBits != 0) {
      ++next;
    }
    if (next == sources.size()) {
      return false;
    }
    kept[slot] = items.Get(next);
    chain = {.to = next, .from = expect(sources[next])};
    sources[next++] |= (kFirstKept + slot) << kIndexBits;
    return true;
  };

  size_t count = 0;
  while (count < kChains && start(count, chains[count])) {
    ++count;
  }
  while (count != 0) {
    for (size_t i = 0; i < count;) {
      auto& chain = chains[i];
      auto& source = sources[chain.from];
      const uint64_t state = source >> kIndexBits;
      const size_t from = static_cast<uint32_t>(source);
      source = kMoved << kIndexBits | from;
      if (state < kFirstKept) {
        items.Set(chain.to, items.Get(chain.from));
        chain = {.to = chain.from, .from = expect(from)};
        ++i;
        continue;
      }
      const size_t slot = state - kFirstKept;
      items.Set(chain.to, kept[slot]);
      if (start(slot, chain)) {
        ++i;
      } else {
        chain = chains[--count];
      }
    }
  }
}

}  // namespace irs::ordering
