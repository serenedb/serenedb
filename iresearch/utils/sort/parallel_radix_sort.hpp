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
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::ordering {

class WordSplitters {
 public:
  static constexpr size_t kMostBuckets = 256;

  template<typename T, typename WordOf>
  WordSplitters(std::span<const T> items, size_t buckets, WordOf word_of) {
    constexpr size_t kSamplesPerBucket = 32;
    ScratchVector<uint64_t> sample(buckets * kSamplesPerBucket);
    const auto step = items.size() / sample.size();
    for (size_t at = 0; at != sample.size(); ++at) {
      sample[at] = word_of(items[at * step + step / 2]);
    }
    UnstableSort(std::span{sample});
    _first_words.fill(~uint64_t{0});
    for (size_t bucket = 1; bucket != buckets; ++bucket) {
      _first_words[bucket - 1] = sample[bucket * kSamplesPerBucket];
    }
  }

  uint8_t BucketOf(uint64_t word) const noexcept {
    size_t bucket = 0;
    for (size_t half = kMostBuckets / 2; half != 0; half /= 2) {
      bucket += _first_words[bucket + half - 1] <= word ? half : 0;
    }
    return static_cast<uint8_t>(bucket);
  }

 private:
  std::array<uint64_t, kMostBuckets> _first_words;
};

template<typename T, typename WordOf>
void ParallelRadixSort(std::span<T> items, OneWord<WordOf> keys,
                       duckdb::Allocator& allocator, Parallel parallel) {
  constexpr size_t kItemsPerTask = size_t{1} << 16;
  constexpr size_t kItemsPerBucket = size_t{1} << 14;
  const size_t n = items.size();
  if (n < 2 * kItemsPerTask) {
    RadixSortInPlace(items, keys);
    return;
  }
  const size_t buckets =
    std::min(n / kItemsPerBucket, WordSplitters::kMostBuckets);
  const WordSplitters splitters{std::span<const T>{items}, buckets,
                                keys.word_of};
  const size_t tasks = (n + kItemsPerTask - 1) / kItemsPerTask;
  auto memory = allocator.Allocate(n * (sizeof(T) + sizeof(uint8_t)));
  auto* const spare = reinterpret_cast<T*>(memory.get());
  auto* const homes = memory.get() + n * sizeof(T);
  std::vector<std::array<size_t, WordSplitters::kMostBuckets>> places(tasks);
  parallel(tasks, [&](size_t task) {
    auto& counts = places[task];
    counts.fill(0);
    const auto end = std::min(n, (task + 1) * kItemsPerTask);
    for (size_t at = task * kItemsPerTask; at != end; ++at) {
      homes[at] = splitters.BucketOf(keys.word_of(items[at]));
      ++counts[homes[at]];
    }
  });
  std::array<size_t, WordSplitters::kMostBuckets + 1> starts;
  size_t next = 0;
  for (size_t bucket = 0; bucket != WordSplitters::kMostBuckets; ++bucket) {
    starts[bucket] = next;
    for (auto& counts : places) {
      next += std::exchange(counts[bucket], next);
    }
  }
  starts.back() = next;
  parallel(tasks, [&](size_t task) {
    auto& own = places[task];
    const auto end = std::min(n, (task + 1) * kItemsPerTask);
    for (size_t at = task * kItemsPerTask; at != end; ++at) {
      spare[own[homes[at]]++] = items[at];
    }
  });
  parallel(WordSplitters::kMostBuckets, [&](size_t bucket) {
    const auto begin = starts[bucket];
    const auto size = starts[bucket + 1] - begin;
    if (size == 0) {
      return;
    }
    auto* const wanted = items.data() + begin;
    const T* const sorted =
      RadixSort(spare + begin, std::span{wanted, size}, size, keys);
    if (sorted != wanted) {
      std::copy_n(sorted, size, wanted);
    }
  });
}

}  // namespace irs::ordering
