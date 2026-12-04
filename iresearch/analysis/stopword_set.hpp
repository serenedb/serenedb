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

#include <absl/strings/str_cat.h>

#include <cstring>
#include <duckdb/storage/shared_object_cache.hpp>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/analysis/text/dict/string_table.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::analysis {

struct StopwordMemory {
  explicit StopwordMemory(size_t long_bytes) : long_bytes{long_bytes} {
    if (long_bytes != 0) {
      long_words = MakeTrackedUniqueForOverwrite<char[]>(
        TrackedAllocator<>{budget}, long_bytes);
    }
  }

  LocalBudget budget;
  size_t long_bytes;
  TrackedUniquePtr<char[]> long_words;
};

struct StopwordSet final
  : duckdb::ObjectCacheEntry,
    private StopwordMemory,
    dict::StringSet<std::string_view, containers::TrackedFlatHashSet> {
  using Set = dict::StringSet<std::string_view, containers::TrackedFlatHashSet>;

  static constexpr std::string_view ObjectType() { return "stopword_set"; }

  std::string GetObjectType() final { return std::string{ObjectType()}; }

  static duckdb::shared_ptr<const StopwordSet> GetOrBuild(
    duckdb::SharedObjectCache& cache, duckdb::unique_ptr<StopwordSet> set) {
    char hex[duckdb::MD5Context::MD5_HASH_LENGTH_TEXT];
    set->Hash(hex);
    const auto key =
      absl::StrCat(ObjectType(), ":", std::string_view{hex, sizeof(hex)});
    return cache.GetOrBuild<StopwordSet>(key, [&] { return std::move(set); });
  }

  explicit StopwordSet(const std::vector<std::string>& mask)
    : StopwordMemory{LongBytes(mask)}, Set{TrackedAllocator<>{budget}} {
    auto* next = long_words.get();
    for (const auto& word : mask) {
      std::string_view key = word;
      if (dict::detail::TableOf(key) == dict::detail::kFixedClasses) {
        if (Contains(key)) {
          continue;
        }
        std::memcpy(next, key.data(), key.size());
        key = {next, key.size()};
        next += key.size();
      }
      Insert(key);
    }
  }

  bool IsMemoryCounted() const final { return true; }

  duckdb::optional_idx GetEstimatedCacheMemory() const final {
    return long_bytes + MemoryBytes();
  }

  static size_t LongBytes(const std::vector<std::string>& mask) noexcept {
    size_t bytes = 0;
    for (const auto& word : mask) {
      if (dict::detail::TableOf(word) == dict::detail::kFixedClasses) {
        bytes += word.size();
      }
    }
    return bytes;
  }
};

}  // namespace irs::analysis
