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

#include <iresearch/storage/shared_object_cache.hpp>
#include <string>
#include <string_view>

#include "iresearch/analysis/text/dict/string_table.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::analysis {

struct StopwordMemory {
  explicit StopwordMemory(TrackedAllocator<> alloc) noexcept : budget{alloc} {}

  LocalBudget budget;
  ArenaAllocator long_words{TrackedAllocator<>{budget}};
};

struct StopwordSet final : duckdb::ObjectCacheEntry,
                           Tracked,
                           private StopwordMemory,
                           dict::StringSet<containers::TrackedFlatHashSet> {
  using Set = dict::StringSet<containers::TrackedFlatHashSet>;

  static constexpr std::string_view ObjectType() { return "stopword_set"; }

  std::string GetObjectType() final { return std::string{ObjectType()}; }

  static std::shared_ptr<const StopwordSet> GetOrBuild(
    duckdb::SharedObjectCache& cache, std::unique_ptr<StopwordSet> set) {
    char hex[duckdb::MD5Context::MD5_HASH_LENGTH_TEXT];
    set->Hash(hex, TrackedAllocator<>{set->budget});
    const auto key =
      absl::StrCat(ObjectType(), ":", std::string_view{hex, sizeof(hex)});
    return cache.GetOrBuild<StopwordSet>(key, [&] { return std::move(set); });
  }

  StopwordSet(TrackedAllocator<> alloc, const containers::TrackedStrings& mask)
    : StopwordMemory{alloc}, Set{TrackedAllocator<>{budget}} {
    for (const auto& word : mask) {
      Add(word.AsView());
    }
  }

  void Add(std::string_view word) { Insert(long_words, word); }

  duckdb::optional_idx GetEstimatedCacheMemory() const final {
    return long_words.AllocationSize() + MemoryBytes();
  }
  bool CountsOwnMemory() const final { return true; }
};

}  // namespace irs::analysis
