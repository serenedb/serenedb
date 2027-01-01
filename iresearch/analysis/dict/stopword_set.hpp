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

#include <string>
#include <string_view>
#include <vector>

#include "iresearch/analysis/dict/string_table.hpp"
#include "iresearch/io/cache/shared_object_cache.hpp"

namespace irs::analysis {

struct StopwordSet final : duckdb::ObjectCacheEntry,
                           dict::StringSet<std::string> {
  static std::shared_ptr<const StopwordSet> GetOrBuild(
    duckdb::SharedObjectCache& cache, std::unique_ptr<StopwordSet> set) {
    const auto hash = ToHex(set->Hash());
    return cache.GetOrBuild<StopwordSet>(std::string_view{hash},
                                         [&] { return std::move(set); });
  }

  explicit StopwordSet(std::vector<std::string> mask) {
    Reserve(mask);
    for (auto& word : mask) {
      Insert(std::move(word));
    }
  }

  duckdb::idx_t GetEstimatedCacheMemory() const final { return MemoryBytes(); }
};

}  // namespace irs::analysis
