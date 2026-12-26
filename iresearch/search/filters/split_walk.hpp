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
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

#include "iresearch/index/iterators.hpp"
#include "iresearch/search/detail/collectors.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/parallel_for.hpp"

namespace irs {

template<typename Words, typename Walk>
void SplitWalk(const PrepareContext& ctx, SeekTermIterator& terms, Words& words,
               Walk&& walk) {
  constexpr uint32_t kFirstLoads = 64;
  constexpr uint32_t kPartLoads = 16;
  if (ctx.client && duckdb::TaskScheduler::QueryThreads(*ctx.client) > 1 &&
      (!ctx.collector || !ctx.collector->Counts())) {
    terms.Limit(kFirstLoads);
  }
  walk(terms, words);
  const auto rest = terms.Rest();
  if (rest == 0) {
    return;
  }
  std::vector<Words> parts(std::max(1U, rest / kPartLoads));
  On(ctx.client)(parts.size(), [&](size_t i) {
    Words part;
    walk(*terms.Part(i, parts.size()), part);
    parts[i] = std::move(part);
  });
  words.Append(parts);
}

}  // namespace irs
