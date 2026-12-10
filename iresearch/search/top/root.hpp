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

#include <cstdint>

#include "iresearch/index/iterators.hpp"
#include "iresearch/search/detail/scored_context.hpp"
#include "iresearch/search/scorers/root_window.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/memory.hpp"

namespace irs::top {

struct Context {
  PlanMemory& memory;
  const Scorer& scorer;
  ColumnArgsFetcher& fetcher;
  detail::TableFilter* table = nullptr;
  bool prune = false;
  bool bounds = false;
  uint32_t k = 0;
  doc_id_t span = 0;
};

inline bool PruneByBounds(const Context& ctx) noexcept {
  return ctx.prune && ctx.bounds;
}

inline detail::ScoredCtx ScoredOf(const Context& ctx) noexcept {
  return {
    .memory = ctx.memory,
    .scorer = &ctx.scorer,
    .fetcher = &ctx.fetcher,
  };
}

struct Root : memory::ArenaOnly {
  using ptr = ArenaUniquePtr<Root>;

  virtual ~Root() = default;

  virtual void Run(doc_id_t min, doc_id_t max,
                   LoserScoreCollector& collector) = 0;
};

}  // namespace irs::top
