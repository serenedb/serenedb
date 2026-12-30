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

#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

#include "iresearch/index/iterators.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/search/filters/automaton.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/scorers/collectors.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {

template<typename Words, typename Collect>
void SplitWalk(const PrepareContext& ctx, const AutomatonOptions& pattern,
               const TermReader& field, Words& words, Collect&& collect) {
  constexpr size_t kMaxPattern = 2048;
  constexpr uint32_t kAskLoads = 64;
  constexpr uint32_t kPartLoads = 256;
  SDB_ASSERT(!ctx.client == !ctx.unprepared);
  uint64_t loads = 0;
  uint64_t parts = 0;
  TermBlocks rest;
  const auto splits = [&](uint32_t passed, TermBlocks left) {
    loads += kAskLoads;
    const auto more = loads * (left.end - left.begin) / passed;
    if (more < 2 * kPartLoads ||
        ctx.unprepared->load(std::memory_order_relaxed) >=
          duckdb::TaskScheduler::QueryThreads(*ctx.client) ||
        !Runtime::Get().Scheduler().HasFreeWorkers()) {
      return false;
    }
    parts = more / kPartLoads;
    rest = left;
    return true;
  };
  TermWalk walk;
  if (ctx.client && pattern.pattern.size() <= kMaxPattern &&
      (!ctx.collector || !ctx.collector->Counts())) {
    walk.stops = splits;
    walk.ask_loads = kAskLoads;
  }
  collect(*pattern.source->Iterator(field, walk), words);
  if (parts == 0) {
    return;
  }
  std::vector<Words> found(parts);
  On(ctx.client)(parts, [&](size_t i) {
    Words part;
    collect(*pattern.source->Iterator(field, {.blocks = rest.Part(i, parts)}),
            part);
    found[i] = std::move(part);
  });
  words.Append(found);
}

}  // namespace irs
