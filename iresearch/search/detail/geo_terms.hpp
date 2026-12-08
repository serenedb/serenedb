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
#include <s2/s2cell_id.h>
#include <s2/s2cell_union.h>
#include <s2/s2region.h>
#include <s2/s2region_coverer.h>
#include <s2/s2region_term_indexer.h>

#include <bit>
#include <cstdint>
#include <cstring>
#include <string_view>

namespace irs::geo_terms {

inline size_t TermSize(std::string_view prefix, bool covering) noexcept {
  return prefix.size() + static_cast<size_t>(covering) + sizeof(uint64_t);
}

inline void WriteTerm(char* out, std::string_view prefix, S2CellId id,
                      bool covering, char marker) noexcept {
  out = absl::c_copy(prefix, out);
  if (covering) {
    *out++ = marker;
  }
  const uint64_t be = std::byteswap(id.id());
  std::memcpy(out, &be, sizeof be);
}

inline S2CellUnion QueryCovering(const S2RegionTermIndexer::Options& options,
                                 const S2Region& region) {
  S2RegionCoverer coverer{options};
  return coverer.GetCovering(region);
}

template<typename Visit>
void VisitCells(const S2RegionTermIndexer::Options& options,
                const S2CellUnion& covering, Visit&& visit) {
  const int true_max_level = options.true_max_level();
  S2CellId prev_id = S2CellId::None();
  for (const S2CellId id : covering) {
    int level = id.level();
    visit(id, false);
    if (options.index_contains_points_only()) {
      continue;
    }
    if (options.optimize_for_space() && level < true_max_level) {
      visit(id, true);
    }
    while ((level -= options.level_mod()) >= options.min_level()) {
      const S2CellId ancestor_id = id.parent(level);
      if (prev_id != S2CellId::None() && prev_id.level() > level &&
          prev_id.parent(level) == ancestor_id) {
        break;
      }
      visit(ancestor_id, true);
    }
    prev_id = id;
  }
}

template<typename Visit>
void VisitCells(const S2RegionTermIndexer::Options& options,
                const S2Point& point, Visit&& visit) {
  const S2CellId id{point};
  int level = options.true_max_level();
  visit(id.parent(level), false);
  if (options.index_contains_points_only()) {
    return;
  }
  for (; level >= options.min_level(); level -= options.level_mod()) {
    visit(id.parent(level), true);
  }
}

}  // namespace irs::geo_terms
