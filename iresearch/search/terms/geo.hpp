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

#include <absl/base/internal/endian.h>
#include <s2/s2cell_id.h>
#include <s2/s2region_term_indexer.h>

#include <array>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace irs::geo_terms {

inline std::string Term(S2CellId id, bool covering, char marker) {
  std::string out;
  if (covering) {
    out.push_back(marker);
  }
  const uint64_t be = absl::big_endian::FromHost64(id.id());
  out.append(reinterpret_cast<const char*>(&be), sizeof be);
  return out;
}

template<typename OnTerm>
void ForEachStoredTerm(const S2RegionTermIndexer::Options& options,
                       std::span<const S2CellId> covering, S2CellId point,
                       OnTerm&& on_term) {
  std::array<char, 1 + sizeof(uint64_t)> term;
  term[0] = options.marker_character();
  const auto emit = [&](S2CellId id, bool covers) {
    absl::big_endian::Store64(term.data() + 1, id.id());
    on_term(std::string_view{term.data(), term.size()}.substr(covers ? 0 : 1));
  };
  auto previous = S2CellId::None();
  const int true_max_level = options.true_max_level();
  for (const auto id : covering) {
    const int own_level = id.level();
    if (own_level < true_max_level) {
      emit(id, true);
    }
    if (own_level == true_max_level || !options.optimize_for_space()) {
      emit(id, false);
    }
    for (int level = own_level - options.level_mod();
         level >= options.min_level(); level -= options.level_mod()) {
      const auto ancestor = id.parent(level);
      if (previous != S2CellId::None() && previous.level() > level &&
          previous.parent(level) == ancestor) {
        break;
      }
      emit(ancestor, false);
    }
    previous = id;
  }
  if (point != S2CellId::None()) {
    for (int level = options.min_level(); level <= options.max_level();
         level += options.level_mod()) {
      emit(point.parent(level), false);
    }
  }
}

}  // namespace irs::geo_terms
