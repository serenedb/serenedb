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
#include <bit>
#include <cstdint>
#include <limits>
#include <utility>
#include <vector>

#include "iresearch/search/terms/predicate.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/hash/scatter.hpp"
#include "server/function/search/highlight/token_positions.hpp"

namespace sdb::connector::highlight {

class TokenPattern {
 public:
  TokenPattern(irs::TermPredicate::ptr predicate, TokenPositions* part)
    : _predicate{std::move(predicate)}, _part{part}, _recent(kRecent) {}

  TokenPositions* Part() const noexcept { return _part; }

  bool Accepts(const duckdb::string_t& term) {
    if (!term.IsInlined()) {
      return _predicate->Accepts(term.AsBytesView());
    }
    static constexpr auto kShift = irs::ScatterShift(kRecent);
    const auto words = std::bit_cast<Words>(term);
    auto& recent = _recent[irs::ScatteredSlot(words[0] ^ words[1], kShift)];
    if (recent.term != words) {
      recent = {words, _predicate->Accepts(term.AsBytesView())};
    }
    return recent.is_accepted;
  }

 private:
  using Words = std::array<uint64_t, 2>;

  struct Recent {
    Words term{std::numeric_limits<uint64_t>::max()};
    bool is_accepted = false;
  };

  static constexpr size_t kRecent = 2048;

  irs::TermPredicate::ptr _predicate;
  TokenPositions* _part;
  std::vector<Recent> _recent;
};

}  // namespace sdb::connector::highlight
