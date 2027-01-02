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
#include <utility>

#include "iresearch/search/terms/predicate.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/function/search/highlight/token_positions.hpp"

namespace sdb::connector::highlight {

class TokenPattern {
 public:
  TokenPattern(irs::TermPredicate::ptr predicate, TokenPositions* part,
               bool is_slow) noexcept
    : _predicate{std::move(predicate)}, _part{part}, _is_slow{is_slow} {}

  TokenPositions* Part() const noexcept { return _part; }

  IRS_FORCE_INLINE bool Accepts(const duckdb::string_t& term) {
    if (!_is_slow || !term.IsInlined()) {
      return _predicate->Accepts(term.AsBytesView());
    }
    const auto known = _known.find(std::bit_cast<Words>(term));
    return known != _known.end() ? known->second : Learn(term);
  }

 private:
  using Words = std::array<uint64_t, 2>;

  static constexpr size_t kMostKnown = size_t{1} << 14;

  IRS_NO_INLINE bool Learn(const duckdb::string_t& term) {
    if (_known.size() == kMostKnown) {
      _known.clear();
    }
    const bool accepts = _predicate->Accepts(term.AsBytesView());
    _known.emplace(std::bit_cast<Words>(term), accepts);
    return accepts;
  }

  irs::TermPredicate::ptr _predicate;
  TokenPositions* _part;
  irs::containers::FlatHashMap<Words, bool> _known;
  bool _is_slow;
};

}  // namespace sdb::connector::highlight
