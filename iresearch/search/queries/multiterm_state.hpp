////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2022 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/queries/term_state.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/utils/sort/rearrange.hpp"

namespace irs {

struct TermReader;

class MultiTermState {
 public:
  struct Entry {
    PostingMeta cookie;
    score_t boost = kNoBoost;
    bool is_marked = false;
    const byte_type* stats = nullptr;
  };

  void Prepare(const TermReader* reader) {
    SDB_ASSERT(reader);
    SDB_ASSERT(!_reader || _reader == reader);
    _reader = reader;
  }

  bool Empty() const noexcept { return _terms.empty(); }
  const auto* Reader() const noexcept { return _reader; }

  void MarkRangePostings() noexcept { _range_postings = true; }
  bool HasRangePostings() const noexcept { return _range_postings; }

  void Push(const PostingMeta& cookie, score_t boost,
            const byte_type* stats = nullptr) {
    _terms.emplace_back(cookie, boost, /*is_marked=*/false, stats);
  }

  void PushMarked(const PostingMeta& cookie, score_t boost) {
    _terms.emplace_back(cookie, boost, /*is_marked=*/true);
  }

  void Push(const PostingMeta& cookie, const PostingPositions& positions,
            score_t boost, const byte_type* stats = nullptr) {
    SDB_ASSERT(_positions.size() == _terms.size());
    Push(cookie, boost, stats);
    _positions.push_back(positions);
  }

  auto& Terms() noexcept { return _terms; }
  const auto& Terms() const noexcept { return _terms; }
  auto TermsSize() const { return _terms.size(); }

  void SortLongestFirst() {
    const auto size = _terms.size();
    SDB_ASSERT(size <= std::numeric_limits<uint32_t>::max());
    ordering::SortBuffer<uint64_t> buffer;
    auto* const keys = buffer.Start(size);
    for (size_t at = 0; at != size; ++at) {
      keys[at] = uint64_t{_terms[at].cookie.docs_count} << 32 | at;
    }
    const auto order = buffer.Sort(size, ordering::OneWord{[](uint64_t key) {
                                     return ~static_cast<uint32_t>(key >> 32);
                                   }});
    if (_positions.empty()) {
      ordering::RearrangeInPlace(order, TermPlaces{_terms.data()});
      return;
    }
    SDB_ASSERT(_positions.size() == size);
    ordering::RearrangeInPlace(order, Places{_terms.data(), _positions.data()});
  }

  const PostingPositions* PositionsAt(size_t i) const noexcept {
    return i < _positions.size() ? &_positions[i] : nullptr;
  }

 private:
  struct TermPlaces {
    using Item = Entry;

    Item Get(size_t at) const { return terms[at]; }
    void Set(size_t at, const Item& item) const { terms[at] = item; }
    void Prefetch(size_t at) const { __builtin_prefetch(terms + at, 1); }

    Entry* terms;
  };

  struct Places {
    struct Item {
      Entry term;
      PostingPositions positions;
    };

    Item Get(size_t at) const { return {terms[at], positions[at]}; }
    void Set(size_t at, const Item& item) const {
      terms[at] = item.term;
      positions[at] = item.positions;
    }
    void Prefetch(size_t at) const {
      __builtin_prefetch(terms + at, 1);
      __builtin_prefetch(positions + at, 1);
    }

    Entry* terms;
    PostingPositions* positions;
  };

  const TermReader* _reader = nullptr;

  std::vector<Entry> _terms;
  std::vector<PostingPositions> _positions;
  bool _range_postings = false;
};

}  // namespace irs
